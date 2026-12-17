import json
import logging
from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qs, urlparse

from buildpg import render
from fastapi import HTTPException
from stac_fastapi.types.errors import NotFoundError

from stac_fastapi.pgstac.db import dbfunc, lock_parent_ids

logger = logging.getLogger(__name__)


def _convert_pgstac_link_to_paging_link(link: dict[str, Any]) -> dict[str, Any]:
    """Convert PgSTAC link format to CollectionSearchPagingLinks format.

    PgSTAC returns links with href containing query parameters.
    CollectionSearchPagingLinks expects links with a body dict containing the parameters.

    Args:
        link: Link dict from PgSTAC with 'href' field

    Returns:
        Link dict with 'body' field containing parsed query parameters
    """
    href = link.get("href", "")
    parsed = urlparse(href)
    params = parse_qs(parsed.query)

    # parse_qs returns lists for values, convert to single values
    body = {
        k: v[0] if isinstance(v, list) and len(v) == 1 else v for k, v in params.items()
    }

    return {
        "rel": link.get("rel"),
        "type": link.get("type"),
        "body": body,
    }


def _parse_pagination_token(token: str | None) -> int:
    """Parse pagination token to offset value.

    Args:
        token: Pagination token (plain integer or None)

    Returns:
        Offset value (0 if token is invalid)
    """
    if token:
        try:
            return int(token)
        except (ValueError, TypeError):
            return 0
    return 0


async def _execute_collection_search(
    conn: Any,
    search_query: dict[str, Any],
) -> tuple[list[dict[str, Any]], int | None, dict[str, Any] | None]:
    """Execute collection_search query and extract results and pagination.

    Args:
        conn: Database connection
        search_query: Search query dict with filter, limit, offset

    Returns:
        Tuple of (items list, total count, next link dict if any)
    """
    q, p = render(
        """
        SELECT * FROM collection_search(:search::text::jsonb);
        """,
        search=json.dumps(search_query),
    )
    result = await conn.fetchval(q, *p)
    items = result.get("collections", []) if result else []
    total_count = result.get("numberMatched") if result else None

    # Extract next link from result (PgSTAC returns pagination links)
    next_link = None
    if links := result.get("links"):
        for link in links:
            if link.get("rel") == "next":
                next_link = _convert_pgstac_link_to_paging_link(link)
                break

    return items, total_count, next_link


class CatalogsDatabaseLogic:
    """Database logic for catalogs extension using PGStac."""

    async def get_all_catalogs(
        self,
        token: str | None,
        limit: int,
        request: Any = None,
        sort: list[dict[str, Any]] | None = None,
    ) -> tuple[list[dict[str, Any]], int | None, dict[str, Any] | None]:
        """Retrieve all catalogs with pagination.

        Uses collection_search() pgSTAC function with CQL2 filters for API stability.

        Args:
            token: The pagination token.
            limit: The number of results to return.
            request: The FastAPI request object.
            sort: Optional sort parameter.

        Returns:
            A tuple of (catalogs list, total count, next link dict if any).
        """
        if request is None:
            logger.debug("No request object provided to get_all_catalogs")
            return [], None, None

        next_link = None
        total_count = None

        try:
            async with request.app.state.get_connection(request, "r") as conn:
                logger.debug("Attempting to fetch all catalogs from database")
                # Use collection_search with CQL2 filter for type='Catalog'
                # PgSTAC uses offset-based pagination for collections
                offset = _parse_pagination_token(token)

                search_query = {
                    "filter": {"op": "=", "args": [{"property": "type"}, "Catalog"]},
                    "limit": limit,
                    "offset": offset,
                }

                if sort:
                    search_query["sortby"] = sort

                catalogs, total_count, next_link = await _execute_collection_search(
                    conn, search_query
                )
                logger.info(f"Successfully fetched {len(catalogs)} catalogs")
        except (AttributeError, KeyError, TypeError) as e:
            logger.warning(f"Error parsing catalog search results: {e}")
            catalogs = []

        return catalogs, total_count, next_link

    async def find_catalog(self, catalog_id: str, request: Any = None) -> dict[str, Any]:
        """Find a catalog by ID.

        Args:
            catalog_id: The catalog ID to find.
            request: The FastAPI request object.

        Returns:
            The catalog dictionary.

        Raises:
            NotFoundError: If the catalog is not found.
        """
        if request is None:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                SELECT content
                FROM collections
                WHERE id = :id AND content->>'type' = 'Catalog';
                """,
                id=catalog_id,
            )
            row = await conn.fetchval(q, *p)
            catalog = row if row else None

        if catalog is None:
            raise NotFoundError(f"Catalog {catalog_id} not found")

        return catalog

    async def _check_cycle(
        self,
        catalog_id: str,
        parent_id: str,
        request: Any = None,
    ) -> bool:
        """Check if adding parent_id to catalog_id would create a cycle.

        Args:
            catalog_id: The catalog being linked.
            parent_id: The proposed parent catalog ID.
            request: The FastAPI request object.

        Returns:
            True if a cycle would be created, False otherwise.
        """
        if request is None:
            return False

        if catalog_id == parent_id:
            return True

        try:
            # Get the parent catalog
            parent = await self.find_catalog(parent_id, request=request)
            parent_ids = parent.get("parent_ids", [])

            # If parent has catalog_id as a parent, it's a cycle
            if catalog_id in parent_ids:
                return True

            # Recursively check parent's parents
            for pid in parent_ids:
                if await self._check_cycle(catalog_id, pid, request):
                    return True
        except NotFoundError:
            pass

        return False

    async def create_catalog(
        self, catalog: dict[str, Any], refresh: bool = False, request: Any = None
    ) -> bool:
        """Create or update a catalog.

        Args:
            catalog: The catalog dictionary.
            refresh: Whether to refresh after creation.
            request: The FastAPI request object.

        Returns:
            True if creation was successful, False otherwise.
        """
        if request is None:
            return False

        try:
            async with request.app.state.get_connection(request, "w") as conn:
                await dbfunc(conn, "create_collection", dict(catalog))
            return True
        except Exception as e:
            logger.error(
                f"Conflict or database error creating catalog: {e}", exc_info=True
            )
            raise

    async def update_catalog(
        self,
        catalog_id: str,
        catalog: dict[str, Any],
        refresh: bool = False,
        request: Any = None,
    ) -> None:
        """Update a catalog's metadata.

        Per spec: This operation MUST NOT modify the structural links (parent_ids)
        of the catalog unless explicitly handled, ensuring the catalog remains
        in its current hierarchy.

        Args:
            catalog_id: The catalog ID to update.
            catalog: The updated catalog dictionary.
            refresh: Whether to refresh after update.
            request: The FastAPI request object.
        """
        if request is None:
            return

        try:
            async with (
                request.app.state.get_connection(request, "w") as conn,
                conn.transaction(),
            ):
                # The read must hold the `parent_ids` lock: a concurrent link
                # or unlink between it and the write would be clobbered (#488)
                await lock_parent_ids(conn)
                q, p = render(
                    """
                    SELECT content
                    FROM collections
                    WHERE id = :id AND content->>'type' = 'Catalog';
                    """,
                    id=catalog_id,
                )
                existing = await conn.fetchval(q, *p)
                if existing is None:
                    raise NotFoundError(f"Catalog {catalog_id} not found")

                # Only preserve parent_ids if not explicitly provided in the update
                if "parent_ids" not in catalog:
                    catalog["parent_ids"] = existing.get("parent_ids", [])

                # Merge with existing data
                catalog["id"] = catalog_id

                await dbfunc(conn, "update_collection", catalog)
            logger.info(f"Successfully updated catalog {catalog_id}")
        except Exception as e:
            logger.error(f"Error updating catalog {catalog_id}: {e}", exc_info=True)
            raise

    async def delete_catalog(
        self, catalog_id: str, refresh: bool = False, request: Any = None
    ) -> None:
        """Delete a catalog and unlink its children.

        Per spec: Children are never deleted. Those with no other parents after
        unlinking MUST be automatically adopted by the Root Catalog.

        Args:
            catalog_id: The catalog ID to delete.
            refresh: Whether to refresh after deletion.
            request: The FastAPI request object.
        """
        if request is None:
            return

        try:
            async with (
                request.app.state.get_connection(request, "w") as conn,
                conn.transaction(),
            ):
                # Serializes against every other `parent_ids` mutation (link,
                # unlink, document updates); concurrent deletes updating the
                # same children could also deadlock
                await lock_parent_ids(conn)
                await dbfunc(conn, "delete_collection", catalog_id)
                # `POST /collections` can store `parent_ids` as a plain string,
                # which the jsonb `-` operator rejects
                q, p = render(
                    """
                    UPDATE collections
                    SET content = jsonb_set(
                        content,
                        '{parent_ids}',
                        CASE jsonb_typeof(content->'parent_ids')
                            WHEN 'string' THEN '[]'::jsonb
                            ELSE (content->'parent_ids') - :id::text
                        END
                    )
                    WHERE content->'parent_ids' ? :id::text;
                    """,
                    id=catalog_id,
                )
                await conn.execute(q, *p)
            logger.info(f"Successfully deleted catalog {catalog_id}")
        except Exception as e:
            logger.error(f"Error deleting catalog {catalog_id}: {e}", exc_info=True)
            raise

    async def get_catalog_children(
        self,
        catalog_id: str,
        limit: int = 10,
        token: str | None = None,
        request: Any = None,
        sort: list[dict[str, Any]] | None = None,
        child_type: str | None = None,
    ) -> tuple[list[dict[str, Any]], int | None, dict[str, Any] | None]:
        """Get all children (catalogs and collections) of a catalog.

        Uses collection_search() pgSTAC function with CQL2 filters for API stability.

        Args:
            catalog_id: The parent catalog ID.
            limit: The number of results to return.
            token: The pagination token.
            request: The FastAPI request object.
            sort: Optional sort parameter.
            child_type: Only return children of this type, `Catalog` or `Collection`.

        Returns:
            A tuple of (children list, total count, next link dict if any).
        """
        if request is None:
            return [], None, None

        # Validate parent catalog exists
        try:
            await self.find_catalog(catalog_id, request=request)
        except NotFoundError:
            raise

        next_link = None
        total_count = None

        try:
            async with request.app.state.get_connection(request, "r") as conn:
                # Use collection_search with CQL2 filter for parent_ids contains catalog_id
                # Without child_type, returns both Catalogs and Collections
                # PgSTAC uses offset-based pagination for collections
                offset = _parse_pagination_token(token)

                children_filter: dict[str, Any] = {
                    "op": "a_contains",
                    "args": [{"property": "parent_ids"}, catalog_id],
                }
                if child_type:
                    children_filter = {
                        "op": "and",
                        "args": [
                            {"op": "=", "args": [{"property": "type"}, child_type]},
                            children_filter,
                        ],
                    }

                search_query: dict[str, Any] = {
                    "filter": children_filter,
                    "limit": limit,
                    "offset": offset,
                }

                if sort:
                    search_query["sortby"] = sort

                children, total_count, next_link = await _execute_collection_search(
                    conn, search_query
                )
        except (AttributeError, KeyError, TypeError) as e:
            logger.warning(f"Error parsing catalog children results: {e}")
            children = []

        return children, total_count, next_link

    async def get_catalog_collections(
        self,
        catalog_id: str,
        limit: int = 10,
        token: str | None = None,
        request: Any = None,
        sort: list[dict[str, Any]] | None = None,
        search: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], int | None, dict[str, Any] | None]:
        """Get collections linked to a catalog.

        Uses collection_search() pgSTAC function with CQL2 filters for API stability.

        Args:
            catalog_id: The catalog ID.
            limit: The number of results to return.
            token: The pagination token.
            request: The FastAPI request object.
            sort: Sort order. Takes precedence over `search["sortby"]`.
            search: Collection search parameters in `collection_search()` form.
                Only `filter` (CQL2-JSON), `bbox`, `datetime`, `fields`, `sortby`, `q`
                and `filter_lang` are used.
                `filter` is ANDed onto the catalog scoping clauses, so it can only narrow the result.

        Returns:
            A tuple of (collections list, total count, next link dict if any).
        """
        if request is None:
            return [], None, None

        # Validate parent catalog exists
        try:
            await self.find_catalog(catalog_id, request=request)
        except NotFoundError:
            raise

        next_link = None
        total_count = None

        try:
            async with request.app.state.get_connection(request, "r") as conn:
                # Use collection_search with CQL2 filter for type='Collection' and parent_ids contains catalog_id
                # Using 'a_contains' (Array Contains) operator to check if catalog_id is in the parent_ids array
                # PgSTAC uses offset-based pagination for collections
                offset = _parse_pagination_token(token)

                filter_args: list[dict[str, Any]] = [
                    {"op": "=", "args": [{"property": "type"}, "Collection"]},
                    {
                        "op": "a_contains",
                        "args": [{"property": "parent_ids"}, catalog_id],
                    },
                ]
                search_query: dict[str, Any] = {
                    "filter": {"op": "and", "args": filter_args},
                    "limit": limit,
                    "offset": offset,
                }

                if search:
                    # ANDed onto the scoping so it can't return Catalogs or another catalog's collections
                    if search.get("filter") is not None:
                        filter_args.append(search["filter"])
                    for key in (
                        "bbox",
                        "datetime",
                        "fields",
                        "sortby",
                        "q",
                        "filter_lang",
                    ):
                        if key in search:
                            search_query[key] = search[key]

                if sort:
                    search_query["sortby"] = sort

                collections, total_count, next_link = await _execute_collection_search(
                    conn, search_query
                )
        except (AttributeError, KeyError, TypeError) as e:
            logger.warning(f"Error parsing catalog collections results: {e}")
            collections = []

        return collections, total_count, next_link

    async def get_sub_catalogs(
        self,
        catalog_id: str,
        limit: int = 10,
        token: str | None = None,
        request: Any = None,
        sort: list[dict[str, Any]] | None = None,
    ) -> tuple[list[dict[str, Any]], int | None, dict[str, Any] | None]:
        """Get sub-catalogs of a catalog.

        Uses collection_search() pgSTAC function with CQL2 filters for API stability.

        Args:
            catalog_id: The parent catalog ID.
            limit: The number of results to return.
            token: The pagination token.
            request: The FastAPI request object.

        Returns:
            A tuple of (catalogs list, total count, next link dict if any).
        """
        if request is None:
            return [], None, None

        # Validate parent catalog exists
        try:
            await self.find_catalog(catalog_id, request=request)
        except NotFoundError:
            raise

        next_link = None
        total_count = None

        try:
            async with request.app.state.get_connection(request, "r") as conn:
                logger.debug(f"Fetching sub-catalogs for parent: {catalog_id}")
                # Use collection_search with CQL2 filter for type='Catalog' and parent_ids contains catalog_id
                # Using 'a_contains' (Array Contains) operator to check if catalog_id is in the parent_ids array
                # PgSTAC uses offset-based pagination for collections
                offset = _parse_pagination_token(token)

                search_query = {
                    "filter": {
                        "op": "and",
                        "args": [
                            {"op": "=", "args": [{"property": "type"}, "Catalog"]},
                            {
                                "op": "a_contains",
                                "args": [{"property": "parent_ids"}, catalog_id],
                            },
                        ],
                    },
                    "limit": limit,
                    "offset": offset,
                }

                if sort:
                    search_query["sortby"] = sort

                catalogs, total_count, next_link = await _execute_collection_search(
                    conn, search_query
                )
                logger.debug(f"Found {len(catalogs)} sub-catalogs")
        except (AttributeError, KeyError, TypeError) as e:
            logger.warning(f"Error parsing sub-catalogs results: {e}")
            catalogs = []

        return catalogs, total_count, next_link

    async def get_child_ids(
        self,
        catalog_id: str,
        child_type: str,
        request: Any,
        limit: int = 1000,
    ) -> list[str]:
        """Return the ids of the children of a catalog of one type.

        For the catalog's `child` links: reads only the ids, where
        `get_sub_catalogs` and `get_catalog_collections` count the matches and
        return the documents.

        Args:
            catalog_id: The catalog ID.
            child_type: `Catalog` or `Collection`.
            request: The FastAPI request object.
            limit: The maximum number of ids.

        Returns:
            The child IDs, sorted.
        """
        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                SELECT id FROM collections
                WHERE content->'parent_ids' ? :catalog_id
                AND content->>'type' = :child_type
                ORDER BY id
                LIMIT :limit;
                """,
                catalog_id=catalog_id,
                child_type=child_type,
                limit=limit,
            )
            rows = await conn.fetch(q, *p)

        return [row["id"] for row in rows]

    async def get_all_descendant_collection_ids(
        self,
        catalog_id: str,
        request: Any = None,
    ) -> list[str]:
        """Return the ids of every collection in a catalog's descendant tree.

        Walks the catalog DAG in a single recursive query: catalogs and
        collections both live in the ``collections`` table and link to their
        parents via ``content->'parent_ids'``. ``UNION`` deduplicates visited
        nodes, which keeps poly-hierarchies out of the result and guarantees
        termination even on cyclic graphs (writes already reject cycles).

        Args:
            catalog_id: The catalog ID to traverse.
            request: The FastAPI request object.

        Returns:
            All descendant collection IDs.

        Raises:
            NotFoundError: If the catalog is not found.
        """
        # find_catalog raises NotFoundError for a missing catalog (and for a
        # missing request), so an unreachable catalog can never be mistaken
        # for an empty scope.
        await self.find_catalog(catalog_id, request=request)

        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                WITH RECURSIVE walk AS (
                    SELECT id, content->>'type' AS rtype
                    FROM collections
                    WHERE content->'parent_ids' ? :root
                    UNION
                    SELECT c.id, c.content->>'type' AS rtype
                    FROM collections c
                    JOIN walk w ON c.content->'parent_ids' ? w.id
                )
                SELECT id FROM walk WHERE rtype = 'Collection';
                """,
                root=catalog_id,
            )
            rows = await conn.fetch(q, *p)

        return [row["id"] for row in rows]

    async def find_collection(
        self, collection_id: str, request: Any = None
    ) -> dict[str, Any]:
        """Find a collection by ID.

        Args:
            collection_id: The collection ID to find.
            request: The FastAPI request object.

        Returns:
            The collection dictionary.

        Raises:
            NotFoundError: If the collection is not found.
        """
        if request is None:
            raise NotFoundError(f"Collection {collection_id} not found")

        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                SELECT * FROM get_collection(:id::text);
                """,
                id=collection_id,
            )
            collection = await conn.fetchval(q, *p)

        if collection is None:
            raise NotFoundError(f"Collection {collection_id} not found")

        return collection

    async def create_collection(
        self, collection: dict[str, Any], refresh: bool = False, request: Any = None
    ) -> bool:
        """Create a collection.

        Args:
            collection: The collection dictionary.
            refresh: Whether to refresh after creation.
            request: The FastAPI request object.

        Returns:
            True if creation was successful, False otherwise.
        """
        if request is None:
            return False

        try:
            async with request.app.state.get_connection(request, "w") as conn:
                await dbfunc(conn, "create_collection", dict(collection))
            return True
        except Exception as e:
            logger.error(
                f"Conflict or database error creating collection: {e}", exc_info=True
            )
            raise

    async def update_collection(
        self,
        collection_id: str,
        collection: dict[str, Any],
        refresh: bool = False,
        request: Any = None,
    ) -> None:
        """Update a collection.

        Args:
            collection_id: The collection ID to update.
            collection: The collection dictionary.
            refresh: Whether to refresh after update.
            request: The FastAPI request object.
        """
        if request is None:
            return

        try:
            async with request.app.state.get_connection(request, "w") as conn:
                q, p = render(
                    """
                    SELECT * FROM update_collection(:item::text::jsonb);
                    """,
                    item=json.dumps(collection),
                )
                await conn.fetchval(q, *p)
        except Exception as e:
            logger.error(f"Error updating collection {collection_id}: {e}", exc_info=True)
            raise

    async def update_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        collection: dict[str, Any],
        request: Any = None,
    ) -> dict[str, Any]:
        """Update a collection while ensuring parent_ids are preserved.

        Args:
            catalog_id: The catalog ID.
            collection_id: The collection ID to update.
            collection: The collection dictionary.
            request: The FastAPI request object.

        Returns:
            The updated collection dictionary.

        Raises:
            Exception: If the update fails.
        """
        if request is None:
            return collection

        # The scoped URL must resolve: the catalog must exist
        try:
            await self.find_catalog(catalog_id, request=request)
        except NotFoundError as e:
            raise NotFoundError(f"Catalog {catalog_id} not found") from e

        try:
            async with (
                request.app.state.get_connection(request, "w") as conn,
                conn.transaction(),
            ):
                # The read must hold the `parent_ids` lock: a concurrent link
                # or unlink between it and the write would be clobbered (#488)
                await lock_parent_ids(conn)

                # 1. Fetch existing collection to extract current DAG state
                q, p = render(
                    "SELECT * FROM get_collection(:id::text);", id=collection_id
                )
                existing = await conn.fetchval(q, *p)
                if existing is None:
                    raise NotFoundError(f"Collection {collection_id} not found")
                parent_ids = existing.get("parent_ids", [])
                if not isinstance(parent_ids, list):
                    parent_ids = [parent_ids]
                # ... and the collection must be a member of the catalog
                if catalog_id not in parent_ids:
                    raise NotFoundError(
                        f"Collection {collection_id} not found in catalog {catalog_id}"
                    )

                # 2. Re-inject parent_ids and ensure IDs match
                collection["id"] = collection_id
                collection["parent_ids"] = parent_ids

                # 3. Execute the standard pgSTAC update function
                await dbfunc(conn, "update_collection", collection)

            logger.info(f"Successfully updated catalog collection {collection_id}")
            return collection
        except Exception as e:
            logger.error(f"Error updating catalog collection: {e}", exc_info=True)
            raise

    async def get_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        request: Any = None,
    ) -> dict[str, Any]:
        """Get a specific collection from a catalog.

        Args:
            catalog_id: The catalog ID.
            collection_id: The collection ID.
            request: The FastAPI request object.

        Returns:
            The collection dictionary.

        Raises:
            NotFoundError: If the collection is not found or not linked to the catalog.
        """
        if request is None:
            raise NotFoundError(f"Collection {collection_id} not found")

        # Verify catalog exists
        try:
            await self.find_catalog(catalog_id, request=request)
        except NotFoundError as e:
            raise NotFoundError(f"Catalog {catalog_id} not found") from e

        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                SELECT * FROM get_collection(:id::text);
                """,
                id=collection_id,
            )
            collection = await conn.fetchval(q, *p)

        if collection is None:
            raise NotFoundError(f"Collection {collection_id} not found")

        # Verify collection is linked to this catalog
        parent_ids = collection.get("parent_ids", [])
        if catalog_id not in parent_ids:
            raise NotFoundError(
                f"Collection {collection_id} not found in catalog {catalog_id}"
            )

        return collection

    async def get_catalog_collection_item(
        self,
        catalog_id: str,
        collection_id: str,
        item_id: str,
        request: Any = None,
    ) -> dict[str, Any]:
        """Get a specific item from a collection in a catalog.

        Args:
            catalog_id: The catalog ID.
            collection_id: The collection ID.
            item_id: The item ID.
            request: The FastAPI request object.

        Returns:
            The item dictionary.

        Raises:
            NotFoundError: If the item is not found.
        """
        if request is None:
            raise NotFoundError(f"Item {item_id} not found")

        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                SELECT * FROM get_item(:item_id::text, :collection_id::text);
                """,
                item_id=item_id,
                collection_id=collection_id,
            )
            item = await conn.fetchval(q, *p)

        if item is None:
            raise NotFoundError(f"Item {item_id} not found")

        return item

    async def _mutate_parent_ids(
        self,
        child_id: str,
        request: Any,
        mutate: Callable[[list[str]], list[str]],
        kind: str = "Collection",
        expected_type: str | None = None,
    ) -> dict[str, Any]:
        """Read, mutate, and write back a document's ``parent_ids`` atomically.

        Holds the shared ``parent_ids`` advisory lock for the duration of the
        transaction so a concurrent link, unlink, catalog delete, or document
        update cannot lose a membership or resurrect a dangling reference
        (#488).

        ``mutate`` receives the current ``parent_ids`` normalized to a list
        and returns the new list; raising inside rolls the transaction back.
        """
        async with (
            request.app.state.get_connection(request, "w") as conn,
            conn.transaction(),
        ):
            await lock_parent_ids(conn)
            q, p = render("SELECT * FROM get_collection(:id::text);", id=child_id)
            doc = await conn.fetchval(q, *p)
            if doc is None or (expected_type and doc.get("type") != expected_type):
                raise NotFoundError(f"{kind} {child_id} not found")

            parent_ids = doc.get("parent_ids", [])
            if not isinstance(parent_ids, list):
                parent_ids = [parent_ids]
            doc["parent_ids"] = mutate(parent_ids)
            await dbfunc(conn, "update_collection", doc)
        return doc

    async def link_collection(
        self,
        catalog_id: str,
        collection_id: str,
        request: Any = None,
    ) -> dict[str, Any]:
        """Atomically add ``catalog_id`` to a collection's ``parent_ids``.

        Args:
            catalog_id: The catalog to link to.
            collection_id: The collection to link.
            request: The FastAPI request object.

        Returns:
            The updated collection dictionary.

        Raises:
            NotFoundError: If the collection does not exist.
        """
        if request is None:
            return {}
        return await self._mutate_parent_ids(
            collection_id,
            request,
            lambda ids: ids if catalog_id in ids else [*ids, catalog_id],
        )

    async def link_sub_catalog(
        self,
        catalog_id: str,
        sub_catalog_id: str,
        request: Any = None,
    ) -> dict[str, Any]:
        """Atomically add ``catalog_id`` to a sub-catalog's ``parent_ids``.

        The cycle check runs under the ``parent_ids`` lock, so the catalog
        graph cannot change between the check and the write.

        Args:
            catalog_id: The parent catalog ID.
            sub_catalog_id: The catalog to link.
            request: The FastAPI request object.

        Returns:
            The updated catalog dictionary.

        Raises:
            NotFoundError: If the sub-catalog does not exist.
            HTTPException: 400 if linking would create a cycle.
        """
        if request is None:
            return {}

        def _add(parent_ids: list[str]) -> list[str]:
            if catalog_id in parent_ids:
                return parent_ids
            return [*parent_ids, catalog_id]

        async with (
            request.app.state.get_connection(request, "w") as conn,
            conn.transaction(),
        ):
            await lock_parent_ids(conn)
            q, p = render("SELECT * FROM get_collection(:id::text);", id=sub_catalog_id)
            doc = await conn.fetchval(q, *p)
            if doc is None or doc.get("type") != "Catalog":
                raise NotFoundError(f"Catalog {sub_catalog_id} not found")
            # While the lock is held the graph is stable, so reading on the
            # "r" pool here sees the same graph the write will commit against
            if await self._check_cycle(sub_catalog_id, catalog_id, request):
                raise HTTPException(
                    status_code=400,
                    detail=f"Cannot link catalog {sub_catalog_id} as child of {catalog_id}: would create a cycle",
                )
            parent_ids = doc.get("parent_ids", [])
            if not isinstance(parent_ids, list):
                parent_ids = [parent_ids]
            doc["parent_ids"] = _add(parent_ids)
            await dbfunc(conn, "update_collection", doc)
        return doc

    async def unlink_sub_catalog(
        self,
        catalog_id: str,
        sub_catalog_id: str,
        request: Any = None,
    ) -> None:
        """Unlink a sub-catalog from its parent.

        Per spec: If the sub-catalog has no other parents after unlinking,
        it MUST be automatically adopted by the Root Catalog.

        Args:
            catalog_id: The parent catalog ID.
            sub_catalog_id: The sub-catalog ID to unlink.
            request: The FastAPI request object.

        Raises:
            NotFoundError: If the sub-catalog is not a child of the parent catalog.
        """
        if request is None:
            return

        def _remove(parent_ids: list[str]) -> list[str]:
            if catalog_id not in parent_ids:
                raise NotFoundError(
                    f"Catalog {sub_catalog_id} is not a child of {catalog_id}"
                )
            return [p for p in parent_ids if p != catalog_id]

        try:
            await self._mutate_parent_ids(
                sub_catalog_id,
                request,
                _remove,
                kind="Catalog",
                expected_type="Catalog",
            )
            logger.info(f"Unlinked sub-catalog {sub_catalog_id} from parent {catalog_id}")
        except Exception as e:
            logger.error(f"Error unlinking sub-catalog: {e}", exc_info=True)
            raise

    async def unlink_collection(
        self,
        catalog_id: str,
        collection_id: str,
        request: Any = None,
    ) -> None:
        """Unlink a collection from a catalog.

        Per spec: If the collection has no other parents after unlinking,
        it MUST be automatically adopted by the Root Catalog.

        Args:
            catalog_id: The parent catalog ID.
            collection_id: The collection ID to unlink.
            request: The FastAPI request object.

        Raises:
            NotFoundError: If the collection is not linked to the parent catalog.
        """
        if request is None:
            return

        def _remove(parent_ids: list[str]) -> list[str]:
            if catalog_id not in parent_ids:
                raise NotFoundError(
                    f"Collection {collection_id} is not linked to catalog {catalog_id}"
                )
            return [p for p in parent_ids if p != catalog_id]

        try:
            await self._mutate_parent_ids(collection_id, request, _remove)
            logger.info(f"Unlinked collection {collection_id} from catalog {catalog_id}")
        except Exception as e:
            logger.error(f"Error unlinking collection: {e}", exc_info=True)
            raise
