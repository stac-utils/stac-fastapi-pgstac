"""Catalogs client implementation for pgstac."""

import json
import logging
from typing import Any, cast

import attr
from buildpg import render
from fastapi import HTTPException
from stac_fastapi.types.errors import NotFoundError
from stac_fastapi.types.requests import get_base_url
from stac_fastapi.types.search import BaseSearchPostRequest
from stac_fastapi.types.stac import ItemCollection
from stac_fastapi_catalogs_extension import (
    CATALOGS_CORE_CONFORMANCE,
)
from stac_fastapi_catalogs_extension.client import (
    AsyncBaseCatalogsClient,
    AsyncCatalogsSearchClient,
)
from stac_fastapi_catalogs_extension.types import Children
from stac_pydantic.links import Relations
from stac_pydantic.shared import BBox
from starlette.requests import Request
from starlette.responses import JSONResponse

from stac_fastapi.pgstac.core import (
    CoreCrudClient,
    clean_collection_search_args,
)
from stac_fastapi.pgstac.extensions.catalogs.catalogs_database_logic import (
    CatalogsDatabaseLogic,
    _parse_pagination_token,
)
from stac_fastapi.pgstac.extensions.catalogs.catalogs_links import (
    CatalogLinks,
    ChildLinks,
    ScopedCollectionLinks,
    ScopedItemLinks,
    SubCatalogLinks,
    merge_stored_links,
)
from stac_fastapi.pgstac.models.links import (
    CollectionSearchPagingLinks,
    ItemCollectionLinks,
    PagingLinks,
    SearchLinks,
    filter_links,
)
from stac_fastapi.pgstac.types.search import PgstacSearch


def _remove_null_titles(obj: Any) -> Any:
    """Recursively remove title fields that are None from dicts and lists."""
    if isinstance(obj, dict):
        return {
            k: _remove_null_titles(v)
            for k, v in obj.items()
            if not (k == "title" and v is None)
        }
    elif isinstance(obj, list):
        return [_remove_null_titles(item) for item in obj]
    else:
        return obj


logger = logging.getLogger(__name__)


@attr.s
class CatalogsClient(AsyncBaseCatalogsClient, AsyncCatalogsSearchClient):
    """Catalogs client implementation for pgstac.

    This client implements the AsyncBaseCatalogsClient interface and delegates
    to the database layer for all catalog operations. It also implements
    AsyncCatalogsSearchClient when a `core_client` is supplied, enabling the
    catalog-scoped item search routes.
    """

    database: CatalogsDatabaseLogic = attr.ib()
    scoped_conformance_classes: list[str] = attr.ib(factory=list, kw_only=True)
    core_client: CoreCrudClient | None = attr.ib(default=None, kw_only=True)

    @staticmethod
    async def _add_catalog_links(
        catalog: dict,
        database: CatalogsDatabaseLogic,
        request: Request,
    ) -> None:
        """Generate links for a catalog and remove parent_ids.

        This method extracts parent_ids, fetches child catalogs, generates
        appropriate links using CatalogLinks, and removes internal metadata
        before returning the response.

        Args:
            catalog: The catalog dictionary (modified in-place)
            database: The database client for fetching child catalogs
            request: The FastAPI request object for link generation
        """
        catalog_id = cast(str, catalog.get("id"))
        parent_ids_raw = catalog.get("parent_ids", [])
        parent_ids: list[str] = (
            cast(list[str], parent_ids_raw)
            if isinstance(parent_ids_raw, list)
            else ([cast(str, parent_ids_raw)] if parent_ids_raw else [])
        )

        # Get child catalogs for link generation
        child_catalog_ids = await database.get_child_ids(
            catalog_id=catalog_id, child_type="Catalog", request=request
        )

        # Generate links, then keep the stored ones
        generated = await CatalogLinks(
            catalog_id=catalog_id,
            request=request,
            parent_ids=parent_ids,
            child_catalog_ids=child_catalog_ids,
        ).get_links()
        catalog["links"] = merge_stored_links(
            generated, catalog.get("links"), get_base_url(request)
        )

        # Remove internal metadata before returning
        catalog.pop("parent_ids", None)

    async def get_catalogs(
        self,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        **kwargs,
    ) -> JSONResponse:
        """Get all catalogs with pagination.

        Args:
            limit: The maximum number of catalogs to return.
            token: The pagination token.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            Catalogs object containing catalogs list, total count, and pagination info.
        """
        # Check if offset is in query params (from pagination link)
        if request and not token:
            offset_param = request.query_params.get("offset")
            if offset_param:
                token = offset_param

        limit = limit or 10
        catalogs_list, total_hits, _ = await self.database.get_all_catalogs(
            token=token,
            limit=limit,
            request=request,
        )

        # Generate links dynamically for each catalog
        if request and catalogs_list:
            for catalog in catalogs_list:
                await CatalogsClient._add_catalog_links(
                    catalog=catalog,
                    database=self.database,
                    request=request,
                )

        pagination_links: list[dict] = []
        if request:
            offset: int = _parse_pagination_token(token)

            # Check if there are more results
            next_token_to_use = None
            if total_hits and offset + len(catalogs_list) < total_hits:
                # There are more results, generate next link
                next_offset = offset + len(catalogs_list)
                next_token_to_use = {
                    "rel": "next",
                    "type": "application/json",
                    "body": {"offset": next_offset},
                }

            pagination_links = await CollectionSearchPagingLinks(
                request=request, next=next_token_to_use, prev=None
            ).get_links()

        result_dict = {
            "catalogs": catalogs_list or [],
            "links": pagination_links,
            "numberMatched": total_hits,
            "numberReturned": len(catalogs_list) if catalogs_list else 0,
        }
        return JSONResponse(_remove_null_titles(result_dict))

    async def get_catalog(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> JSONResponse:
        """Get a specific catalog by ID.

        Args:
            catalog_id: The ID of the catalog to retrieve.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            JSONResponse containing the catalog with generated links.

        Raises:
            NotFoundError: If the catalog is not found.
        """
        try:
            catalog = await self.database.find_catalog(catalog_id, request=request)

            if request:
                await CatalogsClient._add_catalog_links(
                    catalog=catalog,
                    database=self.database,
                    request=request,
                )

            return JSONResponse(content=catalog)
        except NotFoundError:
            raise

    async def create_catalog(
        self, catalog: dict, request: Request | None = None, **kwargs
    ) -> JSONResponse:
        """Create a new catalog.

        Args:
            catalog: The catalog dictionary or Pydantic model.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            JSONResponse containing the created catalog with dynamically generated links.

        Raises:
            HTTPException: 409 Conflict if catalog already exists.
        """
        # Convert Pydantic model to dict if needed
        catalog_dict = cast(
            dict[str, Any],
            catalog.model_dump(mode="json")
            if hasattr(catalog, "model_dump")
            else catalog,
        )

        # Reject attempts to set parent_ids through the create endpoint
        if "parent_ids" in catalog_dict:
            raise HTTPException(
                status_code=400,
                detail="Cannot modify parent_ids through the create endpoint. "
                "Use the create_sub_catalog endpoint to modify catalog hierarchy.",
            )

        # Filter out inferred links before storing to avoid overwriting generated links
        if "links" in catalog_dict:
            catalog_dict["links"] = filter_links(catalog_dict["links"])

        # Check if catalog already exists
        catalog_id = catalog_dict.get("id")
        if catalog_id and request:
            try:
                existing = await self.database.find_catalog(catalog_id, request=request)
                if existing:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Catalog {catalog_id} already exists",
                    )
            except NotFoundError:
                # Catalog doesn't exist, proceed with creation
                pass

        await self.database.create_catalog(
            dict(catalog_dict), refresh=True, request=request
        )

        # Generate links dynamically for response
        if request:
            await CatalogsClient._add_catalog_links(
                catalog=catalog_dict,
                database=self.database,
                request=request,
            )

        return JSONResponse(content=catalog_dict, status_code=201)

    async def update_catalog(
        self, catalog_id: str, catalog: dict, request: Request | None = None, **kwargs
    ) -> dict[str, Any]:
        """Update an existing catalog.

        Args:
            catalog_id: The ID of the catalog to update.
            catalog: The updated catalog dictionary or Pydantic model.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            The updated catalog.

        Raises:
            HTTPException: 400 Bad Request if parent_ids is provided in the update.
        """
        # Convert Pydantic model to dict if needed
        catalog_dict = cast(
            dict[str, Any],
            catalog.model_dump(mode="json")
            if hasattr(catalog, "model_dump")
            else catalog,
        )

        # Reject attempts to modify parent_ids through the update endpoint
        if "parent_ids" in catalog_dict:
            raise HTTPException(
                status_code=400,
                detail="Cannot modify parent_ids through the update endpoint. "
                "Use the create_sub_catalog endpoint to modify catalog hierarchy.",
            )

        await self.database.update_catalog(
            catalog_id, dict(catalog_dict), refresh=True, request=request
        )
        return catalog_dict

    async def update_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        collection: Any,
        request: Request | None = None,
        **kwargs,
    ) -> dict[str, Any]:
        """Concrete implementation of the RC1 scoped PUT route.

        Args:
            catalog_id: The catalog ID.
            collection_id: The collection ID to update.
            collection: The collection Pydantic model or dictionary.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            The updated collection dictionary.
        """
        # Dump the Pydantic model safely to a dictionary
        collection_dict = cast(
            dict[str, Any],
            collection.model_dump(mode="json")
            if hasattr(collection, "model_dump")
            else collection,
        )

        # Filter out inferred links before storing, as on create
        if "links" in collection_dict:
            collection_dict["links"] = filter_links(collection_dict["links"])

        # Execute the state-preserving database update
        updated_collection = await self.database.update_catalog_collection(
            catalog_id=catalog_id,
            collection_id=collection_id,
            collection=collection_dict,
            request=request,
        )

        # Generate the scoped links and remove parent_ids, as on GET
        if request:
            CatalogsClient._rewrite_collection_links(
                updated_collection, catalog_id, request
            )
        updated_collection.pop("parent_ids", None)

        return updated_collection

    async def delete_catalog(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> None:
        """Delete a catalog.

        Args:
            catalog_id: The ID of the catalog to delete.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.
        """
        await self.database.delete_catalog(catalog_id, refresh=True, request=request)

    @staticmethod
    def _rewrite_collection_links(
        collection: dict,
        catalog_id: str,
        request: Request,
    ) -> None:
        """Rewrite collection links for scoped context."""
        collection_id = collection.get("id")
        if not collection_id:
            collection.pop("parent_ids", None)
            return

        parent_ids = collection.get("parent_ids", [])

        # Correct the self link by ensuring it ends with the collection ID
        path = request.scope["path"].rstrip("/")
        if not path.endswith(f"/{collection_id}"):
            path = f"{path}/{collection_id}"

        base_url = get_base_url(request).rstrip("/")
        self_href = f"{base_url}{path}"

        # The links stored with the collection (license, via, web map links...)
        stored_links = collection.get("links")

        # For scoped endpoint, generate links pointing to this specific catalog
        collection["links"] = CatalogsClient._generate_base_collection_links(
            collection_id, catalog_id, base_url, self_href
        )

        # Add poly-hierarchy links using ScopedCollectionLinks
        scoped_links = ScopedCollectionLinks(
            collection_id=collection_id,
            catalog_id=catalog_id,
            parent_ids=parent_ids,
            request=request,
        )

        # Add related links if present
        related = scoped_links.link_related()
        if related:
            collection["links"].extend(related)

        # Add canonical link if present
        canonical = scoped_links.link_canonical()
        if canonical:
            collection["links"].append(canonical)

        # Add duplicate links if present
        duplicate = scoped_links.link_duplicate()
        if duplicate:
            collection["links"].extend(duplicate)

        # Keep the stored links, as GET /collections/{collection_id} does
        collection["links"] = merge_stored_links(
            collection["links"], stored_links, base_url
        )

        # Remove internal metadata
        collection.pop("parent_ids", None)

    @staticmethod
    def _generate_base_collection_links(
        collection_id: str,
        catalog_id: str,
        base_url: str,
        self_href: str,
    ) -> list[dict]:
        """Generate base collection links for scoped context."""
        return [
            {
                "rel": "self",
                "type": "application/json",
                "href": self_href,
            },
            {
                "rel": "items",
                "type": "application/geo+json",
                "href": base_url + f"/collections/{collection_id}/items",
            },
            {
                "rel": "parent",
                "type": "application/json",
                "href": base_url + f"/catalogs/{catalog_id}",
                "title": catalog_id,
            },
            {
                "rel": "root",
                "type": "application/json",
                "href": base_url,
            },
            {
                "rel": Relations.queryables.value,
                "type": "application/schema+json",
                "title": "Queryables",
                "href": base_url + f"/collections/{collection_id}/queryables",
            },
        ]

    @staticmethod
    def _extract_limit_and_token(
        limit: int | None, token: str | None, request: Request | None
    ) -> tuple[int, str | None]:
        """Extract limit and token from parameters and request query params."""
        if request and not token:
            offset = request.query_params.get("offset")
            if offset:
                token = offset

        if request and not limit:
            limit_param = request.query_params.get("limit")
            if limit_param:
                try:
                    limit = int(limit_param)
                except (ValueError, TypeError):
                    limit = None

        return limit or 10, token

    @staticmethod
    async def _build_response_links(
        catalog_id: str,
        offset: int,
        original_count: int,
        total_hits: int | None,
        request: Request | None,
    ) -> list[dict]:
        """Build response-level pagination and parent links."""
        next_token_to_use = None
        if total_hits and offset + original_count < total_hits:
            next_offset = offset + original_count
            next_token_to_use = {
                "rel": "next",
                "type": "application/json",
                "body": {"offset": next_offset},
            }

        if request is None:
            response_links = []
        else:
            response_links = await CollectionSearchPagingLinks(
                request=request, next=next_token_to_use, prev=None
            ).get_links()

        # Remove title field from response links
        response_links = [
            {k: v for k, v in link.items() if k != "title"} for link in response_links
        ]

        # Add parent link if not present
        if request and not any(link.get("rel") == "parent" for link in response_links):
            base_url = get_base_url(request).rstrip("/")
            response_links.append(
                {
                    "rel": "parent",
                    "type": "application/json",
                    "href": f"{base_url}/catalogs/{catalog_id}",
                }
            )

        return response_links

    async def get_catalog_collections(
        self,
        catalog_id: str,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        bbox: list[float] | None = None,
        datetime: str | None = None,
        fields: list[str] | None = None,
        sortby: list[str] | None = None,
        q: list[str] | None = None,
        filter_expr: str | None = None,
        filter_lang: str | None = None,
        **kwargs,
    ) -> JSONResponse:
        """Get collections linked to a catalog.

        The collection search parameters are only bound when the extension is
        given a `catalog_collections_get_request_model` that includes them.

        Args:
            catalog_id: The ID of the catalog.
            limit: The maximum number of collections to return.
            token: The pagination token.
            request: The FastAPI request object.
            bbox: Bounding box matching the collection spatial extents.
            datetime: Datetime matching the collection temporal extents.
            fields: Fields extension include/exclude list.
            sortby: Sort extension fields, prefixed with `+` or `-`.
            q: Free text search terms.
            filter_expr: CQL2 filter expression.
            filter_lang: CQL2 encoding of `filter_expr`.
            **kwargs: Additional keyword arguments.

        Returns:
            Collections object containing collections list, total count, and pagination info.
        """
        limit, token = CatalogsClient._extract_limit_and_token(limit, token, request)

        search = clean_collection_search_args(
            base_args={"bbox": bbox},
            datetime=datetime,
            fields=fields,
            sortby=sortby,
            q=q,
            filter_query=filter_expr,
            filter_lang=filter_lang,
        )
        # Only passed when used, so subclasses without a `search` parameter keep working
        search_kwargs: dict[str, Any] = {"search": search} if search else {}

        (
            collections_list,
            total_hits,
            _,
        ) = await self.database.get_catalog_collections(
            catalog_id=catalog_id,
            limit=limit,
            token=token,
            request=request,
            **search_kwargs,
        )

        offset: int = _parse_pagination_token(token)
        original_count = len(collections_list) if collections_list else 0

        if collections_list and len(collections_list) > limit:
            collections_list = collections_list[:limit]

        if request and collections_list:
            for collection in collections_list:
                CatalogsClient._rewrite_collection_links(collection, catalog_id, request)

        response_links = await CatalogsClient._build_response_links(
            catalog_id, offset, original_count, total_hits, request
        )

        result_dict = {
            "collections": collections_list or [],
            "links": response_links,
            "numberMatched": total_hits,
            "numberReturned": len(collections_list) if collections_list else 0,
        }
        return JSONResponse(_remove_null_titles(result_dict))

    @staticmethod
    async def _generate_sub_catalog_links(
        catalogs_list: list[dict], catalog_id: str, request: Request | None
    ) -> None:
        """Generate links for each sub-catalog in the list."""
        if not (request and catalogs_list):
            return

        for catalog in catalogs_list:
            sub_catalog_id = cast(str, catalog.get("id"))
            parent_ids = catalog.get("parent_ids", [])

            generated = await SubCatalogLinks(
                catalog_id=catalog_id,
                sub_catalog_id=sub_catalog_id,
                request=request,
                parent_ids=parent_ids,
            ).get_links()
            catalog["links"] = merge_stored_links(
                generated, catalog.get("links"), get_base_url(request)
            )

            catalog.pop("parent_ids", None)

    async def get_sub_catalogs(
        self,
        catalog_id: str,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        **kwargs,
    ) -> JSONResponse:
        """Get all sub-catalogs of a specific catalog with pagination.

        Args:
            catalog_id: The ID of the parent catalog.
            limit: The maximum number of sub-catalogs to return.
            token: The pagination token.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            Catalogs object containing sub-catalogs list, total count, and pagination info.

        Raises:
            NotFoundError: If the parent catalog is not found.
        """
        try:
            catalog = await self.database.find_catalog(catalog_id, request=request)
            if not catalog:
                raise NotFoundError(f"Catalog {catalog_id} not found")
        except NotFoundError:
            raise
        except Exception as e:
            raise NotFoundError(f"Catalog {catalog_id} not found") from e

        limit, token = CatalogsClient._extract_limit_and_token(limit, token, request)

        catalogs_list, total_hits, _ = await self.database.get_sub_catalogs(
            catalog_id=catalog_id,
            limit=limit,
            token=token,
            request=request,
        )

        offset: int = _parse_pagination_token(token)
        original_count = len(catalogs_list) if catalogs_list else 0

        if catalogs_list and len(catalogs_list) > limit:
            catalogs_list = catalogs_list[:limit]

        await CatalogsClient._generate_sub_catalog_links(
            catalogs_list, catalog_id, request
        )

        pagination_links = await CatalogsClient._build_response_links(
            catalog_id, offset, original_count, total_hits, request
        )

        result_dict = {
            "catalogs": catalogs_list or [],
            "links": pagination_links,
            "numberMatched": total_hits,
            "numberReturned": len(catalogs_list) if catalogs_list else 0,
        }
        return JSONResponse(_remove_null_titles(result_dict))

    async def create_sub_catalog(
        self, catalog_id: str, catalog: dict, request: Request | None = None, **kwargs
    ) -> JSONResponse:
        """Create a new catalog or link an existing catalog as a sub-catalog.

        Maintains a list of parent IDs in the catalog's parent_ids field.
        Supports two modes:
        - Mode A (Creation): Full Catalog JSON body with id that doesn't exist → creates new catalog
        - Mode B (Linking): Minimal body with just id of existing catalog → links to parent

        Args:
            catalog_id: The ID of the parent catalog.
            catalog: Create or link (full Catalog or ObjectUri with id).
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            JSONResponse containing the created or linked catalog.

        Raises:
            HTTPException: 400 Bad Request if linking would create a cycle.
            NotFoundError: If the parent catalog does not exist.
        """
        # Convert Pydantic model to dict if needed
        if hasattr(catalog, "model_dump"):
            catalog_dict = catalog.model_dump(mode="json")
        else:
            catalog_dict = dict(catalog) if not isinstance(catalog, dict) else catalog

        cat_id = catalog_dict.get("id")

        # Validate that the parent catalog exists
        try:
            await self.database.find_catalog(catalog_id, request=request)
        except NotFoundError as e:
            raise NotFoundError(f"Parent catalog {catalog_id} not found") from e

        try:
            # Mode B: Link existing catalog
            # Try to find existing catalog
            existing = await self.database.find_catalog(cat_id, request=request)

            # Check for cycles before linking
            # A cycle would be a circular dependency (e.g., A -> B -> C -> A)
            if await self.database._check_cycle(cat_id, catalog_id, request=request):
                raise HTTPException(
                    status_code=400,
                    detail=f"Cannot link catalog {cat_id} as child of {catalog_id}: would create a cycle",
                )

            # Link existing catalog - add parent_id if not already present
            parent_ids = existing.get("parent_ids", [])
            if not isinstance(parent_ids, list):
                parent_ids = [parent_ids]
            if catalog_id not in parent_ids:
                parent_ids.append(catalog_id)
            existing["parent_ids"] = parent_ids
            await self.database.update_catalog(
                cat_id, existing, refresh=True, request=request
            )

            # Rewrite links before returning the response
            if request:
                await CatalogsClient._add_catalog_links(
                    catalog=existing,
                    database=self.database,
                    request=request,
                )

            return JSONResponse(content=existing, status_code=200)
        except HTTPException:
            # Re-raise HTTP exceptions (like cycle detection errors)
            raise
        except NotFoundError:
            # Mode A: Create new catalog
            # Catalog doesn't exist, so create it with the parent_id
            catalog_dict["type"] = "Catalog"
            catalog_dict["parent_ids"] = [catalog_id]
            await self.database.create_catalog(
                catalog_dict, refresh=True, request=request
            )

            # Generate links and remove parent_ids, as in Mode B
            if request:
                await CatalogsClient._add_catalog_links(
                    catalog=catalog_dict,
                    database=self.database,
                    request=request,
                )
            catalog_dict.pop("parent_ids", None)

            return JSONResponse(content=catalog_dict, status_code=201)

    async def create_catalog_collection(
        self, catalog_id: str, collection: dict, request: Request | None = None, **kwargs
    ) -> JSONResponse:
        """Create a collection in a catalog.

        Creates a new collection or links an existing collection to a catalog.
        Maintains a list of parent IDs in the collection's parent_ids field (poly-hierarchy).

        Supports two modes:
        - Mode A (Creation): Full Collection JSON body with id that doesn't exist → creates new collection
        - Mode B (Linking): Minimal body with just id of existing collection → links to catalog

        Args:
            catalog_id: The ID of the catalog to link the collection to.
            collection: Create or link (full Collection or ObjectUri with id).
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            JSONResponse containing the created or linked collection.
        """
        # Convert Pydantic model to dict if needed
        if hasattr(collection, "model_dump"):
            collection_dict = collection.model_dump(mode="json")
        else:
            collection_dict = (
                dict(collection) if not isinstance(collection, dict) else collection
            )

        coll_id = collection_dict.get("id")

        try:
            await self.database.find_catalog(catalog_id, request=request)
        except NotFoundError as e:
            raise NotFoundError(f"Parent catalog {catalog_id} not found") from e

        # Filter out inferred links before storing to avoid overwriting generated links
        if "links" in collection_dict:
            collection_dict["links"] = filter_links(collection_dict["links"])

        try:
            # Try to find existing collection
            existing = await self.database.find_collection(coll_id, request=request)
            # Link existing collection - add parent_id if not already present (poly-hierarchy)
            parent_ids = existing.get("parent_ids", [])
            if not isinstance(parent_ids, list):
                parent_ids = [parent_ids]
            if catalog_id not in parent_ids:
                parent_ids.append(catalog_id)
            existing["parent_ids"] = parent_ids
            await self.database.update_collection(
                coll_id, existing, refresh=True, request=request
            )

            # Rewrite links before returning the response
            if request:
                CatalogsClient._rewrite_collection_links(existing, catalog_id, request)

            return JSONResponse(content=existing, status_code=200)
        except HTTPException:
            # Re-raise HTTP exceptions
            raise
        except NotFoundError:
            # Create new collection
            collection_dict["type"] = "Collection"
            collection_dict["parent_ids"] = [catalog_id]
            await self.database.create_collection(
                collection_dict, refresh=True, request=request
            )

            # Generate the scoped links and remove parent_ids, as in Mode B
            if request:
                CatalogsClient._rewrite_collection_links(
                    collection_dict, catalog_id, request
                )
            collection_dict.pop("parent_ids", None)

            return JSONResponse(content=collection_dict, status_code=201)

    async def get_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> JSONResponse:
        """Get a collection from a catalog.

        Args:
            catalog_id: The ID of the catalog.
            collection_id: The ID of the collection.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            JSONResponse containing the collection.
        """
        collection = await self.database.get_catalog_collection(
            catalog_id=catalog_id,
            collection_id=collection_id,
            request=request,
        )
        # Run the rewrite logic to generate links AND pop parent_ids
        if request:
            CatalogsClient._rewrite_collection_links(collection, catalog_id, request)
        return JSONResponse(content=collection)

    async def unlink_catalog_collection(
        self,
        catalog_id: str,
        collection_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> None:
        """Unlink a collection from a catalog.

        Args:
            catalog_id: The ID of the catalog.
            collection_id: The ID of the collection to unlink.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.
        """
        await self.database.unlink_collection(
            catalog_id=catalog_id,
            collection_id=collection_id,
            request=request,
        )

    @staticmethod
    def _extract_pagination_tokens(links: list[dict]) -> tuple[str | None, str | None]:
        """Extract next and prev tokens from search links.

        pgstac writes them as `token=next:...` and `token=prev:...`; the prefix
        is removed, since PagingLinks adds it back.
        """
        tokens: dict[str, str | None] = {"next": None, "prev": None}
        for link in links:
            rel = link.get("rel")
            href = link.get("href", "")
            if rel in tokens and "token=" in href:
                token = href.split("token=")[1].split("&")[0]
                tokens[rel] = token.removeprefix(f"{rel}:")
        return tokens["next"], tokens["prev"]

    async def get_catalog_collection_items(
        self,
        catalog_id: str,
        collection_id: str,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        bbox: list[float] | None = None,
        datetime: str | None = None,
        **kwargs,
    ) -> ItemCollection:
        """Get items from a collection in a catalog.

        Follows the same pattern as core.py's item_collection method.

        Args:
            catalog_id: The ID of the catalog.
            collection_id: The ID of the collection.
            limit: The maximum number of items to return.
            token: The pagination token.
            request: The FastAPI request object.
            bbox: Bounding box to filter items.
            datetime: Datetime to filter items.
            **kwargs: Additional keyword arguments.

        Returns:
            ItemCollection with items and pagination links.
        """
        if request is None:
            return {
                "type": "FeatureCollection",
                "features": [],
                "links": [],
                "numberMatched": 0,
                "numberReturned": 0,
            }

        # The scoped URL must resolve: catalog exists and collection is a member
        await self.database.get_catalog_collection(
            catalog_id=catalog_id, collection_id=collection_id, request=request
        )

        # Check if limit is in query params
        if request and not limit:
            limit_param = request.query_params.get("limit")
            if limit_param:
                try:
                    limit = int(limit_param)
                except (ValueError, TypeError):
                    limit = None

        limit = limit or 10

        # Build search request to get items from collection
        search_query = {
            "collections": [collection_id],
            "limit": limit,
        }

        for key, value in (
            ("token", token),
            ("bbox", bbox),
            ("datetime", datetime),
        ):
            if value:
                search_query[key] = value

        # Execute search and get full item collection with links
        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                SELECT * FROM search(:search::text::jsonb);
                """,
                search=json.dumps(search_query),
            )
            item_collection = await conn.fetchval(q, *p) or {
                "type": "FeatureCollection",
                "features": [],
                "links": [],
            }

        # Extract pagination tokens from search links
        extra_links = item_collection.get("links", [])
        next_token, prev_token = CatalogsClient._extract_pagination_tokens(extra_links)

        # Generate pagination links for the scoped endpoint
        pagination_links = await PagingLinks(
            request=request,
            next=next_token,
            prev=prev_token,
        ).get_links()

        # Generate other links using ItemCollectionLinks
        links = await ItemCollectionLinks(
            collection_id=collection_id, request=request
        ).get_links(extra_links=[])

        # Rewrite self link to point to scoped endpoint
        base_url = get_base_url(request).rstrip("/")
        for link in links:
            if link.get("rel") == "self":
                link["href"] = (
                    f"{base_url}/catalogs/{catalog_id}/collections/{collection_id}/items"
                )
                if limit != 10:  # Only add limit if it's not the default
                    link["href"] += f"?limit={limit}"

        # Combine pagination links with other links
        links.extend(pagination_links)

        item_collection["links"] = links

        # Scoped links for each item, as for a single item
        await CatalogsClient._add_scoped_item_links(
            item_collection.get("features") or [], catalog_id, collection_id, request
        )

        return cast(ItemCollection, item_collection)

    async def get_catalog_collection_item(
        self,
        catalog_id: str,
        collection_id: str,
        item_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> JSONResponse:
        """Get a specific item from a collection in a catalog.

        Args:
            catalog_id: The ID of the catalog.
            collection_id: The ID of the collection.
            item_id: The ID of the item.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            JSONResponse containing the item.
        """
        # The scoped URL must resolve: catalog exists and collection is a member
        await self.database.get_catalog_collection(
            catalog_id=catalog_id, collection_id=collection_id, request=request
        )
        item = await self.database.get_catalog_collection_item(
            catalog_id=catalog_id,
            collection_id=collection_id,
            item_id=item_id,
            request=request,
        )
        if request:
            await CatalogsClient._add_scoped_item_links(
                [item], catalog_id, collection_id, request
            )
        return JSONResponse(content=item)

    @staticmethod
    async def _add_scoped_item_links(
        items: list[dict], catalog_id: str, collection_id: str, request: Request
    ) -> None:
        """Generate the scoped links of each item, then keep its stored links."""
        base_url = get_base_url(request)
        for item in items:
            item_id = item.get("id")
            if not item_id:
                continue
            generated = await ScopedItemLinks(
                catalog_id=catalog_id,
                collection_id=collection_id,
                item_id=item_id,
                request=request,
            ).get_links()
            item["links"] = merge_stored_links(generated, item.get("links"), base_url)

    async def get_catalog_children(
        self,
        catalog_id: str,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        type: str | None = None,
        **kwargs,
    ) -> Children:
        """Get all children (catalogs and collections) of a catalog.

        Args:
            catalog_id: The ID of the catalog.
            limit: The maximum number of children to return.
            token: The pagination token.
            request: The FastAPI request object.
            type: Only return children of this type, `Catalog` or `Collection`.
            **kwargs: Additional keyword arguments.

        Returns:
            Children object containing children list, total count, and pagination info.
        """
        # Check if offset is in query params (from pagination link)
        if request and not token:
            offset_param = request.query_params.get("offset")
            if offset_param:
                token = offset_param

        logger.info(f"get_catalog_children called with limit={limit}, token={token}")
        limit = limit or 10
        # Only passed when used, so subclasses without a `child_type` parameter keep working
        type_kwargs: dict[str, Any] = {"child_type": type} if type else {}
        children_list, total_hits, _ = await self.database.get_catalog_children(
            catalog_id=catalog_id,
            limit=limit,
            token=token,
            request=request,
            **type_kwargs,
        )

        # Generate links dynamically for each child in scoped context
        if request and children_list:
            for child in children_list:
                child_id = cast(str, child.get("id"))
                child_type = child.get(
                    "type", "Catalog"
                )  # Default to Catalog if not specified
                parent_ids = child.get("parent_ids", [])

                # Generate inferred links using ChildLinks, then keep the stored ones
                generated = await ChildLinks(
                    catalog_id=catalog_id,
                    child_id=child_id,
                    child_type=child_type,
                    request=request,
                    parent_ids=parent_ids,
                ).get_links()
                child["links"] = merge_stored_links(
                    generated, child.get("links"), get_base_url(request)
                )

                # Remove internal metadata
                child.pop("parent_ids", None)

        # Children v1.0.0 requires root, parent and self links on the response
        offset: int = _parse_pagination_token(token)
        links = await CatalogsClient._build_response_links(
            catalog_id, offset, len(children_list), total_hits, request
        )

        return Children(
            children=children_list or [],
            links=links,
            numberMatched=total_hits,
            numberReturned=len(children_list) if children_list else 0,
        )

    async def get_catalog_conformance(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> dict[str, Any]:
        """Get conformance classes for a catalog.

        Returns a dict rather than a Response so the extension merges in the
        conformance classes registered on `app.state.catalogs_conformance_classes`
        (core, marker, and transaction classes when the transaction extension is
        registered).

        Args:
            catalog_id: The ID of the catalog.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            Dictionary containing conformance classes.

        Raises:
            NotFoundError: If the catalog does not exist.
        """
        # Validate that the catalog exists
        if request:
            await self.database.find_catalog(catalog_id, request=request)

        return {
            "conformsTo": [
                *CATALOGS_CORE_CONFORMANCE,
                *self.scoped_conformance_classes,
            ]
        }

    async def get_catalog_queryables(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> JSONResponse:
        """Get queryables for a catalog.

        Args:
            catalog_id: The ID of the catalog.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            JSONResponse containing queryables.

        Raises:
            NotFoundError: If the catalog does not exist.
        """
        # Validate that the catalog exists
        if request:
            await self.database.find_catalog(catalog_id, request=request)

        return JSONResponse(content={"queryables": []})

    async def unlink_sub_catalog(
        self,
        catalog_id: str,
        sub_catalog_id: str,
        request: Request | None = None,
        **kwargs,
    ) -> None:
        """Unlink a sub-catalog from its parent.

        Per spec: If the sub-catalog has no other parents after unlinking,
        it is automatically adopted by the Root Catalog.

        Args:
            catalog_id: The ID of the parent catalog.
            sub_catalog_id: The ID of the sub-catalog to unlink.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.
        """
        await self.database.unlink_sub_catalog(
            catalog_id=catalog_id,
            sub_catalog_id=sub_catalog_id,
            request=request,
        )

    async def get_all_descendant_collections(
        self, catalog_id: str, request: Request | None = None, **kwargs
    ) -> list[str]:
        """Return all collection ids in a catalog's descendant tree.

        Args:
            catalog_id: The ID of the catalog to traverse.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            List of all descendant collection IDs.

        Raises:
            NotFoundError: If the catalog does not exist.
        """
        return await self.database.get_all_descendant_collection_ids(
            catalog_id, request=request
        )

    async def _bounded_collections(
        self,
        catalog_id: str,
        requested: list[str] | None,
        request: Request | None,
    ) -> list[str]:
        """Intersect requested collections with the catalog's descendants.

        Args:
            catalog_id: The ID of the catalog bounding the search.
            requested: Collection IDs the caller asked for, or None/empty to
                mean the catalog's full scope (matching /search semantics).
            request: The FastAPI request object.

        Returns:
            The collection IDs to search within the catalog's scope. An empty
            list means the request can match nothing inside this catalog.

        Raises:
            NotFoundError: If the catalog does not exist.
        """
        allowed = await self.get_all_descendant_collections(catalog_id, request=request)
        if not requested:
            return allowed
        return list(set(requested) & set(allowed))

    async def _empty_scoped_result(self, request: Request | None) -> ItemCollection:
        """Return an empty ItemCollection for a search scoped to nothing."""
        links: list[dict[str, Any]] = []
        if request is not None:
            search_links = SearchLinks(request=request)
            links = await search_links.get_links()
            for link in links:
                if link.get("rel") == "self":
                    link["href"] = search_links.url
        return ItemCollection(type="FeatureCollection", features=[], links=links)

    @staticmethod
    def _scoped_self_link(
        result: ItemCollection | JSONResponse, request: Request | None
    ) -> ItemCollection | JSONResponse:
        """Rewrite the `self` link to the scoped search URL.

        The delegated core search builds its self link against the global
        `/search` route; scoped results should point at the route that
        produced them.
        """
        if request is None:
            return result
        self_url = SearchLinks(request=request).url
        if isinstance(result, JSONResponse):
            payload = json.loads(bytes(result.body))
            for link in payload.get("links", []):
                if link.get("rel") == "self":
                    link["href"] = self_url
            return JSONResponse(payload)
        for link in result.get("links", []):
            if link.get("rel") == "self":
                link["href"] = self_url
        return result

    async def catalog_search_get(
        self,
        catalog_id: str,
        collections: list[str] | None = None,
        ids: list[str] | None = None,
        bbox: BBox | None = None,
        intersects: str | None = None,
        datetime: str | None = None,
        limit: int | None = None,
        token: str | None = None,
        request: Request | None = None,
        **kwargs,
    ) -> ItemCollection | JSONResponse:
        """Search items within a catalog and its descendants (GET).

        Args:
            catalog_id: The ID of the catalog to search within.
            collections: List of collection IDs to search within.
            ids: List of item IDs to search for.
            bbox: Bounding box to search within.
            intersects: GeoJSON geometry to search within.
            datetime: Datetime range to search within.
            limit: Maximum number of results to return.
            token: Pagination token.
            request: The FastAPI request object.
            **kwargs: Search extension parameters (filter, sortby, fields, ...).

        Returns:
            ItemCollection with matching items. When the `collections` filter
            resolves to nothing inside the catalog's scope, the result is an
            empty ItemCollection rather than an error.

        Raises:
            NotFoundError: If the catalog does not exist.
            HTTPException: 500 if the client has no core_client configured.
        """
        if self.core_client is None:
            raise HTTPException(
                status_code=500,
                detail="Catalog search is not configured (missing core_client).",
            )
        collections = await self._bounded_collections(catalog_id, collections, request)
        if not collections:
            # Validate search params even when scope is empty; do not hit core
            # _search_base directly because clean_search_args strips empty
            # collections lists, which would turn this into an unbounded /search.
            if hasattr(self.core_client, "_build_get_search_request"):
                self.core_client._build_get_search_request(
                    collections=collections,
                    ids=ids,
                    bbox=bbox,
                    intersects=intersects,
                    datetime=datetime,
                    limit=limit,
                    token=token,
                    **kwargs,
                )
            return await self._empty_scoped_result(request)
        return self._scoped_self_link(
            await self.core_client.get_search(
                collections=collections,
                ids=ids,
                bbox=bbox,
                intersects=intersects,
                datetime=datetime,
                limit=limit,
                token=token,
                request=cast(Request, request),
                **kwargs,
            ),
            request,
        )

    async def catalog_search_post(
        self,
        catalog_id: str,
        search_request: BaseSearchPostRequest,
        request: Request | None = None,
        **kwargs,
    ) -> ItemCollection | JSONResponse:
        """Search items within a catalog and its descendants (POST).

        Args:
            catalog_id: The ID of the catalog to search within.
            search_request: The search request parameters.
            request: The FastAPI request object.
            **kwargs: Additional keyword arguments.

        Returns:
            ItemCollection with matching items. When the `collections` filter
            resolves to nothing inside the catalog's scope, the result is an
            empty ItemCollection rather than an error.

        Raises:
            NotFoundError: If the catalog does not exist.
            HTTPException: 500 if the client has no core_client configured.
        """
        if self.core_client is None:
            raise HTTPException(
                status_code=500,
                detail="Catalog search is not configured (missing core_client).",
            )
        search_request.collections = await self._bounded_collections(
            catalog_id, search_request.collections, request
        )
        if not search_request.collections:
            if hasattr(self.core_client, "_validate_post_search_request"):
                self.core_client._validate_post_search_request(search_request)
            return await self._empty_scoped_result(request)
        return self._scoped_self_link(
            await self.core_client.post_search(
                search_request=cast(PgstacSearch, search_request),
                request=cast(Request, request),
                **kwargs,
            ),
            request,
        )
