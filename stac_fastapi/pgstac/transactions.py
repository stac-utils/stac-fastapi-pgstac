"""transactions extension client."""

import logging
import re
from typing import Any, cast

import attr
import jsonpatch
from buildpg import render
from fastapi import HTTPException, Request
from json_merge_patch import merge
from pydantic import ValidationError
from stac_fastapi.extensions.bulk_transactions import (
    AsyncBaseBulkTransactionsClient,
    BulkTransaction,
    BulkTransactionMethod,
    Items,
)
from stac_fastapi.extensions.transaction import AsyncBaseTransactionsClient
from stac_fastapi.extensions.transaction.request import (
    PartialCollection,
    PartialItem,
    PatchOperation,
)
from stac_fastapi.types import stac as stac_types
from stac_fastapi.types.errors import NotFoundError
from stac_pydantic import Collection, Item, ItemCollection
from stac_pydantic.extensions import validate_extensions
from starlette.responses import JSONResponse, Response

from stac_fastapi.pgstac.config import Settings
from stac_fastapi.pgstac.db import PARENT_IDS, dbfunc
from stac_fastapi.pgstac.models.links import CollectionLinks, ItemLinks

logger = logging.getLogger("uvicorn")
logger.setLevel(logging.INFO)


class ClientValidateMixIn:
    def _validate_id(self, id: Any, settings: Settings):
        if not isinstance(id, str) or not id:
            raise HTTPException(
                status_code=400,
                detail="ID must be a non-empty string.",
            )

        invalid_chars = settings.invalid_id_chars
        id_regex = "[" + "".join(re.escape(char) for char in invalid_chars) + "]"

        if bool(re.search(id_regex, id)):
            raise HTTPException(
                status_code=400,
                detail=f"ID ({id}) cannot contain the following characters: {' '.join(invalid_chars)}",
            )

    def _validate_extensions(
        self,
        stac_object: stac_types.Item
        | stac_types.Collection
        | stac_types.Catalog
        | dict[str, Any],
        settings: Settings,
    ) -> None:
        """Validate extensions of the STAC object data."""
        if not settings.validate_extensions:
            return

        if isinstance(stac_object, dict):
            if not stac_object.get("stac_extensions"):
                return
        else:
            if not stac_object.stac_extensions:
                return

        try:
            validate_extensions(dict(stac_object), reraise_exception=True)
        except Exception as err:
            raise HTTPException(
                status_code=422,
                detail=f"STAC Extensions failed validation: {err!s}",
            ) from err

    def _validate_collection(
        self,
        request: Request,
        collection: stac_types.Collection,
        expected_collection_id: str | None = None,
    ):
        body_collection_id = collection.get("id")
        self._validate_id(body_collection_id, request.app.state.settings)
        self._validate_extensions(collection, request.app.state.settings)

        if (
            expected_collection_id is not None
            and expected_collection_id != body_collection_id
        ):
            raise HTTPException(
                status_code=400,
                detail=f"Collection ID from path parameter ({expected_collection_id}) does not match Collection ID from Collection ({body_collection_id})",
            )

    def _validate_item(
        self,
        request: Request,
        item: stac_types.Item,
        collection_id: str,
        expected_item_id: str | None = None,
    ) -> None:
        """Validate item."""
        # pgstac owns this key; pgstac<0.10 would store a submitted one
        cast(dict[str, Any], item).pop("pgstac:base_item", None)

        body_collection_id = item.get("collection")
        body_item_id = item.get("id")

        self._validate_id(body_item_id, request.app.state.settings)
        self._validate_extensions(item, request.app.state.settings)

        if item.get("geometry", None) is None:
            raise HTTPException(
                status_code=400,
                detail=f"Missing or null `geometry` for Item ({body_item_id}). Geometry is required in pgstac.",
            )

        if body_collection_id is not None and collection_id != body_collection_id:
            raise HTTPException(
                status_code=400,
                detail=f"Collection ID from path parameter ({collection_id}) does not match Collection ID from Item ({body_collection_id})",
            )

        if expected_item_id is not None and expected_item_id != body_item_id:
            raise HTTPException(
                status_code=400,
                detail=f"Item ID from path parameter ({expected_item_id}) does not match Item ID from Item ({body_item_id})",
            )


@attr.s
class TransactionsClient(AsyncBaseTransactionsClient, ClientValidateMixIn):
    """Transactions extension specific CRUD operations."""

    async def create_item(  # type: ignore [override]
        self,
        collection_id: str,
        item: Item | ItemCollection,
        request: Request,
        **kwargs,
    ) -> stac_types.Item | Response | None:
        """Create item."""
        item_dict = cast(
            stac_types.Item | stac_types.ItemCollection,
            item.model_dump(mode="json"),
        )

        # Item Collection
        if item_dict["type"] == "FeatureCollection":
            valid_items: list[stac_types.Item] = []
            for feature in item_dict["features"]:  # noqa: B020
                self._validate_item(request, feature, collection_id)
                feature["collection"] = collection_id
                valid_items.append(feature)

            async with request.app.state.get_connection(request, "w") as conn:
                await dbfunc(conn, "create_items", valid_items)

            return Response(status_code=201)

        # Single Item
        elif item_dict["type"] == "Feature":
            self._validate_item(request, item_dict, collection_id)
            item_dict["collection"] = collection_id

            async with request.app.state.get_connection(request, "w") as conn:
                await dbfunc(conn, "create_item", dict(item_dict))

            item_dict["links"] = await ItemLinks(
                collection_id=collection_id,
                item_id=item_dict["id"],
                request=request,
            ).get_links(extra_links=item_dict.get("links"))

            return item_dict

        raise HTTPException(
            status_code=400,
            detail=f"Item body type must be 'Feature' or 'FeatureCollection', not {item['type']}",
        )

    async def update_item(  # type: ignore [override]
        self,
        request: Request,
        collection_id: str,
        item_id: str,
        item: Item,
        **kwargs,
    ) -> stac_types.Item:
        """Update item."""
        item_dict = cast(stac_types.Item, item.model_dump(mode="json"))

        self._validate_item(request, item_dict, collection_id, item_id)
        item_dict["collection"] = collection_id

        async with request.app.state.get_connection(request, "w") as conn:
            await dbfunc(conn, "update_item", dict(item_dict))

        item_dict["links"] = await ItemLinks(
            collection_id=collection_id,
            item_id=item_dict["id"],
            request=request,
        ).get_links(extra_links=item_dict.get("links"))

        return item_dict

    async def create_collection(  # type: ignore [override]
        self,
        collection: Collection,
        request: Request,
        **kwargs,
    ) -> stac_types.Collection:
        """Create collection."""
        collection_dict = cast(stac_types.Collection, collection.model_dump(mode="json"))

        if PARENT_IDS in collection_dict:
            raise HTTPException(
                status_code=400,
                detail="Cannot modify parent_ids through the collections endpoint. "
                "parent_ids is managed by the catalogs extension.",
            )

        self._validate_collection(request, collection_dict)

        async with request.app.state.get_connection(request, "w") as conn:
            await dbfunc(conn, "create_collection", dict(collection_dict))

        collection_dict["links"] = await CollectionLinks(
            collection_id=collection_dict["id"], request=request
        ).get_links(extra_links=collection_dict["links"])

        return collection_dict

    async def update_collection(  # type: ignore [override]
        self,
        collection: Collection,
        request: Request,
        collection_id: str | None = None,
        **kwargs,
    ) -> stac_types.Collection:
        """Update collection."""
        collection_dict = cast(stac_types.Collection, collection.model_dump(mode="json"))

        if PARENT_IDS in collection_dict:
            raise HTTPException(
                status_code=400,
                detail="Cannot modify parent_ids through the collections endpoint. "
                "parent_ids is managed by the catalogs extension.",
            )

        self._validate_collection(request, collection_dict, collection_id)

        # parent_ids is managed by the catalogs extension; a full replace must
        # not silently wipe stored memberships
        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                "SELECT * FROM get_collection(:id::text);",
                id=collection_id or collection_dict.get("id"),
            )
            existing = await conn.fetchval(q, *p)
        if existing and existing.get(PARENT_IDS) is not None:
            cast(dict[str, Any], collection_dict)[PARENT_IDS] = existing[PARENT_IDS]

        async with request.app.state.get_connection(request, "w") as conn:
            await dbfunc(conn, "update_collection", dict(collection_dict))

        collection_dict["links"] = await CollectionLinks(
            collection_id=collection_dict["id"], request=request
        ).get_links(extra_links=collection_dict.get("links"))

        return collection_dict

    async def delete_item(  # type: ignore [override]
        self,
        item_id: str,
        collection_id: str,
        request: Request,
        **kwargs,
    ) -> Response:
        """Delete item."""
        q, p = render(
            "SELECT * FROM delete_item(:item::text, :collection::text);",
            item=item_id,
            collection=collection_id,
        )
        async with request.app.state.get_connection(request, "w") as conn:
            await conn.fetchval(q, *p)

        return JSONResponse({"deleted item": item_id})

    async def delete_collection(  # type: ignore [override]
        self,
        collection_id: str,
        request: Request,
        **kwargs,
    ) -> Response:
        """Delete collection."""
        async with request.app.state.get_connection(request, "w") as conn:
            await dbfunc(conn, "delete_collection", collection_id)

        return JSONResponse({"deleted collection": collection_id})

    async def patch_item(  # type: ignore [override]
        self,
        collection_id: str,
        item_id: str,
        patch: PartialItem | list[PatchOperation],
        request: Request,
        **kwargs,
    ) -> stac_types.Item:
        """Patch Item."""

        # Get Existing Item to Patch
        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                SELECT * FROM get_item(:item_id::text, :collection_id::text);
                """,
                item_id=item_id,
                collection_id=collection_id,
            )
            existing: stac_types.Item | None = await conn.fetchval(q, *p)

        if existing is None:
            raise NotFoundError(
                f"Item {item_id} does not exist in collection {collection_id}."
            )

        # Merge Patch with Existing Item
        if isinstance(patch, list):
            patchjson = [op.model_dump(mode="json") for op in patch]
            p = jsonpatch.JsonPatch(patchjson)
            item = p.apply(existing)
        elif isinstance(patch, PartialItem):
            partial = patch.model_dump(mode="json")
            item = merge(existing, partial)
        else:
            raise Exception("Patch must be a list of PatchOperations or a PartialItem.")

        self._validate_item(request, item, collection_id, item_id)
        item["collection"] = collection_id

        async with request.app.state.get_connection(request, "w") as conn:
            await dbfunc(conn, "update_item", item)

        item["links"] = await ItemLinks(
            collection_id=collection_id,
            item_id=item["id"],
            request=request,
        ).get_links(extra_links=item.get("links"))

        return cast(stac_types.Item, item)

    async def patch_collection(  # type: ignore [override]
        self,
        collection_id: str,
        patch: PartialCollection | list[PatchOperation],
        request: Request,
        **kwargs,
    ) -> stac_types.Collection:
        """Patch Collection."""

        # Get Existing Collection to Patch
        async with request.app.state.get_connection(request, "r") as conn:
            q, p = render(
                """
                SELECT * FROM get_collection(:id::text);
                """,
                id=collection_id,
            )
            existing: stac_types.Collection | None = await conn.fetchval(q, *p)

        if existing is None:
            raise NotFoundError(f"Collection {collection_id} does not exist.")

        # Merge Patch with Existing Collection
        if isinstance(patch, list):
            patchjson = [op.model_dump(mode="json") for op in patch]
            p = jsonpatch.JsonPatch(patchjson)
            col = p.apply(existing)
        elif isinstance(patch, PartialCollection):
            partial = patch.model_dump(mode="json")
            col = merge(existing, partial)
        else:
            raise Exception(
                "Patch must be a list of PatchOperations or a PartialCollection."
            )

        # parent_ids is managed by the catalogs extension; ignore patch attempts
        if PARENT_IDS in existing:
            cast(dict[str, Any], col)[PARENT_IDS] = existing.get(PARENT_IDS)
        else:
            cast(dict[str, Any], col).pop(PARENT_IDS, None)

        self._validate_collection(request, col, collection_id)

        # The patch body is unconstrained, so the merged document must be
        # re-validated — a patch can otherwise remove required fields like
        # `extent` and store a spec-invalid collection (#482)
        try:
            Collection.model_validate(col)
        except ValidationError as e:
            raise HTTPException(status_code=422, detail=str(e)) from e

        async with request.app.state.get_connection(request, "w") as conn:
            await dbfunc(conn, "update_collection", col)

        col["links"] = await CollectionLinks(
            collection_id=col["id"], request=request
        ).get_links(extra_links=col.get("links"))

        return cast(stac_types.Collection, col)


@attr.s
class BulkTransactionsClient(AsyncBaseBulkTransactionsClient, ClientValidateMixIn):
    """Postgres bulk transactions."""

    async def bulk_item_insert(
        self, items: Items, **kwargs: Any
    ) -> BulkTransaction | Response:
        """Bulk item insertion using pgstac."""
        request = kwargs.get("request")
        if not request:
            raise ValueError("request is required")

        collection_id = request.path_params["collection_id"]

        received_count = len(items.items)
        successful_items: dict[str, Any] = {}
        failed_items: dict[str, dict[str, Any]] = {}
        skipped_items: dict[str, Any] = {}

        for item_id, item in items.items.items():
            try:
                self._validate_item(request, item, collection_id, item_id)
                item["collection"] = collection_id
                successful_items[item_id] = item
            except HTTPException as e:
                failed_items[item_id] = {"id": item_id, "msg": e.detail}
            except Exception as e:
                failed_items[item_id] = {"id": item_id, "msg": str(e)}

        async with request.app.state.get_connection(request, "w") as conn:
            if successful_items:
                items_to_insert = list(successful_items.values())
                if items.method == BulkTransactionMethod.INSERT:
                    await dbfunc(conn, "create_items", items_to_insert)
                elif items.method == BulkTransactionMethod.UPSERT:
                    await dbfunc(conn, "upsert_items", items_to_insert)

        return cast(
            BulkTransaction,
            {
                "received": received_count,
                "success": len(successful_items),
                "skipped": len(skipped_items),
                "errors": list(failed_items.values()) if failed_items else [],
            },
        )
