import json
import os
from datetime import datetime, timedelta
from typing import Any, Callable, Coroutine, Dict, List, Optional, TypeVar
from urllib.parse import quote_plus

import pytest
from brotli_asgi import BrotliMiddleware
from fastapi import Request
from httpx import ASGITransport, AsyncClient
from pystac import Collection, Extent, Item, SpatialExtent, TemporalExtent
from stac_fastapi.api.app import StacApi
from stac_fastapi.api.middleware import ProxyHeaderMiddleware
from stac_fastapi.api.models import create_get_request_model, create_post_request_model
from stac_fastapi.extensions import (
    CollectionSearchExtension,
    FieldsExtension,
    TransactionExtension,
)
from stac_fastapi.extensions.fields import FieldsConformanceClasses
from stac_fastapi.types import stac as stac_types
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware

from stac_fastapi.pgstac.config import PostgresSettings
from stac_fastapi.pgstac.core import CoreCrudClient, Settings
from stac_fastapi.pgstac.db import close_db_connection, connect_to_db
from stac_fastapi.pgstac.transactions import TransactionsClient
from stac_fastapi.pgstac.types.search import PgstacSearch
from stac_fastapi.pgstac.utils import replace_boolean_literals

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")


STAC_CORE_ROUTES = [
    "GET /",
    "GET /collections",
    "GET /collections/{collection_id}",
    "GET /collections/{collection_id}/items",
    "GET /collections/{collection_id}/items/{item_id}",
    "GET /conformance",
    "GET /search",
    "POST /search",
]

STAC_TRANSACTION_ROUTES = [
    "DELETE /collections/{collection_id}",
    "DELETE /collections/{collection_id}/items/{item_id}",
    "POST /collections",
    "POST /collections/{collection_id}/items",
    "PUT /collections/{collection_id}",
    "PUT /collections/{collection_id}/items/{item_id}",
]

GLOBAL_BBOX = [-180.0, -90.0, 180.0, 90.0]
GLOBAL_GEOMETRY = {
    "type": "Polygon",
    "coordinates": (
        (
            (180.0, -90.0),
            (180.0, 90.0),
            (-180.0, 90.0),
            (-180.0, -90.0),
            (180.0, -90.0),
        ),
    ),
}
DEFAULT_EXTENT = Extent(
    SpatialExtent(GLOBAL_BBOX),
    TemporalExtent([[datetime.now(), None]]),
)


def get_flattened_routes(router_obj, prefix=""):
    """
    Recursively extracts all flattened routes from a FastAPI app,
    navigating through Mounts, APIRouters, and FastAPI >= 0.137 _IncludedRouters.
    """
    api_routes = set()
    routes = getattr(router_obj, "routes", [])

    for route in routes:
        # 1. Standard Endpoints (APIRoute)
        if hasattr(route, "methods") and route.methods:
            for m in route.methods:
                if m == "HEAD":
                    continue
                r_path = getattr(route, "path", "")
                full_path = f"{prefix}{r_path}".replace("//", "/")
                api_routes.add(f"{m} {full_path}")

        # 2. Recurse into Mounts (Starlette)
        if hasattr(route, "app") and hasattr(route.app, "routes"):
            r_path = getattr(route, "path", getattr(route, "prefix", ""))
            next_prefix = f"{prefix}{r_path}"
            api_routes.update(get_flattened_routes(route.app, next_prefix))

        # 3. Recurse into FastAPI >= 0.137 _IncludedRouter wrappers
        if hasattr(route, "original_router"):
            r_prefix = getattr(route, "prefix", "")
            if not r_prefix and hasattr(route, "include_context"):
                r_prefix = getattr(route.include_context, "prefix", "")
            next_prefix = f"{prefix}{r_prefix}"
            api_routes.update(get_flattened_routes(route.original_router, next_prefix))

        # 4. Recurse into classic FastAPI/Starlette Routers (< 0.137)
        elif hasattr(route, "routes") and route is not router_obj:
            r_path = getattr(route, "path", getattr(route, "prefix", ""))
            next_prefix = f"{prefix}{r_path}"
            api_routes.update(get_flattened_routes(route, next_prefix))

    return api_routes


async def test_default_app_no_transactions(
    app_client_no_transaction, load_test_data, load_test_collection
):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client_no_transaction.post(
        f"/collections/{coll['id']}/items", json=item
    )

    # the default application does not have the transaction extensions enabled!
    assert resp.status_code == 405


async def test_post_search_content_type(app_client):
    params = {"limit": 1}
    resp = await app_client.post("search", json=params)
    assert resp.headers["content-type"] == "application/geo+json"


async def test_get_search_content_type(app_client):
    resp = await app_client.get("search")
    assert resp.headers["content-type"] == "application/geo+json"


async def test_landing_links(app_client):
    """test landing page links."""
    landing = await app_client.get("/")
    assert landing.status_code == 200, landing.text
    assert "Queryables available for this Catalog" in [
        link.get("title") for link in landing.json()["links"]
    ]


async def test_get_queryables_content_type(app_client, load_test_collection):
    resp = await app_client.get("queryables")
    assert resp.status_code == 200
    assert resp.headers["content-type"] == "application/schema+json"

    coll = load_test_collection
    resp = await app_client.get(f"collections/{coll['id']}/queryables")
    assert resp.status_code == 200
    assert resp.headers["content-type"] == "application/schema+json"


async def test_get_features_content_type(app_client, load_test_collection):
    coll = load_test_collection
    resp = await app_client.get(f"collections/{coll['id']}/items")
    assert resp.headers["content-type"] == "application/geo+json"


async def test_get_features_self_link(app_client, load_test_collection):
    # https://github.com/stac-utils/stac-fastapi/issues/483
    resp = await app_client.get(f"collections/{load_test_collection['id']}/items")
    assert resp.status_code == 200
    resp_json = resp.json()
    self_link = next((link for link in resp_json["links"] if link["rel"] == "self"), None)
    assert self_link is not None
    assert self_link["href"].endswith("/items")


async def test_get_feature_content_type(app_client, load_test_collection, load_test_item):
    resp = await app_client.get(
        f"collections/{load_test_collection['id']}/items/{load_test_item['id']}"
    )
    assert resp.headers["content-type"] == "application/geo+json"


async def test_api_headers(app_client):
    resp = await app_client.get("/api")
    assert resp.headers["content-type"] == "application/vnd.oai.openapi+json;version=3.0"
    assert resp.status_code == 200


async def test_core_router(api_client, app):
    core_routes = set()
    for core_route in STAC_CORE_ROUTES:
        method, path = core_route.split(" ")
        core_routes.add("{} {}".format(method, app.state.router_prefix + path))

    api_routes = get_flattened_routes(api_client.app)
    assert not core_routes - api_routes


async def test_landing_page_stac_extensions(app_client):
    resp = await app_client.get("/")
    assert resp.status_code == 200
    resp_json = resp.json()
    assert not resp_json["stac_extensions"]


async def test_transactions_router(api_client, app):
    transaction_routes = set()
    for transaction_route in STAC_TRANSACTION_ROUTES:
        method, path = transaction_route.split(" ")
        transaction_routes.add("{} {}".format(method, app.state.router_prefix + path))

    api_routes = get_flattened_routes(api_client.app)
    assert not transaction_routes - api_routes


async def test_app_transaction_extension(
    app_client, load_test_data, load_test_collection
):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201


async def test_app_query_extension(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    params = {"query": {"proj:epsg": {"eq": item["properties"]["proj:epsg"]}}}
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1

    params["query"] = quote_plus(json.dumps(params["query"]))
    resp = await app_client.get("/search", params=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1


async def test_app_query_extension_limit_1(
    load_test_data, app_client, load_test_collection
):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    params = {"limit": 1}
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1


async def test_app_query_extension_limit_eq0(app_client):
    params = {"limit": 0}
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 400


async def test_app_query_extension_limit_lt0(
    load_test_data, app_client, load_test_collection
):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    params = {"limit": -1}
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 400


async def test_app_query_extension_limit_gt10000(
    load_test_data, app_client, load_test_collection
):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    params = {"limit": 10001}
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200


async def test_app_query_extension_gt(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    params = {"query": {"proj:epsg": {"gt": item["properties"]["proj:epsg"]}}}
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 0


async def test_app_query_extension_gte(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    params = {"query": {"proj:epsg": {"gte": item["properties"]["proj:epsg"]}}}
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1


async def test_app_query_extension_neq(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    params = {"query": {"proj:epsg": {"neq": item["properties"]["proj:epsg"]}}}
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 0

    params["query"] = quote_plus(json.dumps(params["query"]))
    resp = await app_client.get("/search", params=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 0


async def test_app_collection_fields_extension(
    load_test_data, app_client, load_test_collection, app
):
    res = await app_client.get("/_mgmt/health")
    pgstac_version = res.json()["pgstac"]["pgstac_version"]

    fields = ["title"]
    resp = await app_client.get("/collections", params={"fields": ",".join(fields)})

    assert resp.status_code == 200

    resp_json = resp.json()
    resp_collections = resp_json["collections"]

    assert len(resp_collections) > 0
    # NOTE: It's a bug that 'collection' is always included; see #327
    if tuple(map(int, pgstac_version.split("."))) < (0, 9, 9):
        constant_fields = ["id", "links", "collection"]
    else:
        constant_fields = ["id", "links"]

    for collection in resp_collections:
        assert set(collection.keys()) == set(fields + constant_fields)


async def test_app_item_fields_extension(
    load_test_data, app_client, load_test_collection, load_test_item, app
):
    coll = load_test_collection
    fields = ["id", "geometry"]
    resp = await app_client.get(
        f"/collections/{coll['id']}/items", params={"fields": ",".join(fields)}
    )

    assert resp.status_code == 200

    resp_json = resp.json()
    features = resp_json["features"]

    assert len(features) > 0
    # These fields are always included in items
    constant_fields = ["id", "links"]
    if not app.state.settings.use_api_hydrate:
        constant_fields.append("collection")
    for item in features:
        assert set(item.keys()) == set(fields + constant_fields)


async def test_app_sort_extension(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    first_item = load_test_data("test_item.json")
    item_date = datetime.strptime(
        first_item["properties"]["datetime"], "%Y-%m-%dT%H:%M:%SZ"
    )
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=first_item)
    assert resp.status_code == 201

    second_item = load_test_data("test_item.json")
    second_item["id"] = "another-item"
    another_item_date = item_date - timedelta(days=1)
    second_item["properties"]["datetime"] = another_item_date.strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=second_item)
    assert resp.status_code == 201

    params = {
        "collections": [coll["id"]],
        "sortby": [{"field": "datetime", "direction": "desc"}],
    }

    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert resp_json["features"][0]["id"] == first_item["id"]
    assert resp_json["features"][1]["id"] == second_item["id"]

    params = {
        "collections": [coll["id"]],
        "sortby": [{"field": "datetime", "direction": "asc"}],
    }
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert resp_json["features"][1]["id"] == first_item["id"]
    assert resp_json["features"][0]["id"] == second_item["id"]


async def test_search_invalid_date(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    first_item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=first_item)
    assert resp.status_code == 201

    params = {
        "datetime": "2020-XX-01/2020-10-30",
        "collections": [coll["id"]],
    }

    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 400


async def test_bbox_3d(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    first_item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=first_item)
    assert resp.status_code == 201

    australia_bbox = [106.343365, -47.199523, 0.1, 168.218365, -19.437288, 0.1]
    params = {
        "bbox": australia_bbox,
        "collections": [coll["id"]],
    }
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200

    resp_json = resp.json()
    assert len(resp_json["features"]) == 1


async def test_app_search_response(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    params = {
        "collections": [coll["id"]],
    }
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()

    assert resp_json.get("type") == "FeatureCollection"
    # stac_version and stac_extensions were removed in v1.0.0-beta.3
    assert resp_json.get("stac_version") is None
    assert resp_json.get("stac_extensions") is None


async def test_search_point_intersects(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    new_coordinates = []
    for coordinate in item["geometry"]["coordinates"][0]:
        new_coordinates.append([coordinate[0] * -1, coordinate[1] * -1])
    item["id"] = "test-item-other-hemispheres"
    item["geometry"]["coordinates"] = [new_coordinates]
    item["bbox"] = [value * -1 for value in item["bbox"]]
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    point = [150.04, -33.14]
    intersects = {"type": "Point", "coordinates": point}

    params = {
        "intersects": intersects,
        "collections": [item["collection"]],
    }
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1

    params["intersects"] = json.dumps(params["intersects"])
    resp = await app_client.get("/search", params=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1


async def test_search_line_string_intersects(
    load_test_data, app_client, load_test_collection
):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=item)
    assert resp.status_code == 201

    line = [[150.04, -33.14], [150.22, -33.89]]
    intersects = {"type": "LineString", "coordinates": line}

    params = {
        "intersects": intersects,
        "collections": [item["collection"]],
    }
    resp = await app_client.post("/search", json=params)
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1


@pytest.mark.asyncio
async def test_landing_forwarded_header(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    await app_client.post(f"/collections/{coll['id']}/items", json=item)
    response = (
        await app_client.get(
            "/",
            headers={
                "Forwarded": "proto=https;host=test:1234",
                "X-Forwarded-Proto": "http",
                "X-Forwarded-Port": "4321",
            },
        )
    ).json()
    for link in response["links"]:
        assert link["href"].startswith("https://test:1234/")


@pytest.mark.asyncio
async def test_search_forwarded_header(load_test_data, app_client, load_test_collection):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    await app_client.post(f"/collections/{coll['id']}/items", json=item)
    resp = await app_client.post(
        "/search",
        json={
            "collections": [item["collection"]],
        },
        headers={"Forwarded": "proto=https;host=test:1234"},
    )
    features = resp.json()["features"]
    assert len(features) > 0
    for feature in features:
        for link in feature["links"]:
            assert link["href"].startswith("https://test:1234/")


@pytest.mark.asyncio
async def test_search_x_forwarded_headers(
    load_test_data, app_client, load_test_collection
):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    await app_client.post(f"/collections/{coll['id']}/items", json=item)
    resp = await app_client.post(
        "/search",
        json={
            "collections": [item["collection"]],
        },
        headers={
            "X-Forwarded-Proto": "https",
            "X-Forwarded-Port": "1234",
        },
    )
    features = resp.json()["features"]
    assert len(features) > 0
    for feature in features:
        for link in feature["links"]:
            assert link["href"].startswith("https://test:1234/")


@pytest.mark.asyncio
async def test_search_duplicate_forward_headers(
    load_test_data, app_client, load_test_collection
):
    coll = load_test_collection
    item = load_test_data("test_item.json")
    await app_client.post(f"/collections/{coll['id']}/items", json=item)
    resp = await app_client.post(
        "/search",
        json={
            "collections": [item["collection"]],
        },
        headers={
            "Forwarded": "proto=https;host=test:1234",
            "X-Forwarded-Proto": "http",
            "X-Forwarded-Port": "4321",
        },
    )
    features = resp.json()["features"]
    assert len(features) > 0
    for feature in features:
        for link in feature["links"]:
            assert link["href"].startswith("https://test:1234/")


@pytest.mark.asyncio
async def test_base_queryables(load_test_data, app_client, load_test_collection):
    resp = await app_client.get("/queryables")
    assert resp.status_code == 200
    assert resp.headers["Content-Type"] == "application/schema+json"
    q = resp.json()
    assert q["$id"].endswith("/queryables")
    assert q["type"] == "object"
    assert "properties" in q
    assert "id" in q["properties"]


@pytest.mark.asyncio
async def test_collection_queryables(load_test_data, app_client, load_test_collection):
    resp = await app_client.get("/collections/test-collection/queryables")
    assert resp.status_code == 200
    assert resp.headers["Content-Type"] == "application/schema+json"
    q = resp.json()
    assert q["$id"].endswith("/collections/test-collection/queryables")
    assert q["type"] == "object"
    assert "properties" in q
    assert "id" in q["properties"]


@pytest.mark.asyncio
async def test_get_collections_search(
    app_client, load_test_collection, load_test2_collection
):
    # this search should only return a single collection
    resp = await app_client.get(
        "/collections",
        params={"datetime": "2010-01-01T00:00:00Z/2010-01-02T00:00:00Z"},
    )
    assert len(resp.json()["collections"]) == 1
    assert resp.json()["collections"][0]["id"] == load_test2_collection.id

    # same with this one
    resp = await app_client.get(
        "/collections",
        params={"datetime": "2020-01-01T00:00:00Z/.."},
    )
    assert len(resp.json()["collections"]) == 1
    assert resp.json()["collections"][0]["id"] == load_test_collection["id"]

    # no params should return both collections
    resp = await app_client.get(
        "/collections",
    )
    assert len(resp.json()["collections"]) == 2

    # this search should return test collection 1 first
    resp = await app_client.get(
        "/collections",
        params={"sortby": "title"},
    )
    assert resp.json()["collections"][0]["id"] == load_test_collection["id"]
    assert resp.json()["collections"][1]["id"] == load_test2_collection.id

    # this search should return test collection 2 first
    resp = await app_client.get(
        "/collections",
        params={"sortby": "-title"},
    )
    assert resp.json()["collections"][1]["id"] == load_test_collection["id"]
    assert resp.json()["collections"][0]["id"] == load_test2_collection.id


@pytest.mark.asyncio
async def test_get_collections_uses_clean_search_args_override(
    app_client, load_test_collection, monkeypatch
):
    """Test that a `_clean_search_args` override still applies to `GET /collections`."""
    original = CoreCrudClient._clean_search_args
    calls = []

    def tracking_clean_search_args(self, base_args, **kwargs):
        calls.append(kwargs)
        return original(self, base_args, **kwargs)

    monkeypatch.setattr(CoreCrudClient, "_clean_search_args", tracking_clean_search_args)

    resp = await app_client.get("/collections", params={"sortby": "title"})
    assert resp.status_code == 200
    assert len(calls) == 1
    assert calls[0]["sortby"] == ["title"]


def test_clean_search_args_positional_arguments():
    """Test that subclasses can still pass `_clean_search_args` arguments positionally."""
    clean = CoreCrudClient()._clean_search_args({}, None, "2020-01-01T00:00:00Z")
    assert clean == {"datetime": "2020-01-01T00:00:00Z"}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/search", "/collections"])
@pytest.mark.parametrize(
    "params",
    [
        {"filter": "title = ", "filter-lang": "cql2-text"},
        {"filter": "notapredicate", "filter-lang": "cql2-text"},
        {"filter": "{not json", "filter-lang": "cql2-json"},
        {"filter": '{"property": "title"}', "filter-lang": "cql2-json"},
    ],
)
async def test_get_invalid_filter(app_client, path, params):
    """Test that a malformed or non-boolean filter returns 400 on GET routes."""
    resp = await app_client.get(path, params=params)
    assert resp.status_code == 400


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path,key",
    [("/search", "features"), ("/collections", "collections")],
)
@pytest.mark.parametrize(
    "filter_expr,filter_lang,matches_all",
    [
        ("true", "cql2-text", True),
        ("TRUE", "cql2-text", True),
        ("false", "cql2-text", False),
        ("true", "cql2-json", True),
        ("false", "cql2-json", False),
        ("NOT false", "cql2-text", True),
        ("NOT true", "cql2-text", False),
        ("true AND false", "cql2-text", False),
        ("false OR true", "cql2-text", True),
    ],
)
async def test_get_boolean_literal_filter(
    app_client,
    load_test_collection,
    load_test_item,
    path,
    key,
    filter_expr,
    filter_lang,
    matches_all,
):
    """Test that a CQL2 boolean literal matches everything (true) or nothing (false).

    pgstac renders a boolean literal as text, which Postgres rejects as an
    argument of AND/OR/NOT, so these used to fail with a 500 (or a 400 for a
    bare literal on `/search`).
    """
    unfiltered = await app_client.get(path)
    assert unfiltered.status_code == 200
    total = len(unfiltered.json()[key])
    assert total > 0

    resp = await app_client.get(
        path, params={"filter": filter_expr, "filter-lang": filter_lang}
    )
    assert resp.status_code == 200
    assert len(resp.json()[key]) == (total if matches_all else 0)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path,key", [("/search", "features"), ("/collections", "collections")]
)
@pytest.mark.parametrize(
    "template,expected",
    [
        ("true AND id = '{id}'", 1),
        ("false AND id = '{id}'", 0),
        ("false OR id = '{id}'", 1),
        ("id = '{id}' OR true", 1),
        ("NOT false AND id = '{id}'", 1),
        ("NOT true OR id = '{id}'", 1),
    ],
)
async def test_get_boolean_literal_combined_filter(
    app_client,
    load_test_collection,
    load_test_item,
    path,
    key,
    template,
    expected,
):
    """Test boolean literals combined with a real predicate in a cql2-text filter."""
    target = load_test_item["id"] if path == "/search" else load_test_collection["id"]
    resp = await app_client.get(
        path,
        params={"filter": template.format(id=target), "filter-lang": "cql2-text"},
    )
    assert resp.status_code == 200
    assert len(resp.json()[key]) == expected


@pytest.mark.asyncio
async def test_post_search_boolean_literal_filter(
    app_client, load_test_collection, load_test_item
):
    """Test boolean literals nested in a cql2-json POST /search filter."""
    is_item = {"op": "=", "args": [{"property": "id"}, load_test_item["id"]]}
    for op, literal, expected in [
        ("and", True, 1),
        ("and", False, 0),
        ("or", True, 1),
        ("or", False, 1),
    ]:
        resp = await app_client.post(
            "/search",
            json={
                "filter-lang": "cql2-json",
                "filter": {"op": op, "args": [literal, is_item]},
            },
        )
        assert resp.status_code == 200, (op, literal)
        assert len(resp.json()["features"]) == expected, (op, literal)


def test_replace_boolean_literals():
    """Test that only boolean literals in boolean position are replaced."""
    true_expr = {"op": "=", "args": [1, 1]}
    false_expr = {"op": "=", "args": [1, 0]}

    assert replace_boolean_literals(True) == true_expr
    assert replace_boolean_literals(False) == false_expr
    assert replace_boolean_literals({"op": "NOT", "args": [False]}) == {
        "op": "NOT",
        "args": [false_expr],
    }

    # a boolean used as a *value* in a comparison must be left alone
    comparison = {"op": "=", "args": [{"property": "flag"}, True]}
    flt = {"op": "and", "args": [comparison, {"op": "or", "args": [False, comparison]}]}
    assert replace_boolean_literals(flt) == {
        "op": "and",
        "args": [comparison, {"op": "or", "args": [false_expr, comparison]}],
    }
    # the input is not mutated
    assert flt["args"][1]["args"][0] is False

    # anything else passes through untouched
    other = {
        "op": "s_intersects",
        "args": [{"property": "geometry"}, {"bbox": [0, 0, 1, 1]}],
    }
    assert replace_boolean_literals(other) == other
    assert replace_boolean_literals({"op": "and", "args": "not-a-list"}) == {
        "op": "and",
        "args": "not-a-list",
    }


@pytest.mark.asyncio
async def test_get_collections_search_query(
    app_client, load_test_collection, load_test2_collection
):
    # the backend injects a `type = Collection` constraint on /collections; when
    # the client uses the legacy `query` parameter it must be merged into `query`
    # since pgstac rejects a `query` + `filter` payload
    query = quote_plus(json.dumps({"id": {"eq": load_test_collection["id"]}}))
    resp = await app_client.get("/collections", params={"query": query})
    assert resp.status_code == 200
    collections = resp.json()["collections"]
    assert len(collections) == 1
    assert collections[0]["id"] == load_test_collection["id"]
    assert collections[0]["type"] == "Collection"

    # catalogs are still excluded even when a `query` would match them
    resp = await app_client.post(
        "/catalogs",
        json={
            "id": "test-catalog-query",
            "type": "Catalog",
            "description": "catalog that should never appear in /collections",
            "stac_version": "1.0.0",
            "links": [],
        },
    )
    assert resp.status_code == 201
    query = quote_plus(json.dumps({"id": {"eq": "test-catalog-query"}}))
    resp = await app_client.get("/collections", params={"query": query})
    assert resp.status_code == 200
    assert len(resp.json()["collections"]) == 0

    # the cql2 `filter` parameter still works through the AND-wrapped path
    cql2_filter = json.dumps(
        {"op": "=", "args": [{"property": "id"}, load_test2_collection.id]}
    )
    resp = await app_client.get(
        "/collections",
        params={"filter-lang": "cql2-json", "filter": cql2_filter},
    )
    assert resp.status_code == 200
    collections = resp.json()["collections"]
    assert len(collections) == 1
    assert collections[0]["id"] == load_test2_collection.id

    # sending `query` and `filter` together is a client error
    resp = await app_client.get(
        "/collections",
        params={
            "query": query,
            "filter-lang": "cql2-json",
            "filter": cql2_filter,
        },
    )
    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_item_collection_filter_bbox(
    load_test_data, app_client, load_test_collection
):
    coll = load_test_collection
    first_item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=first_item)
    assert resp.status_code == 201

    bbox = "100,-50,170,-20"
    resp = await app_client.get(f"/collections/{coll['id']}/items", params={"bbox": bbox})
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1

    bbox = "1,2,3,4"
    resp = await app_client.get(f"/collections/{coll['id']}/items", params={"bbox": bbox})
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 0


@pytest.mark.asyncio
async def test_item_collection_filter_datetime(
    load_test_data, app_client, load_test_collection
):
    coll = load_test_collection
    first_item = load_test_data("test_item.json")
    resp = await app_client.post(f"/collections/{coll['id']}/items", json=first_item)
    assert resp.status_code == 201

    datetime_range = "2020-01-01T00:00:00.00Z/.."
    resp = await app_client.get(
        f"/collections/{coll['id']}/items", params={"datetime": datetime_range}
    )
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 1

    datetime_range = "2018-01-01T00:00:00.00Z/2019-01-01T00:00:00.00Z"
    resp = await app_client.get(
        f"/collections/{coll['id']}/items", params={"datetime": datetime_range}
    )
    assert resp.status_code == 200
    resp_json = resp.json()
    assert len(resp_json["features"]) == 0


@pytest.mark.asyncio
async def test_bad_collection_queryables(
    load_test_data, app_client, load_test_collection
):
    resp = await app_client.get("/collections/bad-collection/queryables")
    assert resp.status_code == 404


async def test_deleting_items_with_identical_ids(app_client):
    collection_a = Collection("collection-a", "The first collection", DEFAULT_EXTENT)
    collection_b = Collection("collection-b", "The second collection", DEFAULT_EXTENT)
    item = Item("the-item", GLOBAL_GEOMETRY, GLOBAL_BBOX, datetime.now(), {})

    for collection in (collection_a, collection_b):
        response = await app_client.post(
            "/collections", json=collection.to_dict(include_self_link=False)
        )
        assert response.status_code == 201
        item_as_dict = item.to_dict(include_self_link=False)
        item_as_dict["collection"] = collection.id
        response = await app_client.post(
            f"/collections/{collection.id}/items", json=item_as_dict
        )
        assert response.status_code == 201
        response = await app_client.get(f"/collections/{collection.id}/items")
        assert response.status_code == 200, response.json()
        assert len(response.json()["features"]) == 1

    for collection in (collection_a, collection_b):
        response = await app_client.delete(
            f"/collections/{collection.id}/items/{item.id}"
        )
        assert response.status_code == 200, response.json()
        response = await app_client.get(f"/collections/{collection.id}/items")
        assert response.status_code == 200, response.json()
        assert not response.json()["features"]


@pytest.mark.parametrize("direction", ("asc", "desc"))
async def test_sorting_and_paging(app_client, load_test_collection, direction: str):
    collection_id = load_test_collection["id"]
    for i in range(10):
        item = Item(
            id=f"item-{i}",
            geometry={"type": "Point", "coordinates": [-105.1019, 40.1672]},
            bbox=[-105.1019, 40.1672, -105.1019, 40.1672],
            datetime=datetime.now(),
            properties={
                "eo:cloud_cover": 42 + i if i % 3 != 0 else None,
            },
        )
        item.collection_id = collection_id
        response = await app_client.post(
            f"/collections/{collection_id}/items",
            json=item.to_dict(include_self_link=False, transform_hrefs=False),
        )
        assert response.status_code == 201

    async def search(query: Dict[str, Any]) -> List[Item]:
        items: List[Item] = []
        while True:
            response = await app_client.post("/search", json=query)
            json = response.json()
            assert response.status_code == 200, json
            items.extend((Item.from_dict(d) for d in json["features"]))
            next_link = next(
                (link for link in json["links"] if link["rel"] == "next"), None
            )
            if next_link is None:
                return items
            else:
                query = next_link["body"]

    query = {
        "collections": [collection_id],
        "sortby": [{"field": "properties.eo:cloud_cover", "direction": direction}],
        "limit": 5,
    }
    items = await search(query)
    assert len(items) == 10, items


@pytest.mark.asyncio
async def test_wrapped_function(load_test_data, pgstac) -> None:
    # Ensure wrappers, e.g. Planetary Computer's rate limiting, work.
    # https://github.com/gadomski/planetary-computer-apis/blob/2719ccf6ead3e06de0784c39a2918d4d1811368b/pccommon/pccommon/redis.py#L205-L238

    T = TypeVar("T")

    def wrap() -> Callable[
        [Callable[..., Coroutine[Any, Any, T]]],
        Callable[..., Coroutine[Any, Any, T]],
    ]:
        def decorator(
            fn: Callable[..., Coroutine[Any, Any, T]],
        ) -> Callable[..., Coroutine[Any, Any, T]]:
            async def _wrapper(*args: Any, **kwargs: Any) -> T:
                request: Optional[Request] = kwargs.get("request")
                if request:
                    pass  # This is where rate limiting would be applied
                else:
                    raise ValueError(f"Missing request in {fn.__name__}")
                return await fn(*args, **kwargs)

            return _wrapper

        return decorator

    class Client(CoreCrudClient):
        @wrap()
        async def get_collection(
            self, collection_id: str, request: Request, **kwargs
        ) -> stac_types.Item:
            return await super().get_collection(collection_id, request=request, **kwargs)

    settings = Settings(
        testing=True,
    )

    postgres_settings = PostgresSettings(
        pguser=pgstac.user,
        pgpassword=pgstac.password,
        pghost=pgstac.host,
        pgport=pgstac.port,
        pgdatabase=pgstac.dbname,
    )

    extensions = [
        TransactionExtension(client=TransactionsClient(), settings=settings),
        FieldsExtension(),
    ]
    post_request_model = create_post_request_model(extensions, base_model=PgstacSearch)
    get_request_model = create_get_request_model(extensions)

    collection_search_extension = CollectionSearchExtension.from_extensions(
        extensions=[
            FieldsExtension(conformance_classes=[FieldsConformanceClasses.COLLECTIONS]),
        ]
    )

    api = StacApi(
        client=Client(pgstac_search_model=post_request_model),
        settings=settings,
        extensions=extensions,
        search_post_request_model=post_request_model,
        search_get_request_model=get_request_model,
        collections_get_request_model=collection_search_extension.GET,
        middlewares=[
            Middleware(BrotliMiddleware),
            Middleware(ProxyHeaderMiddleware),
            Middleware(
                CORSMiddleware,
                allow_origins=settings.cors_origins,
                allow_origin_regex=settings.cors_origin_regex,
                allow_methods=settings.cors_methods,
                allow_credentials=settings.cors_credentials,
                allow_headers=settings.cors_headers,
                max_age=600,
            ),
        ],
    )
    app = api.app
    await connect_to_db(
        app,
        postgres_settings=postgres_settings,
        add_write_connection_pool=True,
    )
    try:
        async with AsyncClient(transport=ASGITransport(app=app)) as client:
            response = await client.post(
                "http://test/collections",
                json=load_test_data("test_collection.json"),
            )
            assert response.status_code == 201
            response = await client.post(
                "http://test/collections/test-collection/items",
                json=load_test_data("test_item.json"),
            )
            assert response.status_code == 201
            response = await client.get(
                "http://test/collections/test-collection/items/test-item"
            )
            assert response.status_code == 200
    finally:
        await close_db_connection(app)


@pytest.mark.asyncio
@pytest.mark.parametrize("validation", [True, False])
@pytest.mark.parametrize("hydrate", [True, False])
async def test_no_extension(hydrate, validation, load_test_data, pgstac) -> None:
    """test PgSTAC with no extension."""
    settings = Settings(
        testing=True,
        use_api_hydrate=hydrate,
        enable_response_models=validation,
    )
    postgres_settings = PostgresSettings(
        pguser=pgstac.user,
        pgpassword=pgstac.password,
        pghost=pgstac.host,
        pgport=pgstac.port,
        pgdatabase=pgstac.dbname,
    )
    extensions = [
        TransactionExtension(client=TransactionsClient(), settings=settings),
    ]
    post_request_model = create_post_request_model(extensions, base_model=PgstacSearch)
    api = StacApi(
        client=CoreCrudClient(pgstac_search_model=post_request_model),
        settings=settings,
        extensions=extensions,
        search_post_request_model=post_request_model,
        middlewares=[
            Middleware(BrotliMiddleware),
            Middleware(ProxyHeaderMiddleware),
            Middleware(
                CORSMiddleware,
                allow_origins=settings.cors_origins,
                allow_origin_regex=settings.cors_origin_regex,
                allow_methods=settings.cors_methods,
                allow_credentials=settings.cors_credentials,
                allow_headers=settings.cors_headers,
                max_age=600,
            ),
        ],
    )
    app = api.app
    await connect_to_db(
        app,
        postgres_settings=postgres_settings,
        add_write_connection_pool=True,
    )
    try:
        async with AsyncClient(transport=ASGITransport(app=app)) as client:
            response = await client.post(
                "http://test/collections",
                json=load_test_data("test_collection.json"),
            )
            assert response.status_code == 201
            response = await client.post(
                "http://test/collections/test-collection/items",
                json=load_test_data("test_item.json"),
            )
            assert response.status_code == 201

            landing = await client.get("http://test/")
            assert landing.status_code == 200, landing.text
            assert "Queryables" not in [
                link.get("title") for link in landing.json()["links"]
            ]

            collection = await client.get("http://test/collections/test-collection")
            assert collection.status_code == 200, collection.text

            collections = await client.get("http://test/collections")
            assert collections.status_code == 200, collections.text

            # datetime should be ignored
            collection_datetime = await client.get(
                "http://test/collections/test-collection",
                params={
                    "datetime": "2000-01-01T00:00:00Z/2000-12-31T00:00:00Z",
                },
            )
            assert collection_datetime.text == collection.text

            item = await client.get(
                "http://test/collections/test-collection/items/test-item"
            )
            assert item.status_code == 200, item.text

            item_collection = await client.get(
                "http://test/collections/test-collection/items",
                params={"limit": 10},
            )
            assert item_collection.status_code == 200, item_collection.text

            get_search = await client.get(
                "http://test/search",
                params={
                    "collections": ["test-collection"],
                },
            )
            assert get_search.status_code == 200, get_search.text

            post_search = await client.post(
                "http://test/search",
                json={
                    "collections": ["test-collection"],
                },
            )
            assert post_search.status_code == 200, post_search.text

            get_search = await client.get(
                "http://test/search",
                params={
                    "collections": ["test-collection"],
                    "fields": "properties.datetime",
                },
            )
            # fields should be ignored
            assert get_search.status_code == 200, get_search.text
            props = get_search.json()["features"][0]["properties"]
            assert len(props) > 1

            post_search = await client.post(
                "http://test/search",
                json={
                    "collections": ["test-collection"],
                    "fields": {
                        "include": ["properties.datetime"],
                    },
                },
            )
            # fields should be ignored
            assert post_search.status_code == 200, post_search.text
            props = get_search.json()["features"][0]["properties"]
            assert len(props) > 1

    finally:
        await close_db_connection(app)


async def test_default_app(default_client, default_app, load_test_data):
    api_routes = get_flattened_routes(default_app)
    assert set(STAC_CORE_ROUTES).issubset(api_routes)
    assert set(STAC_TRANSACTION_ROUTES).issubset(api_routes)

    # Load collections
    col = load_test_data("test_collection.json")
    resp = await default_client.post("/collections", json=col)
    assert resp.status_code == 201

    # Load items
    item = load_test_data("test_item.json")
    resp = await default_client.post(f"/collections/{col['id']}/items", json=item)
    assert resp.status_code == 201

    resp = await default_client.get("/conformance")
    assert resp.status_code == 200
    conf = resp.json()["conformsTo"]
    assert (
        "https://api.stacspec.org/v1.0.0/ogcapi-features/extensions/transaction" in conf
    )
    assert "https://api.stacspec.org/v1.0.0/collections/extensions/transaction" in conf
    assert "http://www.opengis.net/spec/cql2/1.0/conf/basic-cql2" in conf
    assert "http://www.opengis.net/spec/ogcapi-common-2/1.0/conf/simple-query" in conf
    assert "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/core" in conf
    assert (
        "http://www.opengis.net/spec/ogcapi-features-3/1.0/conf/features-filter" in conf
    )
    assert "http://www.opengis.net/spec/ogcapi-features-3/1.0/conf/filter" in conf
    assert "https://api.stacspec.org/v1.0.0-rc.1/collection-search" in conf
    assert "https://api.stacspec.org/v1.0.0/collections" in conf
    assert "https://api.stacspec.org/v1.0.0/ogcapi-features#query" in conf
    assert "https://api.stacspec.org/v1.1.0/ogcapi-features#sort" in conf


async def test_app_transactions_validate_extension(
    app_client_validate_ext, load_test_data
):
    coll = load_test_data("test_collection.json")
    # Add attribution extension
    # https://github.com/stac-extensions/attribution
    coll["stac_extensions"] = [
        "https://stac-extensions.github.io/attribution/v0.1.0/schema.json",
    ]

    resp = await app_client_validate_ext.post("/collections", json=coll)
    assert resp.status_code == 422
    assert "STAC Extensions failed validation:" in resp.json()["detail"]

    # add attribution
    coll["attribution"] = "something"
    resp = await app_client_validate_ext.post("/collections", json=coll)
    assert resp.status_code == 201

    resp = await app_client_validate_ext.patch(
        f"/collections/{coll['id']}",
        json=[{"op": "remove", "path": "/attribution"}],
    )
    assert resp.status_code == 422
    assert "STAC Extensions failed validation:" in resp.json()["detail"]

    item = load_test_data("test_item.json")
    item["stac_extensions"].append(
        "https://stac-extensions.github.io/attribution/v0.1.0/schema.json",
    )
    resp = await app_client_validate_ext.post(
        f"/collections/{coll['id']}/items", json=item
    )
    assert resp.status_code == 422
    assert "STAC Extensions failed validation:" in resp.json()["detail"]

    item["properties"]["attribution"] = "something"
    resp = await app_client_validate_ext.post(
        f"/collections/{coll['id']}/items", json=item
    )
    assert resp.status_code == 201
