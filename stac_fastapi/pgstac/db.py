"""Database connection handling."""

import json
from collections.abc import AsyncIterator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from typing import Any, Literal

from asyncpg import Connection, Pool, exceptions
from buildpg import V, asyncpg, render
from fastapi import FastAPI, HTTPException, Request
from pydantic_core import from_json
from stac_fastapi.types.errors import (
    ConflictError,
    DatabaseError,
    ForeignKeyError,
    NotFoundError,
)

from stac_fastapi.pgstac.config import PostgresSettings

PARENT_IDS = "parent_ids"


async def con_init(conn):
    """Set JSON/JSONB codecs (stdlib encoder, pydantic-core decoder)."""
    await conn.set_type_codec(
        "json",
        encoder=json.dumps,
        decoder=from_json,
        schema="pg_catalog",
    )
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=from_json,
        schema="pg_catalog",
    )


ConnectionGetter = Callable[[Request, Literal["r", "w"]], AsyncIterator[Connection]]


async def _create_pool(
    settings: PostgresSettings,
    pool_kwargs: dict[str, Any] | None = None,
) -> Pool:
    """Create a connection pool.

    `pool_kwargs` are passed to `asyncpg.create_pool` and override the defaults
    derived from `settings`.
    """
    pool_kwargs = pool_kwargs or {}

    server_settings = settings.server_settings.model_dump()
    if settings.update_collection_extent:
        server_settings["pgstac.update_collection_extent"] = "true"

    kwargs: dict[str, Any] = {
        "min_size": settings.db_min_conn_size,
        "max_size": settings.db_max_conn_size,
        "max_queries": settings.db_max_queries,
        "max_inactive_connection_lifetime": settings.db_max_inactive_conn_lifetime,
        "init": con_init,
        "server_settings": server_settings,
        **pool_kwargs,
    }
    return await asyncpg.create_pool(settings.connection_string, **kwargs)


async def connect_to_db(
    app: FastAPI,
    get_conn: ConnectionGetter | None = None,
    postgres_settings: PostgresSettings | None = None,
    add_write_connection_pool: bool = False,
    write_postgres_settings: PostgresSettings | None = None,
    pool_kwargs: dict[str, Any] | None = None,
    write_pool_kwargs: dict[str, Any] | None = None,
) -> None:
    """Create connection pools & connection retriever on application.

    Args:
        app: FastAPI application.
        get_conn: Connection retriever. Defaults to `get_connection`.
        postgres_settings: Settings for the read pool. Defaults to
            `PostgresSettings()`, read from the environment.
        add_write_connection_pool: Whether to create a write pool.
        write_postgres_settings: Settings for the write pool. Defaults to
            `postgres_settings`.
        pool_kwargs: Extra keyword arguments for `asyncpg.create_pool` for the
            read pool, overriding the defaults derived from the settings. For
            example, `{"password": get_token, "ssl": "require"}` where `get_token`
            is a (sync or async) callable that asyncpg calls for each new
            connection. Values replace the defaults rather than merging: e.g.
            overriding `init` drops the orjson codecs, and overriding
            `server_settings` drops the default `search_path`.
        write_pool_kwargs: Same as `pool_kwargs`, for the write pool. Defaults to
            `pool_kwargs`.
    """
    if not postgres_settings:
        # NOTE: for some reason mypy fails to recognize that attributes can be set by Env
        postgres_settings = PostgresSettings()  # type: ignore

    app.state.readpool = await _create_pool(postgres_settings, pool_kwargs)

    if add_write_connection_pool:
        if not write_postgres_settings:
            write_postgres_settings = postgres_settings
        if write_pool_kwargs is None:
            write_pool_kwargs = pool_kwargs

        app.state.writepool = await _create_pool(
            write_postgres_settings, write_pool_kwargs
        )

    app.state.get_connection = get_conn if get_conn else get_connection


async def close_db_connection(app: FastAPI) -> None:
    """Close connection."""
    if pool := getattr(app.state, "readpool", None):
        await pool.close()
    if pool := getattr(app.state, "writepool", None):
        await pool.close()


@asynccontextmanager
async def get_connection(
    request: Request,
    readwrite: Literal["r", "w"] = "r",
) -> AsyncIterator[Connection]:
    """Retrieve connection from database conection pool."""
    pool = request.app.state.readpool
    if readwrite == "w":
        pool = getattr(request.app.state, "writepool", None)
        if not pool:
            raise HTTPException(
                status_code=500,
                detail="Could not find connection pool for write operations",
            )

    with translate_pgstac_errors():
        async with pool.acquire() as conn:
            yield conn


# Advisory lock key serializing every `parent_ids` mutation — link, unlink,
# catalog deletes, and the document updates that re-inject `parent_ids` — so
# a concurrent operation cannot lose a membership or resurrect a dangling
# reference (#488).
PARENT_IDS_LOCK = "stac_fastapi.parent_ids"


async def lock_parent_ids(conn: Connection) -> None:
    """Serialize against every other `parent_ids` mutation (catalogs ext)."""
    await conn.execute(f"SELECT pg_advisory_xact_lock(hashtext('{PARENT_IDS_LOCK}'));")


async def dbfunc(conn: Connection, func: str, arg: str | dict | list):
    """Wrap PLPGSQL Functions.

    Keyword arguments:
    pool -- the asyncpg pool to use to connect to the database
    func -- the name of the PostgreSQL function to call
    arg -- the argument to the PostgreSQL function as either a string
    or a dict that will be converted into jsonb
    """
    with translate_pgstac_errors():
        if isinstance(arg, str):
            q, p = render(
                """
                SELECT * FROM :func(:item::text);
                """,
                func=V(func),
                item=arg,
            )
            return await conn.fetchval(q, *p)
        else:
            q, p = render(
                """
                SELECT * FROM :func(:item::text::jsonb);
                """,
                func=V(func),
                item=json.dumps(arg),
            )
            return await conn.fetchval(q, *p)


@contextmanager
def translate_pgstac_errors() -> Generator[None, None, None]:
    """Context manager that translates pgstac errors into FastAPI errors."""
    try:
        yield
    except exceptions.UniqueViolationError as e:
        raise ConflictError from e
    except exceptions.NoDataFoundError as e:
        raise NotFoundError from e
    except exceptions.NotNullViolationError as e:
        raise DatabaseError from e
    except exceptions.ForeignKeyViolationError as e:
        raise ForeignKeyError from e
