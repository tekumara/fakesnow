"""ASGI application factory hosting the Snowflake Connector HTTP API and SQL API v2."""

from __future__ import annotations

import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from starlette.applications import Starlette

from fakesnow.instance import FakeSnow
from fakesnow.wire.connector_api import ConnectorApi
from fakesnow.wire.sql_api import SqlApi


def create_app(*, db_path: str | os.PathLike | None = None) -> Starlette:
    """Create a scoped ASGI application with its own FakeSnow instance and lifecycle cleanup."""
    shared_fs = FakeSnow(db_path=db_path)
    connector_api = ConnectorApi(shared_fs)
    sql_api = SqlApi(shared_fs)

    @asynccontextmanager
    async def lifespan(_app: Starlette) -> AsyncGenerator[None]:
        try:
            yield
        finally:
            connector_api.close()
            shared_fs.close()

    return Starlette(
        debug=True,
        routes=[*connector_api.routes, *sql_api.routes],
        lifespan=lifespan,
    )
