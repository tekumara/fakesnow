"""ASGI application factory hosting the Snowflake Connector HTTP API and SQL API v2."""

from __future__ import annotations

import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response

from fakesnow.engine import FakeSnow
from fakesnow.wire.connector_api import ConnectorApi, ServerError
from fakesnow.wire.sql_api import SqlApi


def _handle_server_error(_request: Request, exc: Exception) -> Response:
    assert isinstance(exc, ServerError)
    return exc.response()


def create_app(*, db_path: str | os.PathLike | None = None) -> Starlette:
    """Create a scoped ASGI application with its own FakeSnow instance and lifecycle cleanup."""
    shared_fs = FakeSnow(db_path=db_path)
    connector_api = ConnectorApi(shared_fs)
    sql_api = SqlApi(shared_fs)
    closed = False

    def _close_sync() -> None:
        nonlocal closed
        if closed:
            return
        closed = True
        try:
            connector_api.close()
        finally:
            shared_fs.close()

    @asynccontextmanager
    async def lifespan(_app: Starlette) -> AsyncGenerator[None]:
        try:
            yield
        finally:
            try:
                await sql_api.close()
            finally:
                _close_sync()

    app = Starlette(
        debug=True,
        routes=[*connector_api.routes, *sql_api.routes],
        exception_handlers={ServerError: _handle_server_error},
        lifespan=lifespan,
    )
    app.state.cleanup = _close_sync
    return app
