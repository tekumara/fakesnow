from __future__ import annotations

import contextlib
import importlib
import os
import sys
import unittest.mock as mock
from collections.abc import Generator, Sequence
from contextlib import contextmanager

import snowflake.connector
import snowflake.connector.pandas_tools

import fakesnow.dbapi as dbapi
from fakesnow.engine import FakeSnow


@contextmanager
def patch(
    extra_targets: str | Sequence[str] = [],
    create_database_on_connect: bool = True,
    create_schema_on_connect: bool = True,
    db_path: str | os.PathLike | None = None,
    nop_regexes: list[str] | None = None,
) -> Generator[None]:
    """Patch snowflake targets with fakes.

    The standard targets are:
      - snowflake.connector.connect
      - snowflake.connector.pandas_tools.write_pandas

    Args:
        extra_targets (str | Sequence[str], optional): Extra targets to patch. Defaults to [].

        Allows extra targets beyond the standard snowflake.connector targets to be patched. Needed because we cannot
        patch definitions, only usages, see https://docs.python.org/3/library/unittest.mock.html#where-to-patch

        create_database_on_connect (bool, optional): Create database if provided in connection. Defaults to True.
        create_schema_on_connect (bool, optional): Create schema if provided in connection. Defaults to True.
        db_path (str | os.PathLike | None, optional): Use existing database files from this path
            or create them here if they don't already exist. If None databases are in-memory. Defaults to None.
        nop_regexes (list[str] | None, optional): SQL statements matching these regexes (case-insensitive) will return
            the success response without being run. Useful to skip over SQL commands that aren't implemented yet.
            Defaults to None.

    Yields:
        Generator[None]: None.
    """

    # don't allow re-patching because the keys in the fake_fns dict will point to the fakes, and so we
    # won't be able to patch extra targets
    assert not isinstance(snowflake.connector.connect, mock.MagicMock), "Snowflake connector is already patched"

    fs = FakeSnow(
        create_database_on_connect=create_database_on_connect,
        create_schema_on_connect=create_schema_on_connect,
        db_path=db_path,
        nop_regexes=nop_regexes,
    )

    fake_fns = {
        snowflake.connector.connect: lambda *args, **kwargs: dbapi.connect_dbapi(fs, *args, **kwargs),
        snowflake.connector.pandas_tools.write_pandas: dbapi.write_pandas,
    }

    std_targets = ["snowflake.connector.connect", "snowflake.connector.pandas_tools.write_pandas"]

    stack = contextlib.ExitStack()
    try:
        for im in std_targets + list([extra_targets] if isinstance(extra_targets, str) else extra_targets):
            module_name = ".".join(im.split(".")[:-1])
            fn_name = im.split(".")[-1]
            # get module or try to import it if not loaded yet
            module = sys.modules.get(module_name) or importlib.import_module(module_name)
            fn = module.__dict__.get(fn_name)
            assert fn, f"No module var {im}"

            # if we imported the module above, it'll already be mocked because
            # it'll reference the standard targets which are mocked first
            if isinstance(fn, mock.MagicMock):
                continue

            fake = fake_fns.get(fn)
            assert fake, f"Module var {im} is {fn} and not one of {fake_fns.keys()}"

            p = mock.patch(im, side_effect=fake)
            stack.enter_context(p)

        yield None
    finally:
        stack.close()
        fs.close()


@contextmanager
def server(
    port: int | None = None, host: str = "127.0.0.1", session_parameters: dict[str, str | int | bool] | None = None
) -> Generator[dict]:
    """Start a fake snowflake server in a separate thread and yield connection kwargs.

    Args:
        port (int | None, optional): Port to run the server on. If None, an available port is chosen. Defaults to None.
        host (str): Host to run the server on. Defaults to "127.0.0.1".

    Yields:
        Generator[dict]: Connection parameters for the fake snowflake server.
    """
    import socket
    import threading
    from time import sleep

    import uvicorn

    import fakesnow.server

    # find an unused TCP port between 1024-65535
    if not port:
        with contextlib.closing(socket.socket(type=socket.SOCK_STREAM)) as sock:
            sock.bind((host, 0))
            port = sock.getsockname()[1]

    assert port
    app = fakesnow.server.create_app()
    server = uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_level="info"))
    thread = threading.Thread(target=server.run, name="fakesnow server", daemon=True)
    thread.start()

    while thread.is_alive() and not server.started:
        sleep(0.1)

    if not server.started:
        app.state.cleanup()
        raise RuntimeError("Failed to start server")

    try:
        timeout_kwargs = (
            {
                # disable retries on error
                "query_timeout": 1,
                "request_timeout": 1,
                # silence FutureWarning about default changing from True to None
                "enable_server_session_keep_alive_auto_detection": False,
            }
            if int(snowflake.connector.__version__.split(".", 1)[0]) >= 5
            # disable retries on error
            else {"network_timeout": 1}
        )
        yield {
            "user": "fake",
            "password": "snow",
            "account": "fakesnow",
            "host": "127.0.0.1",
            "port": port,
            "protocol": "http",
            # disable telemetry
            "session_parameters": {"CLIENT_OUT_OF_BAND_TELEMETRY_ENABLED": False} | (session_parameters or {}),
            **timeout_kwargs,
        }
    finally:
        server.should_exit = True
        # wait for server thread to end
        thread.join()
