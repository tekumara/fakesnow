"""Snowflake internal HTTP connector protocol (/session, /queries, /monitoring, /fs_bucket)."""

from __future__ import annotations

import asyncio
import glob
import gzip
import json
import logging
import os
import re
import secrets
from base64 import b64encode
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

import snowflake.connector.errors
from sqlglot import Expr, exp
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from fakesnow.cursor import FakeSnowflakeCursor
from fakesnow.dialect import parse_one, statement_type_of
from fakesnow.fakes import FakeSnowflakeConnection
from fakesnow.instance import FakeSnow
from fakesnow.storage import StageStorage
from fakesnow.transforms import SERVER_VERSION, stage
from fakesnow.types import Column, QueryResult, StatementType
from fakesnow.wire.codec import (
    columns_to_connector_rowtype,
    from_binding,
    to_arrow_ipc,
    to_json_rows,
    to_sf_arrow,
)

logger = logging.getLogger("fakesnow.server")
logger.handlers = logging.getLogger("uvicorn").handlers
logger.setLevel(logging.INFO)

# Clients that support Arrow results: CLIENT_APP_ID -> (session parameter, default, minimum Arrow version).
# Other clients (eg: PHP_PDO or omitted CLIENT_APP_ID) always receive JSON.
_ARROW_CLIENTS: dict[str, tuple[str, str, tuple[int, int, int] | None]] = {
    "PythonConnector": ("PYTHON_CONNECTOR_QUERY_RESULT_FORMAT", "ARROW", None),
    "JDBC": ("JDBC_QUERY_RESULT_FORMAT", "ARROW", None),
    "Go": ("GO_QUERY_RESULT_FORMAT", "ARROW", None),
    "ODBC": ("ODBC_QUERY_RESULT_FORMAT", "ARROW", None),
    ".NET": ("DOTNET_QUERY_RESULT_FORMAT", "JSON", (2, 1, 3)),
    "JavaScript": ("JS_QUERY_RESULT_FORMAT", "ARROW", (4, 0, 0)),
}


def _parse_version(version: object) -> tuple[int, int, int] | None:
    if not isinstance(version, str) or not (m := re.match(r"(\d+)\.(\d+)(?:\.(\d+))?", version)):
        return None
    return (int(m[1]), int(m[2]), int(m[3] or 0))


def _use_json_results(data: dict[str, Any], session_params: dict[str, Any]) -> bool:
    if not (rule := _ARROW_CLIENTS.get(data.get("CLIENT_APP_ID") or "")):
        return True
    param, default, min_version = rule
    if min_version and ((ver := _parse_version(data.get("CLIENT_APP_VERSION"))) is None or ver < min_version):
        return True
    return str(session_params.get(param) or default).upper() != "ARROW"


@dataclass
class ServerSession:
    conn: FakeSnowflakeConnection
    storage: StageStorage
    # JDBC can request upload URLs concurrently on one connection. DuckDB cannot
    # execute multiple statements concurrently on that connection.
    query_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    json_results: bool = True
    owned_fs: FakeSnow | None = None


@dataclass
class ServerError(Exception):
    status_code: int
    code: str
    message: str

    def response(self) -> JSONResponse:
        return JSONResponse(
            {"data": None, "code": self.code, "message": self.message, "success": False, "headers": None},
            status_code=self.status_code,
        )


async def _read_json_body(request: Request) -> dict[str, Any]:
    body = await request.body()
    if request.headers.get("Content-Encoding") == "gzip":
        body = gzip.decompress(body)
    return json.loads(body)


def _to_token(request: Request) -> str:
    if not (auth := request.headers.get("Authorization")):
        raise ServerError(status_code=401, code="390103", message="Session token not found in the request data.")
    return auth[17:-1]


class ConnectorApi:
    """Stateful handler for Snowflake's connector HTTP protocol."""

    def __init__(self, shared_fs: FakeSnow) -> None:
        self.shared_fs = shared_fs
        self.sessions: dict[str, ServerSession] = {}
        self._db_path_instances: dict[str, FakeSnow] = {}
        self._buckets: dict[str, StageStorage] = {shared_fs.storage.bucket_id: shared_fs.storage}
        self._session_counter = 0
        self.routes = [
            Route("/session/v1/login-request", self.login_request, methods=["POST"]),
            Route("/session", self.session, methods=["POST"]),
            Route("/session/heartbeat", self.session, methods=["POST"]),
            Route("/queries/v1/query-request", self.query_request, methods=["POST"]),
            Route("/queries/v1/abort-request", lambda _: JSONResponse({"success": True}), methods=["POST"]),
            Route("/fs_bucket/{path:path}", self.bucket_upload, methods=["HEAD", "PUT"]),
            Route("/monitoring/queries/{sfqid}", self.monitoring_query, methods=["GET"]),
            # Connector 5's status request includes a second slash.
            Route("/monitoring/queries//{sfqid}", self.monitoring_query, methods=["GET"]),
            Route("/queries/{sfqid}/result", self.query_result, methods=["GET"]),
        ]

    def close(self) -> None:
        for sess in list(self.sessions.values()):
            sess.conn.close()
            if sess.owned_fs is not None:
                sess.owned_fs.close()
        self.sessions.clear()
        for fs in self._db_path_instances.values():
            fs.close()
        self._db_path_instances.clear()
        self._buckets.clear()

    def _db_path_instance(self, db_path: str) -> FakeSnow:
        key = os.path.abspath(db_path)
        if (fs := self._db_path_instances.get(key)) is None:
            fs = FakeSnow(db_path=db_path)
            self._db_path_instances[key] = fs
        return fs

    def _to_session(self, token: str) -> ServerSession:
        if (sess := self.sessions.get(token)) is None:
            raise ServerError(status_code=401, code="390104", message="User must login again to access the service.")
        return sess

    async def login_request(self, request: Request) -> JSONResponse:
        database = request.query_params.get("databaseName") or None
        schema = request.query_params.get("schemaName") or None
        body_json = await _read_json_body(request)
        session_params = {name.upper(): value for name, value in body_json["data"]["SESSION_PARAMETERS"].items()}
        # Connector 5 sends session parameter values as strings.
        nop_regexes = session_params.get("NOP_REGEXES")
        if isinstance(nop_regexes, str):
            nop_regexes = json.loads(nop_regexes)
        autocommit = session_params.get("AUTOCOMMIT", True)
        if isinstance(autocommit, str):
            autocommit = autocommit.lower() == "true"

        owned_fs: FakeSnow | None = None
        if db_path := session_params.get("FAKESNOW_DB_PATH"):
            if db_path == ":isolated:":
                fs = FakeSnow()
                owned_fs = fs
            else:
                fs = self._db_path_instance(db_path)
            self._buckets[fs.storage.bucket_id] = fs.storage
        else:
            fs = self.shared_fs

        token = secrets.token_urlsafe(32)
        conn = fs.connect(database, schema, nop_regexes=nop_regexes, autocommit=autocommit)
        logger.info(f"Session login database={conn.database!r} schema={conn.schema!r} {nop_regexes=}")
        self._session_counter += 1
        self.sessions[token] = ServerSession(
            conn=conn,
            storage=fs.storage,
            json_results=_use_json_results(body_json["data"], session_params),
            owned_fs=owned_fs,
        )
        return JSONResponse(
            {
                "data": {
                    "token": token,
                    # connector 5.x refuses a login response without a master token
                    "masterToken": token,
                    "validityInSeconds": 3600,
                    "masterValidityInSeconds": 14400,
                    "sessionId": self._session_counter,
                    # clients serve this as the jdbc database product version, and some refuse to run
                    # against a version they consider too old
                    "serverVersion": SERVER_VERSION,
                    "parameters": [
                        {"name": "AUTOCOMMIT", "value": autocommit},
                        {"name": "CLIENT_SESSION_KEEP_ALIVE_HEARTBEAT_FREQUENCY", "value": 3600},
                        # clients read this to decide whether to bind an array inline or stage it
                        # first. 0 keeps them inline, ie: no PUT, which we don't support well yet.
                        {"name": "CLIENT_STAGE_ARRAY_BINDING_THRESHOLD", "value": 0},
                    ],
                    "sessionInfo": {
                        "databaseName": conn.database,
                        "schemaName": conn.schema,
                    },
                },
                "success": True,
            }
        )

    async def query_request(self, request: Request) -> JSONResponse:
        try:
            sess = self._to_session(_to_token(request))
            async with sess.query_lock:
                return await self._query_request(request, sess)
        except ServerError as e:
            return e.response()

    async def _query_request(self, request: Request, sess: ServerSession) -> JSONResponse:
        conn = sess.conn
        body_json = await _read_json_body(request)
        sql_text = body_json["sqlText"]

        params: Any = None
        batch: list[tuple[Any, ...]] | None = None

        if bindings := body_json.get("bindings"):
            if not all(k.isdigit() for k in bindings):
                params = {name: from_binding(b) for name, b in bindings.items()}
            elif any(isinstance(b["value"], list) for b in bindings.values()):
                columns = [
                    [from_binding({**b, "value": v}) for v in b["value"]]
                    for b in (bindings[str(pos)] for pos in range(1, len(bindings) + 1))
                ]
                batch = list(zip(*columns, strict=True))
            else:
                params = tuple(from_binding(bindings[str(pos)]) for pos in range(1, len(bindings) + 1))
            logger.debug(f"Bindings: {batch if batch is not None else params}")

        try:
            expr = parse_one(sql_text)
            stmt_type = statement_type_of(expr)
            cur = conn.cursor()

            if (
                body_json.get("describeOnly")
                and (described := await run_in_threadpool(cur._describe_only, sql_text)) is not None  # noqa: SLF001
            ):
                return self._describe_only_response(sess, cur, described, expr, stmt_type)

            if batch is None:
                await run_in_threadpool(cur.execute, sql_text, binding_params=params, server=True)
            else:
                await run_in_threadpool(cur.executemany, sql_text, batch, server=True)

            transformed = cur._last_transformed  # noqa: SLF001
            assert transformed
            if put_stage_data := transformed.args.get("put_stage_data"):
                return self._upload_response(request, sess.storage, put_stage_data)

            sfqid = cur.sfqid
            assert sfqid
            cached = conn.results_cache[sfqid]
            return self._query_result_response(sess, cached)

        except snowflake.connector.errors.DatabaseError as e:
            logger.info(f"{sql_text=} {type(e).__name__} {e}")
            code = f"{e.errno:06d}"
            return JSONResponse(
                {
                    "data": {
                        "errorCode": code,
                        "sqlState": e.sqlstate,
                    },
                    "code": code,
                    "message": e.raw_msg,
                    "success": False,
                }
            )
        except Exception as e:
            msg = f"{sql_text=} {params=} Unhandled exception"
            logger.error(msg, exc_info=e)
            raise ServerError(status_code=500, code="261000", message=msg) from None

    @staticmethod
    def _query_result_response(sess: ServerSession, cached: QueryResult) -> JSONResponse:
        arrow_table = cached.table
        rowtype = columns_to_connector_rowtype(cached.columns)
        if cached.is_batch and arrow_table and cached.statement_type.is_dml:
            result: dict[str, Any] = {"queryResultFormat": "json", "rowset": [[str(cached.rowcount)]]}
        elif sess.json_results or cached.statement_type.is_dml:
            result = {
                "queryResultFormat": "json",
                "rowset": to_json_rows(arrow_table, cached.columns, bool_as_int=True),
            }
        elif arrow_table:
            batch_bytes = to_arrow_ipc(to_sf_arrow(arrow_table, cached.columns))
            result = {"queryResultFormat": "arrow", "rowsetBase64": b64encode(batch_bytes).decode("utf-8")}
        else:
            result = {"queryResultFormat": "arrow", "rowsetBase64": ""}

        total = 1 if cached.is_batch else arrow_table.num_rows
        return JSONResponse(
            {
                "data": {
                    "parameters": [
                        {"name": "TIMEZONE", "value": "Etc/UTC"},
                        {"name": "BINARY_OUTPUT_FORMAT", "value": "HEX"},
                        {"name": "DATE_OUTPUT_FORMAT", "value": "YYYY-MM-DD"},
                        {"name": "TIME_OUTPUT_FORMAT", "value": "HH24:MI:SS"},
                        {"name": "TIMESTAMP_OUTPUT_FORMAT", "value": "YYYY-MM-DD HH24:MI:SS.FF3 TZHTZM"},
                        {"name": "TIMESTAMP_NTZ_OUTPUT_FORMAT", "value": "YYYY-MM-DD HH24:MI:SS.FF3"},
                    ],
                    "rowtype": rowtype,
                    "total": total,
                    # results are never chunked, so every row is returned inline. The Node.js connector
                    # waits forever for rows when this is missing.
                    "returned": total,
                    "queryId": cached.sfqid,
                    "statementTypeId": int(cached.statement_type),
                    "finalDatabaseName": sess.conn.database,
                    "finalSchemaName": sess.conn.schema,
                    **result,
                },
                "success": True,
            }
        )

    def query_result(self, request: Request) -> JSONResponse:
        try:
            sess = self._to_session(_to_token(request))
            sfqid = request.path_params["sfqid"]
            cached = sess.conn.results_cache.get(sfqid)
            if cached is None or (cached.transformed is not None and cached.transformed.args.get("put_stage_data")):
                raise ServerError(status_code=404, code="000709", message=f"Statement {sfqid} not found")
            return self._query_result_response(sess, cached)
        except ServerError as e:
            return e.response()

    @staticmethod
    def _upload_response(request: Request, storage: StageStorage, put: stage.PutStage) -> JSONResponse:
        """Send uploads over HTTP, even if the client and server don't share a filesystem."""
        client, _, version = request.headers.get("User-Agent", "").partition("/")
        major = version.partition(".")[0]
        if client == "Go" and glob.has_magic(put["source"]):
            raise snowflake.connector.errors.ProgrammingError(
                msg="Go wildcard PUT is not supported over HTTP; upload files using paths without *, ? or [.",
                errno=1003,
                sqlstate="0A000",
            )
        if client == "PythonConnector" and major.isdecimal() and int(major) >= 5:
            directory = storage.rel_path(put["directory"])
            stage_info = {
                "locationType": "GCS",
                "location": f"fs_bucket/{storage.bucket_id}/{directory}/",
                "region": "us-east1",
                "endPoint": str(request.base_url).rstrip("/"),
                "creds": {"GCS_ACCESS_TOKEN": "fakesnow"},
            }
        else:
            filename = os.path.basename(put["source"])
            target = os.path.join(put["directory"], filename)
            path = quote(storage.rel_path(target))
            signed_headers = quote("host;x-goog-if-generation-match;x-goog-meta-sfc-digest")
            presigned_url = (
                f"{request.base_url}fs_bucket/{storage.bucket_id}/{path}?X-Goog-SignedHeaders={signed_headers}"
            )
            stage_info = {
                "locationType": "GCS",
                "location": f"{put['stage_name']}/",
                "region": "us-east1",
                "endPoint": None,
                "creds": {},
                "presignedUrl": presigned_url,
            }
        return JSONResponse(
            {
                "data": {
                    "stageInfo": stage_info,
                    "src_locations": [put["source"]],
                    "parallel": 4,
                    "autoCompress": put["auto_compress"],
                    "sourceCompression": "auto_detect",
                    "overwrite": False,
                    "command": "UPLOAD",
                },
                "success": True,
            }
        )

    async def bucket_upload(self, request: Request) -> Response:
        """Store or check an internal-stage file in the session's stage bucket."""
        bucket_id, _, rel_path = request.path_params["path"].partition("/")
        if not (storage := self._buckets.get(bucket_id)):
            return Response(status_code=400)

        if request.method == "HEAD":
            exists = await run_in_threadpool(storage.exists, rel_path)
            if exists is None:
                return Response(status_code=400)
            return Response(status_code=200 if exists else 404)

        body = await request.body()
        overwrite = request.headers.get("x-goog-if-generation-match") != "0"
        try:
            target = await run_in_threadpool(storage.put_bytes, rel_path, body, overwrite=overwrite)
        except FileExistsError:
            return Response(status_code=412)
        if target is None:
            return Response(status_code=400)
        logger.info(f"Uploaded {len(body)} bytes to {target}")
        return Response()

    @staticmethod
    def _describe_only_response(
        sess: ServerSession,
        cur: FakeSnowflakeCursor,
        columns: tuple[Column, ...],
        expr: Expr,
        stmt_type: StatementType,
    ) -> JSONResponse:
        result = (
            {"queryResultFormat": "arrow", "rowsetBase64": ""}
            if stmt_type == StatementType.SELECT and not sess.json_results
            else {"queryResultFormat": "json", "rowset": []}
        )
        return JSONResponse(
            {
                "data": {
                    "rowtype": columns_to_connector_rowtype(columns),
                    "total": 0,
                    "returned": 0,
                    "queryId": cur.sfqid,
                    "statementTypeId": int(stmt_type),
                    "numberOfBinds": len(list(expr.find_all(exp.Placeholder))),
                    "arrayBindSupported": stmt_type == StatementType.INSERT,
                    "finalDatabaseName": sess.conn.database,
                    "finalSchemaName": sess.conn.schema,
                    **result,
                },
                "success": True,
            }
        )

    async def session(self, request: Request) -> JSONResponse:
        try:
            token = _to_token(request)
            sess = self._to_session(token)

            if bool(request.query_params.get("delete")):
                del self.sessions[token]
                sess.conn.close()
                if sess.owned_fs is not None:
                    self._buckets.pop(sess.owned_fs.storage.bucket_id, None)
                    sess.owned_fs.close()

            return JSONResponse({"data": None, "code": None, "message": None, "success": True})
        except ServerError as e:
            return e.response()

    def monitoring_query(self, request: Request) -> JSONResponse:
        try:
            sess = self._to_session(_to_token(request))
        except ServerError as e:
            return e.response()

        sfqid = request.path_params["sfqid"]
        if sfqid not in sess.conn.results_cache:
            return JSONResponse({"data": {"queries": []}, "success": True})

        return JSONResponse({"data": {"queries": [{"status": "SUCCESS"}]}, "success": True})
