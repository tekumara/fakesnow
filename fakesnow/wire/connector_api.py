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
import uuid
from base64 import b64encode
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

import snowflake.connector.errors
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from fakesnow import users
from fakesnow.engine import FakeSnow, Session
from fakesnow.storage import StageStorage
from fakesnow.types import SERVER_VERSION, DescribeResult, QueryResult, StatementType, UploadSpec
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


_DEFAULT_QUERY_PARAMETERS: dict[str, str] = {
    "TIMEZONE": "Etc/UTC",
    "BINARY_OUTPUT_FORMAT": "HEX",
    "DATE_OUTPUT_FORMAT": "YYYY-MM-DD",
    "TIME_OUTPUT_FORMAT": "HH24:MI:SS",
    "TIMESTAMP_OUTPUT_FORMAT": "YYYY-MM-DD HH24:MI:SS.FF3 TZHTZM",
    "TIMESTAMP_NTZ_OUTPUT_FORMAT": "YYYY-MM-DD HH24:MI:SS.FF3",
    "TIMESTAMP_TZ_OUTPUT_FORMAT": "",
    "TIMESTAMP_LTZ_OUTPUT_FORMAT": "",
}


def _parse_bool(value: object) -> bool:
    if value is None:
        return True
    return value.lower() == "true" if isinstance(value, str) else bool(value)


@dataclass
class ServerSession:
    session: Session
    storage: StageStorage
    # JDBC can request upload URLs concurrently on one connection. DuckDB cannot
    # execute multiple statements concurrently on that connection.
    query_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    json_results: bool = True
    owned_fs: FakeSnow | None = None
    parameters: dict[str, Any] = field(default_factory=lambda: dict(_DEFAULT_QUERY_PARAMETERS))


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
            sess.session.close()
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
        autocommit = _parse_bool(session_params.get("AUTOCOMMIT"))
        query_parameters: dict[str, Any] = {
            name: session_params.get(name, default) for name, default in _DEFAULT_QUERY_PARAMETERS.items()
        }
        if body_json["data"].get("CLIENT_APP_ID") == "JDBC":
            query_parameters["JDBC_TREAT_DECIMAL_AS_INT"] = _parse_bool(session_params.get("JDBC_TREAT_DECIMAL_AS_INT"))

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

        if (body_json["data"].get("AUTHENTICATOR") or "").upper() == "SNOWFLAKE_JWT" and (
            error := await run_in_threadpool(_verify_key_pair, fs, body_json["data"].get("TOKEN") or "")
        ):
            if owned_fs is not None:
                self._buckets.pop(owned_fs.storage.bucket_id, None)
                owned_fs.close()
            return error

        token = secrets.token_urlsafe(32)
        try:
            eng_session = fs.open_session(database, schema, nop_regexes=nop_regexes, autocommit=autocommit)
        except Exception:
            if owned_fs is not None:
                self._buckets.pop(owned_fs.storage.bucket_id, None)
                owned_fs.close()
            raise
        logger.info(f"Session login database={eng_session.database!r} schema={eng_session.schema!r} {nop_regexes=}")
        self._session_counter += 1
        self.sessions[token] = ServerSession(
            session=eng_session,
            storage=fs.storage,
            json_results=_use_json_results(body_json["data"], session_params),
            owned_fs=owned_fs,
            parameters=query_parameters,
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
                        *({"name": name, "value": value} for name, value in query_parameters.items()),
                    ],
                    "sessionInfo": {
                        "databaseName": eng_session.database,
                        "schemaName": eng_session.schema,
                    },
                },
                "success": True,
            }
        )

    async def query_request(self, request: Request) -> JSONResponse:
        sess = self._to_session(_to_token(request))
        async with sess.query_lock:
            eng_session = sess.session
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
                if body_json.get("describeOnly"):
                    described = await run_in_threadpool(eng_session.describe, sql_text)
                    if described.columns is not None:
                        return self._describe_only_response(sess, described)

                if batch is None:
                    outcome = await run_in_threadpool(eng_session.execute, sql_text, params)
                    if isinstance(outcome, UploadSpec):
                        return self._upload_response(request, sess.storage, outcome)
                    return self._query_result_response(sess, outcome)

                batch_result, _ = await run_in_threadpool(
                    eng_session.execute_batch, sql_text, batch, aggregate_all_dml=True
                )
                if isinstance(batch_result, UploadSpec):
                    return self._upload_response(request, sess.storage, batch_result)
                if batch_result is None:
                    batch_result = QueryResult.from_rows((), (), statement_type=StatementType.UNKNOWN, rowcount=0)
                return self._query_result_response(sess, batch_result)

            except snowflake.connector.errors.DatabaseError as e:
                logger.info(f"{sql_text=} {type(e).__name__} {e}")
                code = f"{e.errno or 0:06d}"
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
                    "parameters": [{"name": name, "value": value} for name, value in sess.parameters.items()],
                    "rowtype": rowtype,
                    "total": total,
                    # results are never chunked, so every row is returned inline. The Node.js connector
                    # waits forever for rows when this is missing.
                    "returned": total,
                    "queryId": cached.sfqid,
                    "statementTypeId": int(cached.statement_type),
                    "finalDatabaseName": sess.session.database,
                    "finalSchemaName": sess.session.schema,
                    **result,
                },
                "success": True,
            }
        )

    def query_result(self, request: Request) -> JSONResponse:
        sess = self._to_session(_to_token(request))
        sfqid = request.path_params["sfqid"]
        cached = sess.session.get_result(sfqid)
        if cached is None or cached.is_put:
            raise ServerError(status_code=404, code="000709", message=f"Statement {sfqid} not found")
        return self._query_result_response(sess, cached)

    @staticmethod
    def _upload_response(request: Request, storage: StageStorage, spec: UploadSpec) -> JSONResponse:
        """Send uploads over HTTP, even if the client and server don't share a filesystem."""
        client, _, version = request.headers.get("User-Agent", "").partition("/")
        major = version.partition(".")[0]
        if client == "Go" and glob.has_magic(spec.source):
            raise snowflake.connector.errors.ProgrammingError(
                msg="Go wildcard PUT is not supported over HTTP; upload files using paths without *, ? or [.",
                errno=1003,
                sqlstate="0A000",
            )
        if client == "PythonConnector" and major.isdecimal() and int(major) >= 5:
            directory = storage.rel_path(spec.directory)
            stage_info = {
                "locationType": "GCS",
                "location": f"fs_bucket/{storage.bucket_id}/{directory}/",
                "region": "us-east1",
                "endPoint": str(request.base_url).rstrip("/"),
                "creds": {"GCS_ACCESS_TOKEN": "fakesnow"},
            }
        else:
            filename = os.path.basename(spec.source)
            target = os.path.join(spec.directory, filename)
            path = quote(storage.rel_path(target))
            signed_headers = quote("host;x-goog-if-generation-match;x-goog-meta-sfc-digest")
            presigned_url = (
                f"{request.base_url}fs_bucket/{storage.bucket_id}/{path}?X-Goog-SignedHeaders={signed_headers}"
            )
            stage_info = {
                "locationType": "GCS",
                "location": f"{spec.stage_name}/",
                "region": "us-east1",
                "endPoint": None,
                "creds": {},
                "presignedUrl": presigned_url,
            }
        return JSONResponse(
            {
                "data": {
                    "stageInfo": stage_info,
                    "src_locations": [spec.source],
                    "parallel": 4,
                    "autoCompress": spec.auto_compress,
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
    def _describe_only_response(sess: ServerSession, described: DescribeResult) -> JSONResponse:
        assert described.columns is not None
        result = (
            {"queryResultFormat": "arrow", "rowsetBase64": ""}
            if described.statement_type == StatementType.SELECT and not sess.json_results
            else {"queryResultFormat": "json", "rowset": []}
        )
        return JSONResponse(
            {
                "data": {
                    "rowtype": columns_to_connector_rowtype(described.columns),
                    "total": 0,
                    "returned": 0,
                    "queryId": described.sfqid,
                    "statementTypeId": int(described.statement_type),
                    "numberOfBinds": described.num_binds,
                    "arrayBindSupported": described.array_bind_supported,
                    "finalDatabaseName": sess.session.database,
                    "finalSchemaName": sess.session.schema,
                    **result,
                },
                "success": True,
            }
        )

    async def session(self, request: Request) -> JSONResponse:
        token = _to_token(request)
        sess = self._to_session(token)

        if bool(request.query_params.get("delete")):
            del self.sessions[token]
            async with sess.query_lock:
                sess.session.close()
                if sess.owned_fs is not None:
                    self._buckets.pop(sess.owned_fs.storage.bucket_id, None)
                    sess.owned_fs.close()

        return JSONResponse({"data": None, "code": None, "message": None, "success": True})

    def monitoring_query(self, request: Request) -> JSONResponse:
        sess = self._to_session(_to_token(request))
        sfqid = request.path_params["sfqid"]
        if sess.session.get_result(sfqid) is None:
            return JSONResponse({"data": {"queries": []}, "success": True})

        return JSONResponse({"data": {"queries": [{"status": "SUCCESS"}]}, "success": True})


def _verify_key_pair(fs: FakeSnow, token: str) -> JSONResponse | None:
    """Check a key-pair login JWT, returning snowflake's login failure response if it is rejected.

    Snowflake tells the client no more than that the token is invalid, and records the specific
    reason for SYSTEM$GET_LOGIN_FAILURE_DETAILS, so log the reason here instead.
    """
    try:
        login_name = users.verify_login_token(fs.duck_conn, token)
    except users.JwtError as e:
        failure_id = str(uuid.uuid4())
        logger.info(f"Key-pair login rejected {failure_id}: {e.errno} {e.name}")
        return JSONResponse(
            {
                "data": {"nextAction": "RETRY_LOGIN", "authnMethod": "KEY_PAIR"},
                "code": str(users.JWT_TOKEN_INVALID),
                "message": f"JWT token is invalid. [{failure_id}]",
                "success": False,
                "headers": None,
            }
        )

    logger.info(f"Key-pair login {login_name!r}")
    return None
