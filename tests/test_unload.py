from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from typing import TYPE_CHECKING, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import snowflake.connector
from snowflake.connector.errors import ProgrammingError

from fakesnow.dbapi import FakeSnowflakeConnection

if TYPE_CHECKING:
    from snowflake.connector import SnowflakeConnection
    from snowflake.connector.cursor import DictCursor, SnowflakeCursor


PARQUET = "FILE_FORMAT = (TYPE = PARQUET)"


@pytest.fixture
def stage(cur: SnowflakeCursor) -> None:
    cur.execute("CREATE STAGE stg")


@pytest.fixture
def storage_root(conn: SnowflakeConnection) -> Path:
    return Path(cast(FakeSnowflakeConnection, conn).session.storage.root)


@pytest.fixture
def stage_dir(stage: None, storage_root: Path) -> Path:
    return storage_root / "DB1" / "SCHEMA1" / "STG"


def test_unload_table_round_trip(dcur: DictCursor, stage: None) -> None:
    dcur.execute("CREATE TABLE source_data AS SELECT 1 AS id, 'one' AS message")
    dcur.execute(f"COPY INTO @stg FROM source_data {PARQUET} HEADER = TRUE")
    stats = dcur.fetchall()
    assert len(stats) == 1
    assert stats[0]["rows_unloaded"] == 1
    assert stats[0]["input_bytes"] == stats[0]["output_bytes"] > 0
    dcur.execute("CREATE TABLE loaded (id INT, message VARCHAR)")
    dcur.execute(f"COPY INTO loaded FROM @stg {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    dcur.execute("SELECT * FROM loaded")
    assert dcur.fetchall() == [{"ID": 1, "MESSAGE": "one"}]


@pytest.mark.parametrize(
    ("path", "options", "expected"),
    [
        ("", "", "data_0_0_0.snappy.parquet"),
        ("/nested/", "", "nested/data_0_0_0.snappy.parquet"),
        ("/nested/data_", "", "nested/data_0_0_0.snappy.parquet"),
        ("/nested/name", "SINGLE = TRUE", "nested/name"),
        ("", "SINGLE = TRUE", "data"),
    ],
)
def test_unload_filename(cur: SnowflakeCursor, stage: None, path: str, options: str, expected: str) -> None:
    cur.execute(f"COPY INTO @db1.schema1.stg{path} FROM (SELECT 1) {PARQUET} {options}")
    cur.execute("LIST @stg")
    assert [row[0] for row in cur.fetchall()] == [f"stg/{expected}"]


def test_unload_named_format(cur: SnowflakeCursor, stage_dir: Path) -> None:
    cur.execute("CREATE FILE FORMAT fmt TYPE = PARQUET COMPRESSION = NONE")
    cur.execute("COPY INTO @stg FROM (SELECT 1) FILE_FORMAT = (FORMAT_NAME = 'DB1.SCHEMA1.FMT')")
    metadata = pq.read_metadata(stage_dir / "data_0_0_0.parquet")
    assert metadata.row_group(0).column(0).compression == "UNCOMPRESSED"


@pytest.mark.parametrize("name", ['"lowercase"', '"a b[1]"'])
def test_unload_quoted_stage(cur: SnowflakeCursor, name: str) -> None:
    cur.execute(f"CREATE STAGE {name}")
    location = f"""'@{name}/a''b [1].parquet'"""
    cur.execute(f"COPY INTO {location} FROM (SELECT 1) {PARQUET} SINGLE = TRUE")
    cur.execute(f"""LIST '@{name}'""")
    assert [row[0].split("/", 1)[1] for row in cur.fetchall()] == ["a'b [1].parquet"]


def test_unload_table_stage(cur: SnowflakeCursor) -> None:
    cur.execute("CREATE TEMP TABLE owner (n INT)")
    cur.execute(f"COPY INTO @%owner FROM (SELECT 42 AS n) {PARQUET} HEADER = TRUE")
    cur.execute(f"COPY INTO owner FROM @%owner {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    cur.execute("SELECT * FROM owner")
    assert cur.fetchall() == [(42,)]


def test_unload_query_uses_temp_table(cur: SnowflakeCursor, stage: None) -> None:
    cur.execute("CREATE TABLE source_data AS SELECT 0 AS id")
    cur.execute("CREATE TEMP TABLE source_data AS SELECT 42 AS id")
    cur.execute(f"COPY INTO @stg FROM (WITH x AS (SELECT * FROM source_data) SELECT * FROM x) {PARQUET} HEADER = TRUE")
    cur.execute("CREATE TABLE loaded (id INT)")
    cur.execute(f"COPY INTO loaded FROM @stg {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    cur.execute("SELECT * FROM loaded")
    assert cur.fetchall() == [(42,)]


def test_unload_duplicate_column_names_without_header(cur: SnowflakeCursor, stage_dir: Path) -> None:
    cur.execute(f"COPY INTO @stg FROM (SELECT 4 AS a, 5 AS a, 6 + 1) {PARQUET} SINGLE = TRUE")
    assert pq.read_table(stage_dir / "data").to_pylist() == [{"_COL_0": 4, "_COL_1": 5, "_COL_2": 7}]


@pytest.mark.parametrize("alias", ['"a"', '"A"'])
def test_unload_header_rejects_duplicate_column_names(cur: SnowflakeCursor, stage: None, alias: str) -> None:
    with pytest.raises(ProgrammingError, match="HEADER=TRUE and duplicate column names"):
        cur.execute(f'COPY INTO @stg FROM (SELECT 4 AS "a", 5 AS {alias}) {PARQUET} HEADER = TRUE')


def test_unload_seeded_random(cur: SnowflakeCursor, stage: None) -> None:
    for name in ("first", "second"):
        cur.execute(
            f"COPY INTO @stg/{name} FROM (SELECT RANDOM(42) AS n FROM (VALUES (1), (2), (3))) "
            f"{PARQUET} SINGLE = TRUE HEADER = TRUE"
        )
        cur.execute(f"CREATE TABLE {name} (n INT)")
        cur.execute(f"COPY INTO {name} FROM @stg/{name} {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    cur.execute("SELECT * FROM first EXCEPT ALL SELECT * FROM second")
    assert cur.fetchall() == []


def test_unload_issue_example(cur: SnowflakeCursor, stage: None) -> None:
    params = {"id": b"\x00\x01\xff", "value": "it's 50%"}
    cur.execute(f"COPY INTO @stg FROM (SELECT %(id)s AS ID, %(value)s AS VALUE) {PARQUET} HEADER = TRUE", params)
    cur.execute("CREATE TABLE loaded (id BINARY, value VARCHAR)")
    cur.execute(f"COPY INTO loaded FROM @stg {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    cur.execute("SELECT * FROM loaded")
    assert cur.fetchall() == [(params["id"], params["value"])]


def test_unload_qmark(_fakesnow: None) -> None:
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE STAGE stg")
        cur.execute("CREATE TABLE src AS SELECT 40 AS n")
        cur.execute(
            f"COPY INTO @stg FROM (WITH x AS (SELECT * FROM IDENTIFIER(?)) SELECT n + ? AS answer FROM x) "
            f"{PARQUET} HEADER = ?",
            ("src", 2, True),
        )
        cur.execute("CREATE TABLE loaded (answer INT)")
        cur.execute(f"COPY INTO loaded FROM @stg {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
        cur.execute("SELECT * FROM loaded")
        assert cur.fetchall() == [(42,)]


def test_unload_inside_transaction(cur: SnowflakeCursor, stage: None) -> None:
    cur.execute("CREATE TABLE source_data (id INT)")
    cur.execute("BEGIN")
    cur.execute("INSERT INTO source_data VALUES (4)")
    cur.execute(f"COPY INTO @stg FROM source_data {PARQUET} HEADER = TRUE")
    cur.execute("ROLLBACK")
    cur.execute(f"COPY INTO source_data FROM @stg {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    cur.execute("SELECT * FROM source_data")
    assert cur.fetchall() == [(4,)]


@pytest.mark.parametrize("database", [None, "db1"])
@pytest.mark.parametrize(
    ("destination", "source"), [("@stg", "(SELECT 1)"), ("@db1.schema1.stg", "(SELECT * FROM src)")]
)
def test_unload_requires_qualifiers(stage: None, database: str | None, destination: str, source: str) -> None:
    with (
        snowflake.connector.connect(database=database) as conn,
        conn.cursor() as cur,
        pytest.raises(ProgrammingError, match=r"Cannot perform COPY\. This session does not have a current") as error,
    ):
        cur.execute(f"COPY INTO {destination} FROM {source} {PARQUET}")
    assert error.value.errno == (90105 if database is None else 90106)


def test_unload_fully_qualified_without_current_database(cur: SnowflakeCursor, stage: None) -> None:
    cur.execute("CREATE TABLE src AS SELECT 1 AS id")
    with snowflake.connector.connect() as conn, conn.cursor() as no_database:
        no_database.execute(f"COPY INTO @db1.schema1.stg FROM db1.schema1.src {PARQUET}")
        row = no_database.fetchone()
        assert row and row[0] == 1


@pytest.mark.parametrize("path", ["../escape", "nested/../escape", ".", "nested/./out", "/absolute"])
def test_unload_invalid_path(cur: SnowflakeCursor, stage: None, path: str) -> None:
    with pytest.raises(ProgrammingError, match="Invalid unload destination"):
        cur.execute(f"COPY INTO '@stg/{path}' FROM (SELECT 1) {PARQUET}")


def test_unload_concurrent_no_overwrite(cur: SnowflakeCursor, stage: None) -> None:
    start = Barrier(2, timeout=10)

    def unload_value(value: int) -> int | ProgrammingError:
        with snowflake.connector.connect(database="db1", schema="schema1") as conn, conn.cursor() as session:
            start.wait()
            try:
                session.execute(f"COPY INTO @stg FROM (SELECT {value} AS n) {PARQUET} HEADER = TRUE OVERWRITE = FALSE")
            except ProgrammingError as error:
                return error
        return value

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(unload_value, (1, 2)))

    winners = [result for result in results if isinstance(result, int)]
    errors = [result for result in results if isinstance(result, ProgrammingError)]
    assert len(winners) == len(errors) == 1, results
    assert "Files already existing at the unload destination" in str(errors[0])
    cur.execute("CREATE TABLE loaded (n INT)")
    cur.execute(f"COPY INTO loaded FROM @stg {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    cur.execute("SELECT * FROM loaded")
    assert cur.fetchall() == [(winners[0],)]


def test_unload_no_overwrite_preserves_put_file(cur: SnowflakeCursor, stage: None, tmp_path: Path) -> None:
    source = tmp_path / "data"
    source.write_text("7\n")
    cur.execute(f"PUT 'file://{source}' @stg AUTO_COMPRESS = FALSE")
    with pytest.raises(ProgrammingError, match="Files already existing at the unload destination"):
        cur.execute(f"COPY INTO @stg FROM (SELECT 1) {PARQUET} SINGLE = TRUE OVERWRITE = FALSE")
    cur.execute("CREATE TABLE loaded (n INT)")
    cur.execute("COPY INTO loaded FROM @stg FILE_FORMAT = (TYPE = CSV)")
    cur.execute("SELECT * FROM loaded")
    assert cur.fetchall() == [(7,)]


def test_unload_overwrite(cur: SnowflakeCursor, stage: None) -> None:
    for value in (1, 2):
        cur.execute(f"COPY INTO @stg FROM (SELECT {value} AS n) {PARQUET} HEADER = TRUE OVERWRITE = TRUE")
    cur.execute("CREATE TABLE loaded (n INT)")
    cur.execute(f"COPY INTO loaded FROM @stg {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    cur.execute("SELECT * FROM loaded")
    assert cur.fetchall() == [(2,)]


def test_unload_failed_query_preserves_file_and_cleans_up(
    cur: SnowflakeCursor, stage: None, storage_root: Path
) -> None:
    cur.execute(f"COPY INTO @stg FROM (SELECT 7 AS n) {PARQUET} HEADER = TRUE")
    cur.execute("CREATE TABLE src AS SELECT '1' AS n UNION ALL SELECT 'not an int'")
    root_entries = set(storage_root.iterdir())
    with pytest.raises(ProgrammingError, match="not an int"):
        cur.execute(f"COPY INTO @stg FROM (SELECT n::INT FROM src) {PARQUET} HEADER = TRUE OVERWRITE = TRUE")
    assert set(storage_root.iterdir()) == root_entries
    cur.execute("CREATE TABLE loaded (n INT)")
    cur.execute(f"COPY INTO loaded FROM @stg {PARQUET} MATCH_BY_COLUMN_NAME = CASE_SENSITIVE")
    cur.execute("SELECT * FROM loaded")
    assert cur.fetchall() == [(7,)]


@pytest.mark.parametrize("overwrite", [False, True])
def test_unload_existing_directory(cur: SnowflakeCursor, stage: None, overwrite: bool) -> None:
    cur.execute(f"COPY INTO @stg/folder/data FROM (SELECT 1) {PARQUET} SINGLE = TRUE")
    with pytest.raises(ProgrammingError, match=r"(?i)Cannot unload.*directory"):
        cur.execute(f"COPY INTO @stg/folder FROM (SELECT 2) {PARQUET} SINGLE = TRUE OVERWRITE = {overwrite}")
    cur.execute("LIST @stg")
    assert [row[0] for row in cur.fetchall()] == ["stg/folder/data"]


def test_unload_prefix_is_file(cur: SnowflakeCursor, stage: None) -> None:
    cur.execute(f"COPY INTO @stg/prefix FROM (SELECT 1) {PARQUET} SINGLE = TRUE")
    with pytest.raises(ProgrammingError, match="Cannot unload"):
        cur.execute(f"COPY INTO @stg/prefix/nested FROM (SELECT 2) {PARQUET}")
    cur.execute("LIST @stg")
    assert [row[0] for row in cur.fetchall()] == ["stg/prefix"]


def test_unload_empty_result(cur: SnowflakeCursor, stage: None) -> None:
    cur.execute(f"COPY INTO @stg FROM (SELECT 1 WHERE FALSE) {PARQUET}")
    assert cur.fetchall() == [(0, 0, 0)]
    cur.execute("LIST @stg")
    assert cur.fetchall() == []


@pytest.mark.parametrize("timestamp_type", ["TIMESTAMP_TZ", "TIMESTAMP_LTZ"])
def test_unload_rejects_zoned_timestamp(cur: SnowflakeCursor, stage: None, timestamp_type: str) -> None:
    with pytest.raises(ProgrammingError, match=timestamp_type):
        cur.execute(f"COPY INTO @stg FROM (SELECT NULL::{timestamp_type}) {PARQUET}")


def test_unload_nested_values_as_json_strings(cur: SnowflakeCursor, stage_dir: Path) -> None:
    cur.execute(
        f"""COPY INTO @stg FROM (
            SELECT PARSE_JSON('{{"k": 42}}'), OBJECT_KEYS(PARSE_JSON('{{"a": 1}}'))
        ) {PARQUET} SINGLE = TRUE"""
    )
    result = pq.read_table(stage_dir / "data")
    assert result.schema.types == [pa.string(), pa.string()]
    assert [json.loads(column[0].as_py()) for column in result.columns] == [{"k": 42}, ["a"]]


def test_unload_wide_integers_as_decimal(cur: SnowflakeCursor, stage_dir: Path) -> None:
    cur.execute(
        f"COPY INTO @stg FROM (SELECT SUM(n) FROM (VALUES (99999999999999999999)) AS v(n)) {PARQUET} SINGLE = TRUE"
    )
    result = pq.read_table(stage_dir / "data")
    assert result.schema.types == [pa.decimal128(38, 0)]
    assert result.to_pylist() == [{"_COL_0": Decimal(99999999999999999999)}]


@pytest.mark.parametrize(
    ("options", "unsupported"),
    [
        ("", "CSV"),
        ("FILE_FORMAT = (TYPE = JSON)", "JSON"),
        ("FILE_FORMAT = (TYPE = PARQUET COMPRESSION = GZIP)", "COMPRESSION=GZIP"),
        ("FILE_FORMAT = (TYPE = PARQUET USE_LOGICAL_TYPE = TRUE)", "USE_LOGICAL_TYPE"),
        (f"{PARQUET} MAX_FILE_SIZE = 10000", "MAX_FILE_SIZE"),
        (f"PARTITION BY 1 {PARQUET}", "PARTITION BY"),
        (f"CREDENTIALS = (AWS_KEY_ID = 'test') {PARQUET}", "CREDENTIALS"),
        (f"STORAGE_INTEGRATION = integration {PARQUET}", "STORAGE_INTEGRATION"),
        (f"ENCRYPTION = (TYPE = 'NONE') {PARQUET}", "ENCRYPTION"),
    ],
)
def test_unload_unsupported_option(cur: SnowflakeCursor, stage: None, options: str, unsupported: str) -> None:
    with pytest.raises(ProgrammingError, match=rf"{unsupported}.*not implemented") as error:
        cur.execute(f"COPY INTO @stg FROM (SELECT 1) {options}")
    assert isinstance(error.value.__cause__, NotImplementedError)


def test_unload_duplicate_option(cur: SnowflakeCursor, stage: None) -> None:
    with pytest.raises(ProgrammingError, match="Duplicate COPY INTO option: HEADER"):
        cur.execute(f"COPY INTO @stg FROM (SELECT 1) {PARQUET} HEADER = TRUE HEADER = FALSE")


def test_unload_rejects_result_scan(cur: SnowflakeCursor, stage: None) -> None:
    cur.execute("SELECT 42")
    with pytest.raises(ProgrammingError, match=r"RESULT_SCAN.*not implemented"):
        cur.execute(f"COPY INTO @stg FROM (SELECT * FROM TABLE(RESULT_SCAN('{cur.sfqid}'))) {PARQUET}")


@pytest.mark.parametrize("scheme", ["s3", "file", "gcs"])
def test_unload_rejects_url(cur: SnowflakeCursor, scheme: str) -> None:
    with pytest.raises(
        ProgrammingError, match=rf"COPY INTO location with URL scheme {scheme}.*not implemented"
    ) as error:
        cur.execute(f"COPY INTO '{scheme}://bucket/out' FROM (SELECT 1) {PARQUET}")
    assert isinstance(error.value.__cause__, NotImplementedError)


def test_unload_rejects_external_stage(cur: SnowflakeCursor) -> None:
    cur.execute("CREATE STAGE external_stg URL = 's3://bucket/out/'")
    with pytest.raises(ProgrammingError, match=r"COPY INTO an external stage.*not implemented") as error:
        cur.execute(f"COPY INTO @external_stg FROM (SELECT 1) {PARQUET}")
    assert isinstance(error.value.__cause__, NotImplementedError)
