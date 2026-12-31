# ruff: noqa: E501
from __future__ import annotations

import os
import re
import tempfile
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import snowflake.connector.cursor
import sqlglot
from dirty_equals import IsNow
from mypy_boto3_s3 import S3Client
from sqlglot import exp

import fakesnow
from fakesnow import backend
from fakesnow.copy_into import CopyParams, ReadCSV, _from_source, _params, _source_urls, _strip_json_extract
from fakesnow.params import ParamBinder
from fakesnow.storage import StageStorage
from tests.utils import dindent


class Case(NamedTuple):
    sql: str
    expected_inserts: list[str]
    data: str | bytes
    expected_rows_loaded: int
    expected_data: list[dict[str, int | None]]
    stage: str | None = None


cases = [
    pytest.param(
        Case(
            sql="""
            COPY INTO table1
            FROM 's3://{bucket}/'
            FILES=('foo.csv')
            FILE_FORMAT = (TYPE = 'CSV')
            """,
            expected_inserts=[
                "INSERT INTO TABLE1 SELECT * FROM READ_CSV('s3://{bucket}/foo.csv', header = FALSE, quote = '', nullstr = ['', '\\N'])"
            ],
            data="1,2\n3,4",
            expected_rows_loaded=2,
            expected_data=[{"A": 1, "B": 2}, {"A": 3, "B": 4}],
        ),
        id="csv",
    ),
    pytest.param(
        Case(
            sql="""
            COPY INTO schema1.table1 (b)
            FROM 's3://{bucket}/'
            STORAGE_INTEGRATION = some_name
            FILES=('foo.csv')
            FILE_FORMAT = (TYPE = 'CSV')
            """,
            expected_inserts=[
                "INSERT INTO SCHEMA1.TABLE1 (B) SELECT column0 FROM READ_CSV('s3://{bucket}/foo.csv', header = FALSE, quote = '', nullstr = ['', '\\N'])"
            ],
            data="1,2\n",
            expected_rows_loaded=1,
            expected_data=[{"A": None, "B": 1}],
        ),
        id="select column",
    ),
    pytest.param(
        Case(
            sql="""
            COPY INTO table1 (a, b)
            FROM 's3://{bucket}/'
            STORAGE_INTEGRATION = some_name
            FILES=('foo.csv')
            FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1)
            """,
            expected_inserts=[
                "INSERT INTO TABLE1 (A, B) SELECT column0, column1 FROM READ_CSV('s3://{bucket}/foo.csv', header = FALSE, skip = 1, quote = '', nullstr = ['', '\\N'])"
            ],
            data="a,b\n1,2\n",
            expected_rows_loaded=1,
            expected_data=[{"A": 1, "B": 2}],
        ),
        id="skip header",
    ),
    pytest.param(
        Case(
            sql="""
            COPY INTO table1
            FROM 's3://{bucket}/'
            FILES=('foo.csv')
            """,
            expected_inserts=[
                "INSERT INTO TABLE1 SELECT * FROM READ_CSV('s3://{bucket}/foo.csv', header = FALSE, quote = '', nullstr = ['', '\\N'])"
            ],
            data="1,2\n",
            expected_rows_loaded=1,
            expected_data=[{"A": 1, "B": 2}],
        ),
        id="no file format",  # will default to csv
    ),
    pytest.param(
        Case(
            sql="""
            COPY INTO table1 (a, b)
            FROM 's3://{bucket}/'
            STORAGE_INTEGRATION = some_name
            FILES=('foo.csv')
            FILE_FORMAT = (TYPE = 'CSV' FIELD_DELIMITER = '|')
            """,
            expected_inserts=[
                "INSERT INTO TABLE1 (A, B) SELECT column0, column1 FROM READ_CSV('s3://{bucket}/foo.csv', header = FALSE, quote = '', sep = '|', nullstr = ['', '\\N'])"
            ],
            data="1|2\n",
            expected_rows_loaded=1,
            expected_data=[{"A": 1, "B": 2}],
        ),
        id="pipe delimiter",
    ),
    pytest.param(
        Case(
            stage="create stage stage1 url='s3://{bucket}/'",
            sql="""
            COPY INTO table1
            FROM (SELECT $1:B::integer, $1:A::integer FROM @stage1)
            FILES=('foo.parquet')
            FILE_FORMAT = (TYPE = 'PARQUET')
            """,
            expected_inserts=[
                "INSERT INTO TABLE1 SELECT CAST(B AS DECIMAL(38, 0)), CAST(A AS DECIMAL(38, 0)) FROM READ_PARQUET('s3://{bucket}/foo.parquet')"
            ],
            data=pd.DataFrame({"A": [1, 2], "B": [11, 12]}).to_parquet(),
            expected_rows_loaded=2,
            # columns are swapped to test the order of the select
            expected_data=[{"A": 11, "B": 1}, {"A": 12, "B": 2}],
        ),
        id="parquet",
    ),
]


@pytest.mark.parametrize("case", cases)
@patch("fakesnow.copy_into.backend.log_sql", side_effect=backend.log_sql)
def test_copy(
    mock_log_sql: MagicMock, case: Case, dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client
) -> None:
    create_table(dcur)
    match = re.search(r"FILES=\('([^']+)'\)", case.sql)
    assert match
    key = match.group(1)
    bucket = upload_file(s3_client, case.data, key=key)
    if case.stage:
        dcur.execute(case.stage.format(bucket=bucket))
    dcur.execute(case.sql.format(bucket=bucket))

    assert captured_inserts(mock_log_sql) == [i.format(bucket=bucket) for i in case.expected_inserts]
    assert dcur.fetchall() == [
        {
            "file": f"s3://{bucket}/{key}",
            "status": "LOADED",
            "rows_parsed": case.expected_rows_loaded,
            "rows_loaded": case.expected_rows_loaded,
            "error_limit": 1,
            "errors_seen": 0,
            "first_error": None,
            "first_error_line": None,
            "first_error_character": None,
            "first_error_column_name": None,
        }
    ]
    assert dcur.description
    assert dcur.rowcount == 1, "rowcount should be length of results not number of rows loaded"
    dcur.execute("SELECT * FROM schema1.table1")
    assert dcur.fetchall() == case.expected_data


@pytest.mark.parametrize(("stage_path", "auto_compress"), [("", True), ("/dir#tag", True), ("/dir?tag", False)])
def test_copy_internal_stage_server(
    sdcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client, stage_path: str, auto_compress: bool
) -> None:
    """COPY with PURGE loads the rows and removes the source, including literal URL delimiters."""
    dcur = sdcur

    create_table(dcur)
    with tempfile.NamedTemporaryFile(mode="w+", suffix=".csv") as temp_file:
        data = "1,2\n"
        temp_file.write(data)
        temp_file.flush()
        temp_file_path = temp_file.name
        temp_file_basename = os.path.basename(temp_file_path)

        # Each parameter case starts with an empty internal stage.
        dcur.execute("CREATE OR REPLACE STAGE stage3")
        dcur.execute(f"PUT 'file://{temp_file_path}' @stage3{stage_path} AUTO_COMPRESS={str(auto_compress).upper()}")
        target_basename = f"{temp_file_basename}.gz" if auto_compress else temp_file_basename

        dcur.execute("LIST @stage3")
        results = dcur.fetchall()
        assert len(results) == 1

        sql = f"""
        COPY INTO table1
        FROM @stage3{stage_path}
        PURGE = TRUE
        """

        dcur.execute(sql)
        assert dcur.fetchall() == [
            {
                "file": f"stage3{stage_path}/{target_basename}",
                "status": "LOADED",
                "rows_parsed": 1,
                "rows_loaded": 1,
                "error_limit": 1,
                "errors_seen": 0,
                "first_error": None,
                "first_error_line": None,
                "first_error_character": None,
                "first_error_column_name": None,
            }
        ]

        # check that the file has been removed from the stage because PURGE was set to TRUE
        dcur.execute("LIST @stage3")
        results = dcur.fetchall()
        assert len(results) == 0

        dcur.execute("SELECT * FROM table1")
        assert dcur.fetchall() == [{"A": 1, "B": 2}]


def test_copy_uses_named_csv_field_delimiter(dcur: snowflake.connector.cursor.DictCursor) -> None:
    create_table(dcur)
    with tempfile.NamedTemporaryFile(mode="w+", suffix=".csv") as temp_file:
        temp_file.write("1|2\n3|4\n")
        temp_file.flush()

        dcur.execute("CREATE STAGE stage3")
        dcur.execute(f"PUT 'file://{temp_file.name}' @stage3")
        dcur.execute("CREATE FILE FORMAT my_csv_format TYPE='CSV' FIELD_DELIMITER='|'")
        dcur.execute("COPY INTO table1 FROM @stage3 FILE_FORMAT = (FORMAT_NAME = 'my_csv_format')")

        dcur.execute("SELECT * FROM table1")
        assert dcur.fetchall() == [{"A": 1, "B": 2}, {"A": 3, "B": 4}]


def test_copy_uses_named_csv_with_inline_override(dcur: snowflake.connector.cursor.DictCursor) -> None:
    # an option given inline alongside FORMAT_NAME overrides that option in the named format
    create_table(dcur)
    with tempfile.NamedTemporaryFile(mode="w+", suffix=".csv") as temp_file:
        temp_file.write("1;2\n3;4\n")
        temp_file.flush()

        dcur.execute("CREATE STAGE inline_override_stage")
        dcur.execute(f"PUT 'file://{temp_file.name}' @inline_override_stage")
        dcur.execute("CREATE FILE FORMAT my_pipe_format TYPE='CSV' FIELD_DELIMITER='|'")
        dcur.execute(
            "COPY INTO table1 FROM @inline_override_stage "
            "FILE_FORMAT = (FORMAT_NAME = 'my_pipe_format' FIELD_DELIMITER = ';')"
        )

        dcur.execute("SELECT * FROM table1")
        assert dcur.fetchall() == [{"A": 1, "B": 2}, {"A": 3, "B": 4}]


def test_copy_internal_stage_path(dcur: snowflake.connector.cursor.DictCursor) -> None:
    create_table(dcur)
    with tempfile.TemporaryDirectory() as tmp_dir:
        for name, data in (("first.csv", "1,2\n"), ("second.csv", "3,4\n")):
            with open(f"{tmp_dir}/{name}", "w") as f:
                f.write(data)

        dcur.execute("CREATE STAGE stage3")
        dcur.execute(f"PUT 'file://{tmp_dir}/first.csv' @stage3")
        dcur.execute(f"PUT 'file://{tmp_dir}/second.csv' @stage3")

        # a path suffix restricts the copy to the matching files within the stage
        dcur.execute("COPY INTO table1 FROM @stage3/second.csv.gz")
        results = dcur.fetchall()
        assert [r["file"] for r in results] == ["stage3/second.csv.gz"]

        dcur.execute("SELECT * FROM table1")
        assert dcur.fetchall() == [{"A": 3, "B": 4}]


@pytest.fixture
def directory_stage(dcur: snowflake.connector.cursor.DictCursor) -> None:
    create_table(dcur)
    dcur.execute("CREATE OR REPLACE STAGE recursive_prefix_stage")
    with tempfile.TemporaryDirectory() as tmp_dir:
        for name, stage_path, data in (
            ("incoming.csv", "", "1,2\n"),
            ("nested.csv", "/incoming/deeper", "3,4\n"),
            ("other.csv", "", "5,6\n"),
        ):
            path = f"{tmp_dir}/{name}"
            with open(path, "w") as f:
                f.write(data)
            dcur.execute(f"PUT 'file://{path}' @recursive_prefix_stage{stage_path} AUTO_COMPRESS=FALSE")


def test_copy_internal_stage_root_includes_nested_files(
    dcur: snowflake.connector.cursor.DictCursor, directory_stage: None
) -> None:
    dcur.execute("COPY INTO table1 FROM @recursive_prefix_stage")
    dcur.execute("SELECT * FROM table1 ORDER BY a")
    assert dcur.fetchall() == [{"A": 1, "B": 2}, {"A": 3, "B": 4}, {"A": 5, "B": 6}]


def test_copy_internal_stage_directory_is_a_prefix(
    dcur: snowflake.connector.cursor.DictCursor, directory_stage: None
) -> None:
    dcur.execute("COPY INTO table1 FROM @recursive_prefix_stage/incoming")
    dcur.execute("SELECT * FROM table1 ORDER BY a")
    assert dcur.fetchall() == [{"A": 1, "B": 2}, {"A": 3, "B": 4}]


def test_copy_internal_stage_missing_directory_prefix(dcur: snowflake.connector.cursor.DictCursor) -> None:
    create_table(dcur)
    dcur.execute("CREATE STAGE directory_prefix_stage")
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = f"{tmp_dir}/missing.csv"
        with open(path, "w") as f:
            f.write("1,2\n")
        dcur.execute(f"PUT 'file://{path}' @directory_prefix_stage AUTO_COMPRESS=FALSE")

        dcur.execute("COPY INTO table1 FROM @directory_prefix_stage/missing/")
        assert dcur.fetchall() == [{"status": "Copy executed with 0 files processed."}]

        dcur.execute("SELECT * FROM table1")
        assert dcur.fetchall() == []


def test_copy_internal_stage_path_is_literal(dcur: snowflake.connector.cursor.DictCursor) -> None:
    create_table(dcur)
    dcur.execute("CREATE STAGE literal_path_stage")
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = f"{tmp_dir}/data.csv"
        for folder, data in (("dirXtag", "1,2\n"), ("dir?tag", "3,4\n")):
            with open(path, "w") as f:
                f.write(data)
            dcur.execute(f"PUT 'file://{path}' @literal_path_stage/{folder} AUTO_COMPRESS=FALSE")

        dcur.execute("COPY INTO table1 FROM @literal_path_stage/dir?tag/data.csv")
        dcur.execute("SELECT * FROM table1 ORDER BY a")
        assert dcur.fetchall() == [{"A": 3, "B": 4}]


@pytest.mark.parametrize(
    ("stage_name", "create_source_sql", "target_table", "stage_path", "auto_compress", "expected_file"),
    [
        (
            "file_name_stage",
            "CREATE STAGE file_name_stage",
            "table1",
            "%incoming",
            True,
            "file_name_stage/%incoming/data.csv.gz",
        ),
        (
            "%file_name_table",
            "CREATE TABLE file_name_table (a INT, b INT)",
            "file_name_table",
            "%incoming",
            True,
            "%incoming/data.csv.gz",
        ),
        ("hash_stage", "CREATE STAGE hash_stage", "table1", "dir#tag", True, "hash_stage/dir#tag/data.csv.gz"),
        ("query_stage", "CREATE STAGE query_stage", "table1", "dir?tag", False, "query_stage/dir?tag/data.csv"),
    ],
)
def test_copy_internal_stage_subdirectory_file_name(
    dcur: snowflake.connector.cursor.DictCursor,
    stage_name: str,
    create_source_sql: str,
    target_table: str,
    stage_path: str,
    auto_compress: bool,
    expected_file: str,
) -> None:
    create_table(dcur)
    dcur.execute(create_source_sql)

    with tempfile.TemporaryDirectory() as tmp_dir:
        path = f"{tmp_dir}/data.csv"
        with open(path, "w") as f:
            f.write("1,2\n")

        dcur.execute(f"PUT 'file://{path}' @{stage_name}/{stage_path} AUTO_COMPRESS={str(auto_compress).upper()}")
        target_file = "data.csv.gz" if auto_compress else "data.csv"
        dcur.execute(f"COPY INTO {target_table} FROM @{stage_name}/{stage_path}/{target_file}")
        assert [r["file"] for r in dcur.fetchall()] == [expected_file]


def test_copy_internal_table_stage(dcur: snowflake.connector.cursor.DictCursor) -> None:
    """PUT and COPY compose through an implicit table stage, preserving filenames and rows."""
    create_table(dcur)
    with tempfile.NamedTemporaryFile(mode="w+", suffix=".csv") as temp_file:
        temp_file.write("1,2\n")
        temp_file.flush()
        temp_file_basename = os.path.basename(temp_file.name)

        # a table stage exists implicitly for every table
        dcur.execute(f"PUT 'file://{temp_file.name}' @db1.schema1.%table1")
        assert [r["target"] for r in dcur.fetchall()] == [f"{temp_file_basename}.gz"]

        dcur.execute("COPY INTO table1 FROM @db1.schema1.%table1")
        # unlike named stages, table stages do not prefix the returned file name
        assert [r["file"] for r in dcur.fetchall()] == [f"{temp_file_basename}.gz"]

        dcur.execute("SELECT * FROM table1")
        assert dcur.fetchall() == [{"A": 1, "B": 2}]


def test_copy_json_single_variant_column(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("CREATE TABLE json_table1 (record VARIANT)")
    with tempfile.NamedTemporaryFile(mode="w+", suffix=".json") as temp_file:
        temp_file.write('{"a": 1}\n{"a": 2}\n')
        temp_file.flush()

        dcur.execute("CREATE STAGE json_stage")
        dcur.execute(f"PUT 'file://{temp_file.name}' @json_stage")
        dcur.execute("COPY INTO json_table1 FROM @json_stage FILE_FORMAT = (TYPE = JSON)")

        dcur.execute("SELECT record FROM json_table1 ORDER BY record:a")
        # each newline delimited JSON object is loaded as a row
        assert dindent(dcur.fetchall()) == [{"RECORD": '{\n  "a": 1\n}'}, {"RECORD": '{\n  "a": 2\n}'}]


def test_put_table_stage_non_existent_table(dcur: snowflake.connector.cursor.DictCursor) -> None:
    with tempfile.NamedTemporaryFile(mode="w+", suffix=".csv") as temp_file:
        temp_file_path = temp_file.name

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            dcur.execute(f"PUT 'file://{temp_file_path}' @%foobar")

        assert (
            str(excinfo.value)
            == "002003 (02000): SQL compilation error:\nStage 'DB1.SCHEMA1.\"%FOOBAR\"' does not exist or not authorized."
        )


# Each case varies one dimension from the first, so a failure isolates which path lost the check.
@pytest.mark.parametrize(
    ("table_type", "copy_source"),
    [
        ("", "@%stage_owner/%incoming/data.csv.gz"),
        ("TEMP", "@%stage_owner/%incoming/data.csv.gz"),
        # The check precedes file listing, so a path matching no files is still rejected.
        ("", "@%stage_owner/missing/"),
        ("", "(SELECT 1, 2 FROM @%stage_owner/%incoming/data.csv.gz)"),
    ],
    ids=["permanent", "temporary", "no-files", "transformed"],
)
def test_copy_table_stage_rejects_other_table(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path, table_type: str, copy_source: str
) -> None:
    create_table(dcur)
    dcur.execute(f"CREATE {table_type} TABLE stage_owner (a INT, b INT)")
    path = tmp_path / "data.csv"
    path.write_text("1,2\n")
    dcur.execute(f"PUT 'file://{path}' @%stage_owner/%incoming")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(f"COPY INTO table1 FROM {copy_source}")

    assert str(excinfo.value) == (
        "001023 (42601): SQL compilation error:\n"
        "Access to the stage area of a table (STAGE_OWNER) with the schema of another table (TABLE1) is not allowed."
    )


@pytest.mark.parametrize(
    "copy_source",
    ["@%table1/../%TRAVERSAL_OWNER/data.csv.gz", "(SELECT 1, 2 FROM @%table1/../%TRAVERSAL_OWNER/data.csv.gz)"],
    ids=["direct", "transformed"],
)
def test_copy_table_stage_path_cannot_load_or_purge_other_table(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path, copy_source: str
) -> None:
    create_table(dcur)
    dcur.execute("CREATE TABLE traversal_owner (a INT, b INT)")
    target_path = tmp_path / "target.csv"
    target_path.write_text("1,2\n")
    owner_path = tmp_path / "data.csv"
    owner_path.write_text("7,8\n")
    # Both directories must exist for the filesystem traversal to reach the other stage.
    dcur.execute(f"PUT 'file://{target_path}' @%table1")
    dcur.execute(f"PUT 'file://{owner_path}' @%traversal_owner")

    dcur.execute(f"COPY INTO table1 FROM {copy_source} PURGE=TRUE")
    assert dcur.fetchall() == [{"status": "Copy executed with 0 files processed."}]
    dcur.execute("SELECT * FROM table1")
    assert dcur.fetchall() == []
    dcur.execute("LIST @%traversal_owner")
    assert [r["name"] for r in dcur.fetchall()] == ["data.csv.gz"]


@pytest.mark.parametrize(
    ("stage_ref", "file_entry"),
    [
        ("@%table1", "../%TRAVERSAL_OWNER/data.csv.gz"),
        ("@%table1/../%TRAVERSAL_OWNER", "data.csv.gz"),
        ("@%table1/sub", "../data.csv.gz"),
    ],
    ids=["files_escape_stage", "source_escape_with_files", "files_escape_subpath"],
)
def test_copy_files_cannot_escape_stage_or_purge_other_table(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path, stage_ref: str, file_entry: str
) -> None:
    create_table(dcur)
    dcur.execute("CREATE TABLE traversal_owner (a INT, b INT)")
    owner_path = tmp_path / "data.csv"
    owner_path.write_text("7,8\n")
    dcur.execute(f"PUT 'file://{owner_path}' @%table1")
    dcur.execute(f"PUT 'file://{owner_path}' @%traversal_owner")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(f"COPY INTO table1 FROM {stage_ref} FILES=('{file_entry}') PURGE=TRUE")

    assert excinfo.value.errno == 91016
    assert excinfo.value.sqlstate == "22000"
    assert dcur.execute("SELECT * FROM table1").fetchall() == []
    assert [r["name"] for r in dcur.execute("LIST @%table1").fetchall()] == ["data.csv.gz"]
    assert [r["name"] for r in dcur.execute("LIST @%traversal_owner").fetchall()] == ["data.csv.gz"]


def test_resolve_internal_path_rejects_symlinks_escaping_stage() -> None:
    storage = StageStorage()
    try:
        root = Path(storage.root)
        stage_dir = root / "DB1" / "SCHEMA1" / "%T1"
        other_dir = root / "DB1" / "SCHEMA1" / "%T2"
        stage_dir.mkdir(parents=True)
        other_dir.mkdir(parents=True)
        secret = other_dir / "secret.csv"
        secret.write_text("9,9\n")
        (stage_dir / "link.csv").symlink_to(secret)
        (stage_dir / "dirlink").symlink_to(other_dir)

        for subpath, file_entry in (("", "link.csv"), ("dirlink", "secret.csv")):
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
                storage.resolve_internal_path(str(stage_dir), subpath, file_entry)
            assert excinfo.value.errno == 91016
            assert excinfo.value.sqlstate == "22000"
    finally:
        storage.close()


@pytest.mark.parametrize("file_entry", ["missing/../data.csv.gz", "data.csv.gz/", "data.csv.gz/."])
def test_copy_files_rejects_non_canonical_file_entries(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path, file_entry: str
) -> None:
    create_table(dcur)
    csv_file = tmp_path / "data.csv"
    csv_file.write_text("7,8\n")
    dcur.execute(f"PUT 'file://{csv_file}' @%table1")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(f"COPY INTO table1 FROM @%table1 FILES=('{file_entry}') PURGE=TRUE")

    assert excinfo.value.errno == 91016
    assert excinfo.value.sqlstate == "22000"
    assert dcur.execute("SELECT * FROM table1").fetchall() == []
    assert [r["name"] for r in dcur.execute("LIST @%table1").fetchall()] == ["data.csv.gz"]


def test_copy_into_internal_stage_nested_files(dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path) -> None:
    create_table(dcur)
    csv_file = tmp_path / "nested.csv"
    csv_file.write_text("3,4\n")
    dcur.execute(f"PUT 'file://{csv_file}' @%table1/sub/dir AUTO_COMPRESS=FALSE")

    dcur.execute("COPY INTO table1 FROM @%table1/sub/ FILES=('dir/nested.csv')")
    assert dcur.execute("SELECT * FROM table1").fetchall() == [{"A": 3, "B": 4}]


def test_copy_table_stage_rejects_same_name_in_other_schema(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path
) -> None:
    dcur.execute("CREATE SCHEMA other_schema")
    dcur.execute("USE SCHEMA schema1")
    dcur.execute("CREATE TABLE stage_owner (a INT, b INT)")
    dcur.execute("CREATE TABLE other_schema.stage_owner (a INT, b INT)")
    path = tmp_path / "data.csv"
    path.write_text("1,2\n")
    dcur.execute(f"PUT 'file://{path}' @other_schema.%stage_owner")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("COPY INTO stage_owner FROM @other_schema.%stage_owner")

    assert str(excinfo.value) == (
        "001023 (42601): SQL compilation error:\n"
        "Access to the stage area of a table (STAGE_OWNER) with the schema of another table (STAGE_OWNER) is not allowed."
    )


@pytest.mark.parametrize("table_type", ["", "TEMP"], ids=["permanent", "temporary"])
def test_copy_empty_table_stage(dcur: snowflake.connector.cursor.DictCursor, table_type: str) -> None:
    dcur.execute(f"CREATE {table_type} TABLE empty_stage_table (a INT, b INT)")

    dcur.execute("COPY INTO empty_stage_table FROM @%empty_stage_table")
    assert dcur.fetchall() == [{"status": "Copy executed with 0 files processed."}]


def test_copy_table_stage_non_existent_table(dcur: snowflake.connector.cursor.DictCursor) -> None:
    create_table(dcur)

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("COPY INTO table1 FROM @%foobar")

    assert str(excinfo.value).startswith(
        "002003 (02000): SQL compilation error:\nStage 'DB1.SCHEMA1.\"%FOOBAR\"' does not exist or not authorized."
    )


@pytest.mark.parametrize("switch_schema", [False, True])
def test_copy_temp_table_stage_in_other_schema_does_not_exist(
    dcur: snowflake.connector.cursor.DictCursor, switch_schema: bool
) -> None:
    dcur.execute("CREATE SCHEMA other_schema")
    dcur.execute("USE SCHEMA schema1")
    dcur.execute("CREATE TEMP TABLE temporary_stage_table (a INT)")
    if switch_schema:
        dcur.execute("USE SCHEMA other_schema")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("COPY INTO schema1.temporary_stage_table FROM @other_schema.%temporary_stage_table")

    assert str(excinfo.value).startswith(
        "002003 (02000): SQL compilation error:\nStage 'DB1.OTHER_SCHEMA.\"%TEMPORARY_STAGE_TABLE\"' "
        "does not exist or not authorized."
    )


def test_copy_temp_table_stage_after_schema_switch(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("CREATE SCHEMA other_schema")
    dcur.execute("USE SCHEMA schema1")
    dcur.execute("CREATE TEMP TABLE temporary_stage_table (a INT)")
    dcur.execute("USE SCHEMA other_schema")

    dcur.execute("COPY INTO schema1.temporary_stage_table FROM @schema1.%temporary_stage_table")
    assert dcur.fetchall() == [{"status": "Copy executed with 0 files processed."}]


def test_copy_qualified_temporary_table_stage(dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path) -> None:
    dcur.execute("CREATE SCHEMA other_schema")
    dcur.execute("USE SCHEMA schema1")
    dcur.execute("CREATE TEMP TABLE other_schema.qualified_stage_table (a INT, b INT)")
    path = tmp_path / "data.csv"
    path.write_text("1,2\n")
    dcur.execute(f"PUT 'file://{path}' @other_schema.%qualified_stage_table AUTO_COMPRESS=FALSE")

    dcur.execute("COPY INTO other_schema.qualified_stage_table FROM @other_schema.%qualified_stage_table")
    dcur.execute("SELECT a, b FROM other_schema.qualified_stage_table")
    assert dcur.fetchall() == [{"A": 1, "B": 2}]


@pytest.fixture
def temporary_table_stage_sessions(
    _fakesnow: None, tmp_path: Path
) -> Iterator[tuple[snowflake.connector.cursor.DictCursor, snowflake.connector.cursor.DictCursor]]:
    with (
        snowflake.connector.connect(database="db1", schema="schema1") as first_conn,
        snowflake.connector.connect(database="db1", schema="schema1") as second_conn,
        first_conn.cursor(snowflake.connector.cursor.DictCursor) as first,
        second_conn.cursor(snowflake.connector.cursor.DictCursor) as second,
    ):
        for cur in (first, second):
            cur.execute("CREATE TEMP TABLE session_stage_table (a INT, b INT)")
        path = tmp_path / "data.csv"
        path.write_text("1,2\n")
        first.execute(f"PUT 'file://{path}' @%session_stage_table AUTO_COMPRESS=FALSE")
        yield first, second


def test_list_temporary_table_stage_is_session_isolated(
    temporary_table_stage_sessions: tuple[snowflake.connector.cursor.DictCursor, snowflake.connector.cursor.DictCursor],
) -> None:
    first, second = temporary_table_stage_sessions
    second.execute("LIST @db1.schema1.%session_stage_table")
    assert second.fetchall() == []

    first.execute("LIST @db1.schema1.%session_stage_table")
    assert [r["name"] for r in first.fetchall()] == ["data.csv"]


def test_copy_purge_temporary_table_stage_is_session_isolated(
    temporary_table_stage_sessions: tuple[snowflake.connector.cursor.DictCursor, snowflake.connector.cursor.DictCursor],
) -> None:
    first, second = temporary_table_stage_sessions
    second.execute("COPY INTO session_stage_table FROM @%session_stage_table PURGE=TRUE")
    assert second.fetchall() == [{"status": "Copy executed with 0 files processed."}]
    second.execute("SELECT * FROM session_stage_table")
    assert second.fetchall() == []

    # The other session's PURGE must not remove this session's staged input.
    first.execute("COPY INTO session_stage_table FROM @%session_stage_table")
    first.execute("SELECT * FROM session_stage_table")
    assert first.fetchall() == [{"A": 1, "B": 2}]


def test_copy_renamed_temporary_table_stage(dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path) -> None:
    """A rename keeps the staged files attached to the same temporary-table instance."""
    dcur.execute("CREATE TEMP TABLE original_stage_table (a INT, b INT)")
    path = tmp_path / "data.csv"
    path.write_text("1,2\n")
    dcur.execute(f"PUT 'file://{path}' @%original_stage_table AUTO_COMPRESS=FALSE")

    dcur.execute("ALTER TABLE original_stage_table RENAME TO renamed_stage_table")
    dcur.execute("LIST @%renamed_stage_table")
    assert [r["name"] for r in dcur.fetchall()] == ["data.csv"]
    dcur.execute("COPY INTO renamed_stage_table FROM @%renamed_stage_table")
    dcur.execute("SELECT * FROM renamed_stage_table")
    assert dcur.fetchall() == [{"A": 1, "B": 2}]


def test_copy_format_name_does_not_exist(dcur: snowflake.connector.cursor.DictCursor) -> None:
    create_table(dcur)
    dcur.execute("CREATE STAGE stage3")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("COPY INTO table1 FROM @stage3 FILE_FORMAT = (FORMAT_NAME = 'unknown_format')")

    assert str(excinfo.value) == (
        "002003 (02000): SQL compilation error:\nFile format 'UNKNOWN_FORMAT' does not exist or not authorized."
    )


def test_copy_default_nulls(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("CREATE TABLE default_null_target (value VARCHAR, id INTEGER)")
    with tempfile.NamedTemporaryFile(mode="w+", suffix=".csv") as temp_file:
        temp_file.write("\\N,1\n,2\nhello,3\n")
        temp_file.flush()

        dcur.execute("CREATE STAGE default_null_stage")
        dcur.execute(f"PUT 'file://{temp_file.name}' @default_null_stage")
        dcur.execute("COPY INTO default_null_target FROM @default_null_stage")

        dcur.execute("SELECT * FROM default_null_target ORDER BY id")
        assert dcur.fetchall() == [
            {"VALUE": None, "ID": 1},  # literal \N marker (NULL_IF default)
            {"VALUE": None, "ID": 2},  # empty field (EMPTY_FIELD_AS_NULL default)
            {"VALUE": "hello", "ID": 3},
        ]


def test_copy_csv_null_if_with_a_single_quote(dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path) -> None:
    dcur.execute("CREATE TABLE null_if_quote_target (value VARCHAR, id INTEGER)")
    path = tmp_path / "data.csv"
    path.write_text("o'clock,1\n")
    dcur.execute(f"PUT 'file://{path}' @%null_if_quote_target")

    dcur.execute(
        "COPY INTO null_if_quote_target FROM @%null_if_quote_target FILE_FORMAT = (TYPE = CSV NULL_IF = ('o''clock'))"
    )
    dcur.execute("SELECT * FROM null_if_quote_target")
    assert dcur.fetchall() == [{"VALUE": None, "ID": 1}]


def test_copy_csv_single_quote_delimiter(dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path) -> None:
    dcur.execute("CREATE TABLE quote_delimiter_target (a VARCHAR, b VARCHAR)")
    path = tmp_path / "data.csv"
    path.write_text("x'y\n")
    dcur.execute(f"PUT 'file://{path}' @%quote_delimiter_target")

    dcur.execute(
        "COPY INTO quote_delimiter_target FROM @%quote_delimiter_target FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = '''')"
    )
    dcur.execute("SELECT * FROM quote_delimiter_target")
    assert dcur.fetchall() == [{"A": "x", "B": "y"}]


def test_copy_csv_enclosed_by_single_quote(dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path) -> None:
    dcur.execute("CREATE TABLE quote_enclosed_target (value VARCHAR, id INTEGER)")
    path = tmp_path / "data.csv"
    path.write_text("'a,b',1\n")
    dcur.execute(f"PUT 'file://{path}' @%quote_enclosed_target")

    dcur.execute(
        "COPY INTO quote_enclosed_target FROM @%quote_enclosed_target FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '''')"
    )
    dcur.execute("SELECT * FROM quote_enclosed_target")
    assert dcur.fetchall() == [{"VALUE": "a,b", "ID": 1}]


@pytest.mark.parametrize(
    ("column_type", "csv_field", "expected"),
    [
        pytest.param("VARIANT", '"{""a"": 1}"', '{\n  "a": 1\n}', id="variant-object"),
        pytest.param("VARIANT", "", None, id="variant-null"),
        pytest.param("TIMESTAMP", "2024-01-01 00:00:00", datetime(2024, 1, 1), id="timestamp"),
    ],
)
def test_copy_csv_column_types(
    sdcur: snowflake.connector.cursor.DictCursor,
    tmp_path: Path,
    column_type: str,
    csv_field: str,
    expected: str | datetime | None,
) -> None:
    dcur = sdcur
    dcur.execute(f"CREATE TABLE csv_typed_target (value {column_type}, id INT)")
    dcur.execute("CREATE OR REPLACE STAGE csv_typed_stage")
    path = tmp_path / "data.csv"
    # A second field keeps a null value from becoming a blank CSV record.
    path.write_text(f"{csv_field},1\n")
    dcur.execute(f"PUT 'file://{path}' @csv_typed_stage AUTO_COMPRESS=FALSE")
    dcur.execute("""
        COPY INTO csv_typed_target FROM @csv_typed_stage/data.csv
        FILE_FORMAT = (TYPE='CSV' FIELD_OPTIONALLY_ENCLOSED_BY='"')
    """)

    dcur.execute("SELECT value FROM csv_typed_target")
    assert dindent(dcur.fetchall()) == [{"VALUE": expected}]


def test_copy_default_quotes_are_literal(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("CREATE TABLE default_quote_target (value VARCHAR, id INTEGER)")
    with tempfile.NamedTemporaryFile(mode="w+", suffix=".csv") as temp_file:
        temp_file.write('"hello",1\nplain,2\n')
        temp_file.flush()

        dcur.execute("CREATE STAGE default_quote_stage")
        dcur.execute(f"PUT 'file://{temp_file.name}' @default_quote_stage")
        dcur.execute("COPY INTO default_quote_target FROM @default_quote_stage")

        dcur.execute("SELECT * FROM default_quote_target ORDER BY id")
        # FIELD_OPTIONALLY_ENCLOSED_BY defaults to NONE, so the quote marks are kept literally
        assert dcur.fetchall() == [{"VALUE": '"hello"', "ID": 1}, {"VALUE": "plain", "ID": 2}]


@patch("fakesnow.copy_into.backend.log_sql", side_effect=backend.log_sql)
def test_copy_two_files(
    mock_log_sql: MagicMock, dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client
) -> None:
    create_table(dcur)
    bucket = str(uuid.uuid4())
    upload_file(s3_client, "1,2\n3,4", bucket=bucket, key="foo.csv")
    upload_file(s3_client, "5,6\n7,8", bucket=bucket, key="bar.csv")

    sql = """
    COPY INTO table1
    FROM 's3://{bucket}/'
    FILES=('bar.csv', 'foo.csv')
    """

    dcur.execute(sql.format(bucket=bucket))

    excepted_inserts = [
        f"INSERT INTO TABLE1 SELECT * FROM READ_CSV('s3://{bucket}/bar.csv', header = FALSE, quote = '', nullstr = ['', '\\N'])",
        f"INSERT INTO TABLE1 SELECT * FROM READ_CSV('s3://{bucket}/foo.csv', header = FALSE, quote = '', nullstr = ['', '\\N'])",
    ]
    assert captured_inserts(mock_log_sql) == excepted_inserts
    mock_log_sql.reset_mock()

    expected_results = [
        {
            "file": f"s3://{bucket}/bar.csv",
            "status": "LOADED",
            "rows_parsed": 2,
            "rows_loaded": 2,
            "error_limit": 1,
            "errors_seen": 0,
            "first_error": None,
            "first_error_line": None,
            "first_error_character": None,
            "first_error_column_name": None,
        },
        {
            "file": f"s3://{bucket}/foo.csv",
            "status": "LOADED",
            "rows_parsed": 2,
            "rows_loaded": 2,
            "error_limit": 1,
            "errors_seen": 0,
            "first_error": None,
            "first_error_line": None,
            "first_error_character": None,
            "first_error_column_name": None,
        },
    ]
    assert dcur.fetchall() == expected_results
    assert dcur.description
    assert dcur.rowcount == 2, "rowcount should be length of results not number of rows loaded"
    dcur.execute("SELECT * FROM schema1.table1")
    assert dcur.fetchall() == [
        {"A": 5, "B": 6},  # from bar.csv
        {"A": 7, "B": 8},  # from bar.csv
        {"A": 1, "B": 2},  # from foo.csv
        {"A": 3, "B": 4},  # from foo.csv
    ]

    # without the FILES clause should load all files in the bucket
    sql = """
    COPY INTO table1
    FROM 's3://{bucket}/'
    FORCE = TRUE
    """

    dcur.execute(sql.format(bucket=bucket))
    assert captured_inserts(mock_log_sql) == excepted_inserts
    assert dcur.fetchall() == expected_results


def test_copy_no_files(dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client) -> None:
    bucket = str(uuid.uuid4())
    s3_client.create_bucket(Bucket=bucket)

    sql = """
    COPY INTO table1
    FROM 's3://{bucket}/'
    """

    dcur.execute(sql.format(bucket=bucket))
    assert dcur.fetchall() == [{"status": "Copy executed with 0 files processed."}]


def test_description_create_secret(dcur: snowflake.connector.cursor.DictCursor):
    # NB: this is NOT a Snowflake object, it's a DuckDB secret, and will fail on Snowflake
    # but we want to ensure that the description works so that CREATE SECRET works from the server
    dcur.execute("""
        CREATE SECRET my_secret (
            TYPE s3,
            KEY_ID 'my_secret_key',
            SECRET 'my_secret_value'
        )""")
    assert dcur.fetchall() == [{"status": "Secret MY_SECRET successfully created."}]
    assert dcur.description


def test_errors(dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client) -> None:
    create_table(dcur)

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("COPY INTO table1 FROM 'invalid_source' FILES=('foobar.csv')")

    assert str(excinfo.value) == "001011 (42601): SQL compilation error:\ninvalid URL prefix found in: 'invalid_source'"

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("COPY INTO table1 FROM 's3://invalid_source' FILES=('foobar.csv')")

    assert "091016 (22000)" in str(excinfo.value)
    assert "invalid_source" in str(excinfo.value)
    assert "foobar.csv" in str(excinfo.value)

    # external locations cannot be used in a copy transformation ie: a FROM (SELECT ...) clause
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(
            """
            COPY INTO table1
            FROM (SELECT * FROM 's3://bucket/foo.csv')
        """
        )
    assert (
        str(excinfo.value)
        == "001011 (42601): SQL compilation error:\ninvalid URL prefix found in: 's3://bucket/foo.csv'"
    )

    # file has header but the skip header file format option is not used
    sql = """
    COPY INTO table1
    FROM 's3://{bucket}/'
    FILES=('foo.csv')
    FILE_FORMAT = (TYPE = 'CSV')
    """
    csv_data = "a,b\n1,2\n"

    bucket = upload_file(s3_client, csv_data)

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(sql.format(bucket=bucket))

    assert "100038 (22018)" in str(excinfo.value)


def test_errors_abort_statement(_fakesnow: None) -> None:
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor(snowflake.connector.cursor.DictCursor) as dcur,
    ):
        create_table(dcur)
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            dcur.execute(
                """
                COPY INTO table1
                FROM @%table1
                FILES=('foo.csv')
                ON_ERROR = ABORT_STATEMENT
                """
            )
        assert "091016 (22000)" in str(excinfo.value)

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            dcur.execute(
                """
                COPY INTO table1
                FROM @%table1
                FILES=('foo.csv')
                ON_ERROR = ?
                """,
                ("abort_statement",),
            )
        assert "091016 (22000)" in str(excinfo.value)


def test_errors_parquet(dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client) -> None:
    create_table(dcur)

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(
            """
            COPY INTO table1
            FROM 's3://bucket/'
            FILES=('foo.parquet')
            FILE_FORMAT = (TYPE = 'PARQUET')
        """
        )
    assert (
        str(excinfo.value)
        == "002019 (0A000): SQL compilation error:\nPARQUET file format can produce one and only one column of type variant, object, or array. Load data into separate columns using the MATCH_BY_COLUMN_NAME copy option or copy with transformation."
    )


def test_copy_parquet_transform_field_name_with_space(
    cur: snowflake.connector.cursor.SnowflakeCursor, s3_client: S3Client
) -> None:
    bucket = upload_file(s3_client, pd.DataFrame({"my col": [7]}).to_parquet(), key="foo.parquet")
    cur.execute("CREATE TABLE target (x INT)")
    cur.execute(f"CREATE STAGE source_stage URL='s3://{bucket}/'")
    cur.execute(
        """COPY INTO target FROM (SELECT $1:"my col"::INT FROM @source_stage)
        FILES=('foo.parquet') FILE_FORMAT=(TYPE=PARQUET)"""
    )
    cur.execute("SELECT x FROM target")
    assert cur.fetchall() == [(7,)]


def test_copy_parquet_match_by_column_name(dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client) -> None:
    """Test COPY INTO with MATCH_BY_COLUMN_NAME for parquet files.

    This allows loading parquet files directly from a stage without needing a subquery transformation.
    Columns are matched by name (case-insensitive when CASE_INSENSITIVE is specified).
    """
    create_table(dcur)
    # Create parquet with lowercase columns to test case-insensitive matching
    parquet_data = pd.DataFrame({"B": [10, 20], "a": [1, 2]}).to_parquet()
    bucket = upload_file(s3_client, parquet_data, key="data.parquet")
    dcur.execute(f"CREATE STAGE stage1 url='s3://{bucket}/'")

    dcur.execute(
        """
        COPY INTO table1
        FROM @stage1
        FILES=('data.parquet')
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        FILE_FORMAT = (TYPE = 'PARQUET')
        """
    )

    result = dcur.fetchall()
    assert result[0]["status"] == "LOADED"
    assert result[0]["rows_loaded"] == 2

    dcur.execute("SELECT * FROM schema1.table1 ORDER BY A")
    assert dcur.fetchall() == [{"A": 1, "B": 10}, {"A": 2, "B": 20}]


def test_copy_parquet_schema_uses_literal_stage_path(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("CREATE TABLE literal_parquet_target (a INT)")
    dcur.execute("CREATE STAGE literal_parquet_stage")
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = f"{tmp_dir}/data.parquet"
        for folder, data in (("dir0tag", {"other": [1]}), ("dir?tag", {"a": [3]})):
            pd.DataFrame(data).to_parquet(path)
            dcur.execute(f"PUT 'file://{path}' @literal_parquet_stage/{folder} AUTO_COMPRESS=FALSE")

        dcur.execute("""
            COPY INTO literal_parquet_target FROM @literal_parquet_stage/dir?tag/data.parquet
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE FILE_FORMAT = (TYPE = 'PARQUET')
        """)
        dcur.execute("SELECT * FROM literal_parquet_target")
        assert dcur.fetchall() == [{"A": 3}]


@pytest.mark.parametrize("stage_ref", ["'@literal_ref_stage'", """'@"LITERAL_REF_STAGE"'"""])
def test_copy_transform_from_string_literal_stage(dcur: snowflake.connector.cursor.DictCursor, stage_ref: str) -> None:
    """A stage reference in a transformation can be a string literal, as sent by write_pandas."""
    dcur.execute("CREATE TABLE literal_ref_target (a INT)")
    dcur.execute("CREATE STAGE literal_ref_stage")
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = f"{tmp_dir}/data.parquet"
        pd.DataFrame({"a": [7]}).to_parquet(path)
        dcur.execute(f"PUT 'file://{path}' @literal_ref_stage AUTO_COMPRESS=FALSE")

    dcur.execute(f"""
        COPY INTO literal_ref_target FROM (SELECT $1:"a" AS a FROM {stage_ref})
        FILE_FORMAT = (TYPE = 'PARQUET')
    """)
    dcur.execute("SELECT * FROM literal_ref_target")
    assert dcur.fetchall() == [{"A": 7}]


def test_copy_parquet_match_by_column_name_case_sensitive(
    dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client
) -> None:
    """Test COPY INTO with MATCH_BY_COLUMN_NAME = CASE_SENSITIVE for parquet files.

    With CASE_SENSITIVE, only columns with exact case match are loaded.
    Unmatched columns get NULL values.
    """
    create_table(dcur)
    parquet_data = pd.DataFrame({"B": [10, 20], "a": [1, 2]}).to_parquet()
    bucket = upload_file(s3_client, parquet_data, key="data.parquet")
    dcur.execute(f"CREATE STAGE stage1 url='s3://{bucket}/'")

    dcur.execute(
        """
        COPY INTO table1
        FROM @stage1
        FILES=('data.parquet')
        MATCH_BY_COLUMN_NAME = CASE_SENSITIVE
        FILE_FORMAT = (TYPE = 'PARQUET')
        """
    )

    result = dcur.fetchall()
    assert result[0]["status"] == "LOADED"
    assert result[0]["rows_loaded"] == 2

    # A should be NULL because 'a' doesn't match 'A' (case-sensitive)
    dcur.execute("SELECT * FROM schema1.table1 ORDER BY B")
    assert dcur.fetchall() == [{"A": None, "B": 10}, {"A": None, "B": 20}]


def test_copy_parquet_match_by_column_name_invalid_value(
    dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client
) -> None:
    """Test that invalid MATCH_BY_COLUMN_NAME values are rejected."""
    create_table(dcur)
    parquet_data = pd.DataFrame({"B": [10, 20], "A": [1, 2]}).to_parquet()
    bucket = upload_file(s3_client, parquet_data, key="data.parquet")
    dcur.execute(f"CREATE STAGE stage1 url='s3://{bucket}/'")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(
            """
            COPY INTO table1
            FROM @stage1
            FILES=('data.parquet')
            MATCH_BY_COLUMN_NAME = INVALID_VALUE
            FILE_FORMAT = (TYPE = 'PARQUET')
            """
        )
    assert "Invalid value 'INVALID_VALUE' for parameter MATCH_BY_COLUMN_NAME" in str(excinfo.value)


def test_copy_parquet_match_by_column_name_none(
    dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client
) -> None:
    """Test that MATCH_BY_COLUMN_NAME = NONE is treated as disabled (requires subquery)."""
    create_table(dcur)
    parquet_data = pd.DataFrame({"B": [10, 20], "A": [1, 2]}).to_parquet()
    bucket = upload_file(s3_client, parquet_data, key="data.parquet")
    dcur.execute(f"CREATE STAGE stage1 url='s3://{bucket}/'")

    # NONE means disabled, so direct parquet load should fail
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(
            """
            COPY INTO table1
            FROM @stage1
            FILES=('data.parquet')
            MATCH_BY_COLUMN_NAME = NONE
            FILE_FORMAT = (TYPE = 'PARQUET')
            """
        )
    assert "MATCH_BY_COLUMN_NAME copy option or copy with transformation" in str(excinfo.value)


def test_copy_parquet_single_variant_column(dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client) -> None:
    """Test COPY INTO with single VARIANT column - loads entire parquet row as JSON.

    When destination table has exactly one VARIANT column, parquet can be loaded directly
    without MATCH_BY_COLUMN_NAME or a transformation. The entire row becomes a JSON object.
    """
    dcur.execute("CREATE OR REPLACE TABLE variant_table (data VARIANT)")

    parquet_data = pd.DataFrame({"A": [1, 2], "B": [10, 20]}).to_parquet()
    bucket = upload_file(s3_client, parquet_data, key="data.parquet")
    dcur.execute(f"CREATE STAGE stage1 url='s3://{bucket}/'")

    # This should work without MATCH_BY_COLUMN_NAME or transformation
    dcur.execute(
        """
        COPY INTO variant_table
        FROM @stage1
        FILES=('data.parquet')
        FILE_FORMAT = (TYPE = 'PARQUET')
        """
    )

    result = dcur.fetchall()
    assert result[0]["status"] == "LOADED"
    assert result[0]["rows_loaded"] == 2

    dcur.execute("SELECT data FROM variant_table ORDER BY data:A")
    assert dindent(dcur.fetchall()) == [
        {"DATA": '{\n  "A": 1,\n  "B": 10\n}'},
        {"DATA": '{\n  "A": 2,\n  "B": 20\n}'},
    ]


def test_copy_parquet_match_by_column_name_none_with_variant(
    dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client
) -> None:
    """Test MATCH_BY_COLUMN_NAME = NONE behaves same as not specifying it.

    NONE is the default and means "load into variant column or use transform".
    """
    dcur.execute("CREATE OR REPLACE TABLE variant_table (data VARIANT)")

    parquet_data = pd.DataFrame({"A": [1, 2], "B": [10, 20]}).to_parquet()
    bucket = upload_file(s3_client, parquet_data, key="data.parquet")
    dcur.execute(f"CREATE STAGE stage1 url='s3://{bucket}/'")

    # MATCH_BY_COLUMN_NAME = NONE should work with single VARIANT column
    dcur.execute(
        """
        COPY INTO variant_table
        FROM @stage1
        FILES=('data.parquet')
        FILE_FORMAT = (TYPE = 'PARQUET')
        MATCH_BY_COLUMN_NAME = NONE
        """
    )

    result = dcur.fetchall()
    assert result[0]["status"] == "LOADED"
    assert result[0]["rows_loaded"] == 2

    dcur.execute("SELECT data FROM variant_table ORDER BY data:A")
    assert dindent(dcur.fetchall()) == [
        {"DATA": '{\n  "A": 1,\n  "B": 10\n}'},
        {"DATA": '{\n  "A": 2,\n  "B": 20\n}'},
    ]


def test_copy_parquet_match_by_column_name_with_nested_variant_column(
    dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client
) -> None:
    """Test MATCH_BY_COLUMN_NAME loads a nested (struct/list) parquet column into a VARIANT column.

    Regression test: parquet columns whose top-level type is itself a struct/list (eg: a semi-structured/
    variant column) must still be matched by name, not silently dropped and loaded as NULL.
    """
    dcur.execute("CREATE OR REPLACE TABLE table1 (a INT, data VARIANT)")

    df = pd.DataFrame({"A": [1, 2], "DATA": [{"k": "v1"}, {"k": "v2"}]})
    parquet_data = df.to_parquet()
    bucket = upload_file(s3_client, parquet_data, key="data.parquet")
    dcur.execute(f"CREATE STAGE stage1 url='s3://{bucket}/'")

    dcur.execute(
        """
        COPY INTO table1
        FROM @stage1
        FILES=('data.parquet')
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        FILE_FORMAT = (TYPE = 'PARQUET')
        """
    )

    result = dcur.fetchall()
    assert result[0]["status"] == "LOADED"
    assert result[0]["rows_loaded"] == 2

    dcur.execute("SELECT a, data FROM table1 ORDER BY a")
    assert dindent(dcur.fetchall()) == [
        {"A": 1, "DATA": '{\n  "k": "v1"\n}'},
        {"A": 2, "DATA": '{\n  "k": "v2"\n}'},
    ]


def test_force(dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client) -> None:
    create_table(dcur)
    bucket = str(uuid.uuid4())
    upload_file(s3_client, "1,2", bucket=bucket, key="foo.csv")

    sql = """
    COPY INTO table1
    FROM 's3://{bucket}/'
    FILES=('foo.csv')
    """

    dcur.execute(sql.format(bucket=bucket))
    assert dcur.fetchall() == [
        {
            "file": f"s3://{bucket}/foo.csv",
            "status": "LOADED",
            "rows_parsed": 1,
            "rows_loaded": 1,
            "error_limit": 1,
            "errors_seen": 0,
            "first_error": None,
            "first_error_line": None,
            "first_error_character": None,
            "first_error_column_name": None,
        }
    ]

    # reloading the same file with explicit FORCE = FALSE skips it
    dcur.execute(f"{sql} FORCE = FALSE".format(bucket=bucket))
    assert dcur.fetchall() == [
        {
            "file": f"s3://{bucket}/foo.csv",
            "status": "LOAD_SKIPPED",
            "rows_parsed": 0,
            "rows_loaded": 0,
            "error_limit": None,
            "errors_seen": 1,
            "first_error": "File was loaded before.",
            "first_error_line": None,
            "first_error_character": None,
            "first_error_column_name": None,
        }
    ]

    # reloading the same file with force will load it again
    dcur.execute(f"{sql} FORCE = TRUE".format(bucket=bucket))
    assert dcur.fetchall() == [
        {
            "file": f"s3://{bucket}/foo.csv",
            "status": "LOADED",
            "rows_parsed": 1,
            "rows_loaded": 1,
            "error_limit": 1,
            "errors_seen": 0,
            "first_error": None,
            "first_error_line": None,
            "first_error_character": None,
            "first_error_column_name": None,
        }
    ]

    dcur.execute("SELECT * FROM schema1.table1")
    assert dcur.fetchall() == [
        {"A": 1, "B": 2},  # first load
        {"A": 1, "B": 2},  # reload with force = true
    ]

    # two rows, for the first load and the reload with force = true
    dcur.execute("SELECT * FROM information_schema.load_history")
    assert len(dcur.fetchall()) == 2

    # TODO: TRUNCATE TABLE should reset the load history


@pytest.mark.parametrize("file_name", ["it's.csv", "both'\"quotes.csv"])
def test_copy_result_file_name(
    dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client, file_name: str
) -> None:
    create_table(dcur)
    bucket = upload_file(s3_client, "1,2\n", key=file_name)
    file_literal = exp.Literal.string(file_name).sql(dialect="snowflake")

    dcur.execute(f"COPY INTO table1 FROM 's3://{bucket}/' FILES=({file_literal})")
    assert [row["file"] for row in dcur.fetchall()] == [f"s3://{bucket}/{file_name}"]


@pytest.mark.parametrize("file_name", ["foo.csv", "None.csv", "it's.csv", "both'\"quotes.csv"])
def test_load_history(dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client, file_name: str) -> None:
    create_table(dcur)
    bucket = upload_file(s3_client, "1,2\n3,4", key=file_name)
    file_literal = exp.Literal.string(file_name).sql(dialect="snowflake")

    dcur.execute(f"COPY INTO table1 FROM 's3://{bucket}/' FILES=({file_literal})")
    dcur.execute("SELECT * FROM information_schema.load_history")
    assert dcur.fetchall() == [
        {
            "SCHEMA_NAME": "SCHEMA1",
            "FILE_NAME": f"s3://{bucket}/{file_name}",
            "TABLE_NAME": "TABLE1",
            "LAST_LOAD_TIME": IsNow(tz=UTC),
            "STATUS": "LOADED",
            "ROW_COUNT": 2,  # number of rows loaded
            "ROW_PARSED": 2,
            "FIRST_ERROR_MESSAGE": None,
            "FIRST_ERROR_LINE_NUMBER": None,
            "FIRST_ERROR_CHARACTER_POSITION": None,
            "FIRST_ERROR_COL_NAME": None,
            "ERROR_COUNT": 0,
            "ERROR_LIMIT": 1,
        }
    ]


def test_param_files_single():
    expr, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/'
    files=('file1.csv')
    """)
    assert params.files == ["file1.csv"]
    from_source = _from_source(expr)
    assert _source_urls(from_source, params.files) == ["s3://mybucket/file1.csv"]


def test_param_files_prefix():
    expr, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/pre'
    FILES=('file1.csv')
    """)
    assert params.files == ["file1.csv"]
    from_source = _from_source(expr)
    assert _source_urls(from_source, params.files) == ["s3://mybucket/prefile1.csv"]


def test_param_files_prefix_query():
    expr, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/pre?query=1'
    FILES=('file1.csv')
    """)
    assert params.files == ["file1.csv"]
    from_source = _from_source(expr)
    assert _source_urls(from_source, params.files) == ["s3://mybucket/pre?query=1file1.csv"]


def test_param_files_host_without_trailing_slash():
    expr, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket'
    FILES=('file1.csv')
    """)
    assert params.files == ["file1.csv"]
    from_source = _from_source(expr)
    assert _source_urls(from_source, params.files) == ["s3://mybucket/file1.csv"]


def test_params_files_multiple():
    expr, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/data/'
    FILES=('file1.csv', 'file2.csv')
    """)

    assert params.files == ["file1.csv", "file2.csv"]
    from_source = _from_source(expr)
    assert _source_urls(from_source, params.files) == ["s3://mybucket/data/file1.csv", "s3://mybucket/data/file2.csv"]


def test_load_history_is_per_table(dcur: snowflake.connector.cursor.DictCursor, s3_client: S3Client) -> None:
    create_table(dcur)
    bucket = str(uuid.uuid4())
    upload_file(s3_client, "1,2", bucket=bucket, key="foo.csv")

    sql = """
    COPY INTO {table}
    FROM 's3://{bucket}/'
    FILES=('foo.csv')
    """

    dcur.execute(sql.format(table="table1", bucket=bucket))
    assert dcur.fetchall()[0]["status"] == "LOADED"

    # reloading the same file into the same table skips it
    dcur.execute(sql.format(table="table1", bucket=bucket))
    assert dcur.fetchall()[0]["status"] == "LOAD_SKIPPED"

    # but loading it into another table is not skipped
    dcur.execute("CREATE TABLE schema1.table2 (a INT, b INT)")
    dcur.execute(sql.format(table="table2", bucket=bucket))
    assert dcur.fetchall()[0]["status"] == "LOADED"

    # recreating the table resets its load history
    dcur.execute("CREATE OR REPLACE TABLE schema1.table1 (a INT, b INT)")
    dcur.execute(sql.format(table="table1", bucket=bucket))
    assert dcur.fetchall()[0]["status"] == "LOADED"


def test_copy_into_scaled_parquet_floors_and_skips_reload(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path
) -> None:
    path = tmp_path / "scaled.parquet"
    pd.DataFrame({"ts": [datetime(2024, 1, 1, 0, 0, 1, 999999)]}).to_parquet(path, use_deprecated_int96_timestamps=True)
    dcur.execute("CREATE TABLE schema1.scaled_skip (ts TIMESTAMP_NTZ(3))")
    dcur.execute(f"PUT 'file://{path}' @%scaled_skip AUTO_COMPRESS=FALSE")
    sql = (
        "COPY INTO schema1.scaled_skip FROM @%scaled_skip "
        "FILES=('scaled.parquet') FILE_FORMAT=(TYPE=PARQUET) MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE"
    )

    dcur.execute(sql)
    assert dcur.fetchall()[0]["status"] == "LOADED"
    assert dcur.execute("SELECT ts FROM schema1.scaled_skip").fetchall() == [
        {"TS": datetime(2024, 1, 1, 0, 0, 1, 999000)}
    ]

    dcur.execute(sql)
    assert dcur.fetchall()[0]["status"] == "LOAD_SKIPPED"
    assert dcur.execute("SELECT COUNT(*) AS n FROM schema1.scaled_skip").fetchall() == [{"N": 1}]


def test_copy_into_scaled_parquet_preserves_quoted_case(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path
) -> None:
    lower_path = tmp_path / "scaled_lower.parquet"
    upper_path = tmp_path / "scaled_upper.parquet"
    # Separate files avoid DuckDB read_parquet renaming colliding case-insensitive names (TS -> TS_1).
    pd.DataFrame({"ts": [datetime(2024, 1, 1, 0, 0, 1, 999000)]}).to_parquet(
        lower_path, use_deprecated_int96_timestamps=True
    )
    pd.DataFrame({"TS": [datetime(2024, 1, 1, 0, 0, 1, 999000)]}).to_parquet(
        upper_path, use_deprecated_int96_timestamps=True
    )
    dcur.execute('CREATE TABLE schema1.scaled_case ("ts" TIMESTAMP_NTZ(0), ts TIMESTAMP_NTZ(6))')
    dcur.execute(f"PUT 'file://{lower_path}' @%scaled_case AUTO_COMPRESS=FALSE")
    dcur.execute(f"PUT 'file://{upper_path}' @%scaled_case AUTO_COMPRESS=FALSE")
    dcur.execute(
        "COPY INTO schema1.scaled_case FROM @%scaled_case "
        "FILES=('scaled_lower.parquet', 'scaled_upper.parquet') "
        "FILE_FORMAT=(TYPE=PARQUET) MATCH_BY_COLUMN_NAME=CASE_SENSITIVE"
    )
    assert dcur.execute('SELECT "ts", ts FROM schema1.scaled_case ORDER BY "ts" NULLS LAST').fetchall() == [
        {"ts": datetime(2024, 1, 1, 0, 0, 1), "TS": None},
        {"ts": None, "TS": datetime(2024, 1, 1, 0, 0, 1, 999000)},
    ]


def test_copy_temp_table_load_history_is_session_isolated(_fakesnow: None, tmp_path: Path) -> None:
    path = tmp_path / "shared.csv"
    path.write_text("1,2\n")

    with (
        snowflake.connector.connect(database="db1", schema="schema1") as conn1,
        snowflake.connector.connect(database="db1", schema="schema1") as conn2,
        conn1.cursor(snowflake.connector.cursor.DictCursor) as cur1,
        conn2.cursor(snowflake.connector.cursor.DictCursor) as cur2,
    ):
        cur1.execute("CREATE STAGE shared_temp_load_stage")
        cur1.execute(f"PUT 'file://{path}' @shared_temp_load_stage AUTO_COMPRESS=FALSE")
        cur1.execute("CREATE TEMP TABLE session_load_t (a INT, b INT)")
        cur2.execute("CREATE TEMP TABLE session_load_t (a INT, b INT)")

        cur1.execute("COPY INTO session_load_t FROM @shared_temp_load_stage/shared.csv")
        assert cur1.fetchall()[0]["status"] == "LOADED"

        # Another session loading the same staged file into its own same-named temp table must not be skipped.
        cur2.execute("COPY INTO session_load_t FROM @shared_temp_load_stage/shared.csv")
        assert cur2.fetchall()[0]["status"] == "LOADED"

        cur1.execute(
            "SELECT schema_name, table_name, status FROM information_schema.load_history WHERE table_name = 'SESSION_LOAD_T'"
        )
        assert cur1.fetchall() == [{"SCHEMA_NAME": "SCHEMA1", "TABLE_NAME": "SESSION_LOAD_T", "STATUS": "LOADED"}]

        cur2.execute(
            "SELECT schema_name, table_name, status FROM information_schema.load_history WHERE table_name = 'SESSION_LOAD_T'"
        )
        assert cur2.fetchall() == [{"SCHEMA_NAME": "SCHEMA1", "TABLE_NAME": "SESSION_LOAD_T", "STATUS": "LOADED"}]


def test_copy_temp_table_load_history_follows_rename_and_resets_on_replace(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path
) -> None:
    path = tmp_path / "data.csv"
    path.write_text("1,2\n")
    dcur.execute("CREATE STAGE temp_rename_load_stage")
    dcur.execute(f"PUT 'file://{path}' @temp_rename_load_stage AUTO_COMPRESS=FALSE")
    dcur.execute("CREATE TEMP TABLE temp_load_t (a INT, b INT)")

    dcur.execute("COPY INTO temp_load_t FROM @temp_rename_load_stage/data.csv")
    assert dcur.fetchall()[0]["status"] == "LOADED"

    # Renaming preserves load history for the same temporary-table instance.
    dcur.execute("ALTER TABLE temp_load_t RENAME TO temp_load_renamed")
    dcur.execute("COPY INTO temp_load_renamed FROM @temp_rename_load_stage/data.csv")
    assert dcur.fetchall() == [{"status": "Copy executed with 0 files processed."}]

    dcur.execute("SELECT table_name FROM information_schema.load_history WHERE table_name = 'TEMP_LOAD_RENAMED'")
    assert dcur.fetchall() == [{"TABLE_NAME": "TEMP_LOAD_RENAMED"}]

    # Replacing creates a fresh temporary-table instance with empty load history.
    dcur.execute("CREATE OR REPLACE TEMP TABLE temp_load_renamed (a INT, b INT)")
    dcur.execute("COPY INTO temp_load_renamed FROM @temp_rename_load_stage/data.csv")
    assert dcur.fetchall()[0]["status"] == "LOADED"


def test_copy_stage_prefix_omits_previously_loaded_files(
    dcur: snowflake.connector.cursor.DictCursor, tmp_path: Path
) -> None:
    f1 = tmp_path / "f1.csv"
    f2 = tmp_path / "f2.csv"
    f1.write_text("1,2\n")
    f2.write_text("3,4\n")
    dcur.execute("CREATE STAGE prefix_skip_stage")
    dcur.execute(f"PUT 'file://{f1}' @prefix_skip_stage AUTO_COMPRESS=FALSE")
    dcur.execute(f"PUT 'file://{f2}' @prefix_skip_stage AUTO_COMPRESS=FALSE")
    dcur.execute("CREATE TABLE prefix_skip_t (a INT, b INT)")

    dcur.execute("COPY INTO prefix_skip_t FROM @prefix_skip_stage/f1.csv")
    assert dcur.fetchall()[0]["status"] == "LOADED"

    # Loading the stage prefix omits already-loaded f1.csv and only reports newly loaded f2.csv.
    dcur.execute("COPY INTO prefix_skip_t FROM @prefix_skip_stage")
    rows = dcur.fetchall()
    assert [(r["file"], r["status"]) for r in rows] == [("prefix_skip_stage/f2.csv", "LOADED")]

    # Re-running the prefix once all files are loaded reports 0 files processed.
    dcur.execute("COPY INTO prefix_skip_t FROM @prefix_skip_stage")
    assert dcur.fetchall() == [{"status": "Copy executed with 0 files processed."}]


def test_copy_temp_table_load_history_does_not_leak_after_disconnect(_fakesnow: None, tmp_path: Path) -> None:
    path = tmp_path / "ephemeral.csv"
    path.write_text("1,2\n")

    with (
        snowflake.connector.connect(database="db1", schema="schema1") as conn1,
        conn1.cursor() as cur1,
    ):
        cur1.execute("CREATE STAGE ephemeral_load_stage")
        cur1.execute(f"PUT 'file://{path}' @ephemeral_load_stage AUTO_COMPRESS=FALSE")
        cur1.execute("CREATE TEMP TABLE ephemeral_load_t (a INT, b INT)")
        cur1.execute("COPY INTO ephemeral_load_t FROM @ephemeral_load_stage/ephemeral.csv")

    with (
        snowflake.connector.connect(database="db1", schema="schema1") as conn2,
        conn2.cursor() as cur2,
    ):
        cur2.execute("SELECT * FROM information_schema.load_history")
        assert cur2.fetchall() == []


def test_params_csv_default():
    # Snowflake defaults are
    # TYPE='CSV' SKIP_HEADER = 0 FIELD_OPTIONALLY_ENCLOSED_BY = NONE FIELD_DELIMITER = ',' NULL_IF = '\N' COMPRESSION = 'AUTO'
    _, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/data/'
    """)

    assert params.file_format == ReadCSV()
    assert (
        params.file_format.read_expression("s3://mybucket/data/file1.csv").sql(dialect="duckdb")
        == "READ_CSV('s3://mybucket/data/file1.csv', header = FALSE, quote = '', nullstr = ['', '\\N'])"
    )


def test_params_csv_custom():
    _, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/data/'
    FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=2 FIELD_OPTIONALLY_ENCLOSED_BY='"' FIELD_DELIMITER='|'
        NULL_IF=('') COMPRESSION='GZIP')
    """)

    assert params.file_format == ReadCSV(
        skip_header=2,
        quote='"',
        sep="|",
        null_if=[""],
        compression="gzip",
    )
    assert (
        params.file_format.read_expression("s3://mybucket/data/file1.csv").sql(dialect="duckdb")
        == "READ_CSV('s3://mybucket/data/file1.csv', header = FALSE, skip = 2, quote = '\"', sep = '|', nullstr = [''], compression = 'gzip')"
    )


def test_params_csv_file_format_without_type():
    # a FILE_FORMAT clause with options but no TYPE and no FORMAT_NAME defaults to CSV
    _, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/data/'
    FILE_FORMAT = (SKIP_HEADER = 1)
    """)

    assert params.file_format == ReadCSV(skip_header=1)


def test_params_csv_escape_unenclosed_field_none():
    # duckdb does not escape unenclosed fields, so NONE is only valid value
    _, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/data/'
    FILE_FORMAT = (TYPE='CSV' ESCAPE_UNENCLOSED_FIELD='NONE')
    """)

    assert params.file_format == ReadCSV()


def test_params_csv_null_if_multiple():
    _, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/data/'
    FILE_FORMAT = (TYPE='CSV' NULL_IF=('NULL', 'null'))
    """)

    # Snowflake's default EMPTY_FIELD_AS_NULL is TRUE, so null_if contains "" in addition to specified values
    assert params.file_format == ReadCSV(null_if=["", "NULL", "null"])


def test_params_csv_empty_field_as_null_false():
    _, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/data/'
    FILE_FORMAT = (TYPE='CSV' EMPTY_FIELD_AS_NULL=FALSE)
    """)

    assert params.file_format == ReadCSV(null_if=["\\N"])


def test_params_on_error_quoted():
    _, params = parse("""
    COPY INTO table1
    FROM 's3://mybucket/data/'
    ON_ERROR = 'ABORT_STATEMENT'
    """)

    assert params.on_error == "ABORT_STATEMENT"


def test__strip_json_extract():
    sql = 'SELECT $1:"A"::integer, $1:"B"::integer FROM @stage1'

    assert (
        sqlglot.parse_one(
            sql,
            read="snowflake",
        )
        .transform(_strip_json_extract)
        .sql()
        # TODO: quoted????
        == "SELECT CAST(A AS INT), CAST(B AS INT) FROM @stage1"
    )

    # after all our transforms sql becomes
    sql = "SELECT CAST((JSON_EXTRACT_PATH_TEXT($1, 'A')) AS BIGINT), CAST((JSON_EXTRACT_PATH_TEXT($1, 'B')) AS BIGINT) FROM @stage1"

    assert (
        sqlglot.parse_one(
            sql,
            read="snowflake",
        )
        .transform(_strip_json_extract)
        .sql()
        == "SELECT CAST((A) AS BIGINT), CAST((B) AS BIGINT) FROM @stage1"
    )


def test_copy_into_skips_loaded_internal_file_after_db_path_reopen(tmp_path: Path) -> None:
    db_path = tmp_path / "db"
    db_path.mkdir()
    csv_file = tmp_path / "data.csv"
    csv_file.write_text("1,2\n")

    with (
        fakesnow.patch(db_path=db_path),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE target (a INT, b INT)")
        cur.execute(f"PUT 'file://{csv_file}' @%target AUTO_COMPRESS=FALSE")
        cur.execute("COPY INTO target FROM @%target")
        assert cur.fetchall()[0][0] == "data.csv"

    with (
        fakesnow.patch(db_path=db_path),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute(f"PUT 'file://{csv_file}' @%target AUTO_COMPRESS=FALSE")
        cur.execute("COPY INTO target FROM @%target")
        assert cur.fetchall() == [("Copy executed with 0 files processed.",)]
        cur.execute("SELECT COUNT(*) FROM target")
        assert cur.fetchone() == (1,)


@pytest.mark.parametrize(
    "option_sql",
    [
        "PURGE = NULL",
        "FORCE = NULL",
        "PURGE = 'TRUE'",
        "FORCE = 0",
    ],
)
def test_copy_into_rejects_invalid_bool_option_literals(
    cur: snowflake.connector.cursor.SnowflakeCursor, option_sql: str
) -> None:
    cur.execute("CREATE TABLE t_bad_opt (a INT, b INT)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_info:
        cur.execute(f"COPY INTO t_bad_opt FROM @%t_bad_opt {option_sql}")
    assert (exc_info.value.errno, exc_info.value.sqlstate) == (1008, "22023")


def test_copy_into_numbered_bool_option_binds(tmp_path: Path) -> None:
    csv_file = tmp_path / "data.csv"
    csv_file.write_text("1,2\n")
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="numeric") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE t_num (a INT, b INT)")
        cur.execute(f"PUT 'file://{csv_file}' @%t_num AUTO_COMPRESS=FALSE")
        cur.execute("COPY INTO t_num FROM @%t_num FORCE = :2 PURGE = :1", [False, True])
        cur.execute("COPY INTO t_num FROM @%t_num FORCE = :2 PURGE = :1", [False, True])
        assert cur.execute("SELECT COUNT(*) FROM t_num").fetchone() == (2,)
        assert [r[0] for r in cur.execute("LIST @%t_num").fetchall()] == ["data.csv"]
        for bad, expected_type in (
            (None, "text"),
            (0, "fixed"),
            (1.5, "real"),
            ("TRUE", "text"),
        ):
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_info:
                cur.execute("COPY INTO t_num FROM @%t_num FORCE = :1", [bad])
            assert exc_info.value.errno == 1038
            assert exc_info.value.sqlstate == "22023"
            assert f"parameter '1' of type [{expected_type}]" in (exc_info.value.msg or "")


def test_copy_into_numbered_binds_with_subquery_and_option(tmp_path: Path) -> None:
    pq_file = tmp_path / "data.parquet"
    pd.DataFrame({"a": [7]}).to_parquet(pq_file)
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="numeric") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE t_sub (a INT, b INT)")
        cur.execute(f"PUT 'file://{pq_file}' @%t_sub AUTO_COMPRESS=FALSE")
        cur.execute(
            "COPY INTO t_sub FROM (SELECT $1:a, :2 FROM @%t_sub) FILE_FORMAT=(TYPE='PARQUET') PURGE = :1",
            [False, 99],
        )
        assert cur.execute("SELECT * FROM t_sub").fetchall() == [(7, 99)]
        assert [r[0] for r in cur.execute("LIST @%t_sub").fetchall()] == ["data.parquet"]


def test_copy_into_out_of_bounds_numbered_bind_errors() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="numeric") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE t_oob (a INT)")
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_info:
            cur.execute("COPY INTO t_oob FROM @%t_oob FORCE = :2", [False])
        assert exc_info.value.errno == 2049
        assert exc_info.value.sqlstate == "42601"


def captured_inserts(mock_log_sql: MagicMock) -> list[str]:
    """
    Return the captured SQL inserts from mock_log_sql.
    """
    return [
        call[0][0]
        for call in mock_log_sql.call_args_list
        # filter out create stage inserts
        if call[0][0].startswith("INSERT INTO") and "_fs_stages" not in call[0][0]
    ]


def test_copy_into_transform_honors_time_output_format(
    cur: snowflake.connector.cursor.SnowflakeCursor, tmp_path: Path
) -> None:
    path = tmp_path / "times.parquet"
    pd.DataFrame({"t": ["12:00:00.123456789"]}).to_parquet(path)
    cur.execute("CREATE TABLE t_copy_tof (s VARCHAR)")
    cur.execute(f"PUT 'file://{path}' @%t_copy_tof AUTO_COMPRESS=FALSE")
    cur.execute(
        "COPY INTO t_copy_tof FROM (SELECT CAST(CAST($1:t AS TIME) AS VARCHAR) FROM @%t_copy_tof) FILE_FORMAT=(TYPE='PARQUET')"
    )
    assert cur.execute("SELECT s FROM t_copy_tof").fetchall() == [("12:00:00",)]


def create_table(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("CREATE TABLE schema1.table1 (a INT, b INT)")


def upload_file(s3_client: S3Client, data: str | bytes, bucket: str | None = None, key: str = "foo.csv") -> str:
    if not bucket:
        bucket = str(uuid.uuid4())
    s3_client.create_bucket(Bucket=bucket)
    s3_client.put_object(Bucket=bucket, Key=key, Body=data)
    return bucket


def parse(sql: str) -> tuple[exp.Copy, CopyParams]:
    expr = sqlglot.parse_one(sql, read="snowflake")
    assert isinstance(expr, exp.Copy)
    cparams = _params(expr, ParamBinder(expr, None))
    return expr, cparams
