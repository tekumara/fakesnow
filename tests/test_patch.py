from unittest.mock import MagicMock

import pytest
import snowflake.connector
import snowflake.connector.pandas_tools
from snowflake.connector import connect
from snowflake.connector.pandas_tools import write_pandas

import fakesnow


def test_patch_nop_regexes():
    with fakesnow.patch(nop_regexes=["^CALL.*"]), snowflake.connector.connect() as conn, conn.cursor() as cur:
        cur.execute("call this_procedure_does_not_exist('foo', 'bar);")
        assert cur.fetchall() == [("Statement executed successfully.",)]


def test_patch_nop_regexes_execute_string() -> None:
    with fakesnow.patch(nop_regexes=["^CALL.*"]), snowflake.connector.connect() as conn:
        cursors = list(conn.execute_string("call this_procedure_does_not_exist('foo', 'bar);"))
        assert len(cursors) == 1
        assert cursors[0].fetchall() == [("Statement executed successfully.",)]


def test_patch_nop_regexes_rejects_multiple_statements() -> None:
    with (
        fakesnow.patch(nop_regexes=["^SELECT"]),
        snowflake.connector.connect() as conn,
        conn.cursor() as cur,
        pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo,
    ):
        cur.execute("select 1; select 2")

    assert excinfo.value.errno == 8
    assert excinfo.value.sqlstate == "0A000"


def test_patch_invalid_extra_target_cleans_up() -> None:
    with pytest.raises(ModuleNotFoundError):  # noqa: SIM117
        with fakesnow.patch(extra_targets="nonexistent_module_xyz.connect"):
            pass

    assert not isinstance(snowflake.connector.connect, MagicMock)
    assert not isinstance(snowflake.connector.pandas_tools.write_pandas, MagicMock)


def test_patch_snowflake_connector_connect(_fakesnow_no_auto_create: None) -> None:
    assert isinstance(snowflake.connector.connect, MagicMock), "snowflake.connector.connect is not mocked"


def test_patch_snowflake_connector_pandas_tools_write_pandas(_fakesnow_no_auto_create: None) -> None:
    assert isinstance(snowflake.connector.pandas_tools.write_pandas, MagicMock), (
        "snowflake.connector.pandas_tools.write_pandas is not mocked"
    )


def test_patch_this_modules_connect() -> None:
    with fakesnow.patch(f"{__name__}.connect"):
        assert isinstance(connect, MagicMock), "connect is not mocked"


def test_patch_this_modules_write_pandas() -> None:
    with fakesnow.patch(f"{__name__}.write_pandas"):
        assert isinstance(write_pandas, MagicMock), "write_pandas is not mocked"


def test_patch_other_unloaded_module() -> None:
    with fakesnow.patch("tests.patch_other.connect"):
        import tests.patch_other

        assert isinstance(tests.patch_other.connect, MagicMock), "tests.patch_other.connect is not mocked"


def test_cannot_patch_twice(_fakesnow_no_auto_create: None) -> None:
    # _fakesnow is the first patch

    with pytest.raises(AssertionError) as excinfo:  # noqa: SIM117
        # second patch will fail
        with fakesnow.patch():
            pass

    assert "Snowflake connector is already patched" in str(excinfo.value)
