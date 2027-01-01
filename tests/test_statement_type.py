import pytest
import sqlglot
from sqlglot import Expr

from fakesnow.dialect import statement_type_of
from fakesnow.types import StatementType


def parse(s: str) -> Expr:
    return sqlglot.parse_one(s, read="snowflake")


def type_id(s: str) -> StatementType:
    return statement_type_of(parse(s))


def test_statement_type_id_select() -> None:
    assert type_id("select * from customers") == StatementType.SELECT
    assert type_id("with c as (select 1) select * from c") == StatementType.SELECT


def test_statement_type_id_dml() -> None:
    assert type_id("insert into customers values (1)") == StatementType.INSERT
    assert type_id("update customers set id = 1") == StatementType.UPDATE
    assert type_id("delete from customers") == StatementType.DELETE
    assert type_id("merge into t1 using t2 on t1.id = t2.id when matched then update set t1.id = 1") == (
        StatementType.MERGE
    )
    assert type_id("insert all into t1 values (1) into t2 values (2) select 1") == StatementType.MULTI_INSERT
    assert type_id("copy into customers from @stage1") == StatementType.COPY


def test_statement_type_id_ddl() -> None:
    assert type_id("create table customers (id int)") == StatementType.DDL
    assert type_id("create or replace view v as select 1") == StatementType.DDL
    assert type_id("create schema foobar") == StatementType.DDL
    assert type_id("drop table customers") == StatementType.DDL
    assert type_id("drop stage stg") == StatementType.DDL
    assert type_id("alter table customers add column name varchar") == StatementType.DDL
    assert type_id("truncate table customers") == StatementType.DDL


@pytest.mark.parametrize(
    "sql",
    [
        "use role foobar",
        "use database foobar",
        "use schema foobar",
        "use warehouse foobar",
    ],
)
def test_statement_type_id_use(sql: str) -> None:
    assert type_id(sql) == StatementType.USE


def test_statement_type_id_scl() -> None:
    assert type_id("show tables") == StatementType.SHOW
    assert type_id("describe table customers") == StatementType.DESCRIBE


def test_statement_type_id_tcl() -> None:
    assert type_id("begin") == StatementType.TCL
    assert type_id("commit") == StatementType.TCL
    assert type_id("rollback") == StatementType.TCL


def test_statement_type_id_unknown() -> None:
    assert type_id("put file:///tmp/customers.csv @stage1") == StatementType.UNKNOWN
