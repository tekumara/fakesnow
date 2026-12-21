# ruff: noqa: E501
from __future__ import annotations

import datetime

import pytest
import snowflake.connector


# TODO: Also consider nondeterministic config for throwing errors when multiple source criteria match a target row
# https://docs.snowflake.com/en/sql-reference/sql/merge#nondeterministic-results-for-update-and-delete
def test_merge(conn: snowflake.connector.SnowflakeConnection):
    *_, dcur = conn.execute_string(
        """
        CREATE OR REPLACE TABLE t1 (
            t1Key INT PRIMARY KEY,
            val VARCHAR(50),
            status VARCHAR(20)
        );

        CREATE OR REPLACE TABLE t2 (
            t2Key INT PRIMARY KEY,
            newVal VARCHAR(50),
            newStatus VARCHAR(20),
            isNewStatus INT,
            marked INT
        );

        INSERT INTO t1 (t1Key, val, status) VALUES
        (1, 'Old Value 1', 'Old Status 1'),
        (2, 'Old Value 2', 'Old Status 2'),
        (3, 'Old Value 3', 'Old Status 3'),
        (4, 'Old Value 4', 'Old Status 4');

        INSERT INTO t2 (t2Key, newVal, newStatus, isNewStatus, marked) VALUES
        (1, 'New Value 1', 'New Status 1', 1, 0),  -- Case: WHEN MATCHED AND t2.isNewStatus = 1 THEN UPDATE
        (2, 'New Value 2', 'New Status 2', 0, 1),  -- Case: WHEN MATCHED AND t2.marked = 1 THEN DELETE
        (3, 'New Value 3', 'New Status 3', 0, 0),  -- Case: WHEN MATCHED THEN UPDATE
        (5, 'New Value 5', 'New Status 5', 0, 0);  -- Case: WHEN NOT MATCHED THEN INSERT

        MERGE INTO t1 USING t2 ON t1.t1Key = t2.t2Key
            WHEN MATCHED AND t2.marked = 1 THEN DELETE
            WHEN MATCHED AND t2.isNewStatus = 1 THEN UPDATE SET val = t2.newVal, status = t2.newStatus
            WHEN MATCHED THEN UPDATE SET val = t2.newVal
            WHEN NOT MATCHED THEN INSERT (t1Key, val, status) VALUES (t2.t2Key, t2.newVal, t2.newStatus);
        """,
        cursor_class=snowflake.connector.cursor.DictCursor,
    )

    assert dcur.fetchall() == [{"number of rows inserted": 1, "number of rows updated": 2, "number of rows deleted": 1}]

    dcur.execute("select * from t1 order by t1key")
    res = dcur.fetchall()
    assert res == [
        {"T1KEY": 1, "VAL": "New Value 1", "STATUS": "New Status 1"},
        {"T1KEY": 3, "VAL": "New Value 3", "STATUS": "Old Status 3"},
        {"T1KEY": 4, "VAL": "Old Value 4", "STATUS": "Old Status 4"},
        {"T1KEY": 5, "VAL": "New Value 5", "STATUS": "New Status 5"},
    ]


def test_merge_not_matched_condition(conn: snowflake.connector.SnowflakeConnection):
    *_, dcur = conn.execute_string(
        """
        CREATE OR REPLACE TABLE t1 (
            t1Key INT PRIMARY KEY,
            val VARCHAR(50),
            status VARCHAR(20)
        );

        CREATE OR REPLACE TABLE t2 (
            t2Key INT PRIMARY KEY,
            newVal VARCHAR(50),
            newStatus VARCHAR(20),
            insertable INT
        );

        INSERT INTO t1 (t1Key, val, status) VALUES
        (1, 'Old Value 1', 'Old Status 1');

        INSERT INTO t2 (t2Key, newVal, newStatus, insertable) VALUES
        (1, 'New Value 1', 'New Status 1', 0),  -- Case: nothing matches
        (2, 'New Value 2', 'New Status 2', 1),  -- Case: WHEN NOT MATCHED AND t2.insertable = 1 THEN INSERT
        (3, 'New Value 3', 'New Status 3', 0);  -- Case: nothing matches

        MERGE INTO t1 USING t2 ON t1.t1Key = t2.t2Key
            WHEN NOT MATCHED AND t2.insertable = 1 THEN INSERT (t1Key, val, status) VALUES (t2.t2Key, t2.newVal, t2.newStatus);
        """,
        cursor_class=snowflake.connector.cursor.DictCursor,
    )

    assert dcur.fetchall() == [{"number of rows inserted": 1}]

    dcur.execute("select * from t1 order by t1key")
    res = dcur.fetchall()
    assert res == [
        {"T1KEY": 1, "VAL": "Old Value 1", "STATUS": "Old Status 1"},
        {"T1KEY": 2, "VAL": "New Value 2", "STATUS": "New Status 2"},
    ]


def test_merge_join_complex(conn: snowflake.connector.SnowflakeConnection):
    *_, dcur = conn.execute_string(
        """
        CREATE OR REPLACE TABLE t1 (
            id INT,
            name VARCHAR(50),
            status VARCHAR(20)
        );

        CREATE OR REPLACE TABLE t2 (
            id INT,
            name VARCHAR(50),
            status VARCHAR(20)
        );

        INSERT INTO t1 VALUES
        (1, 'Apple', 'old'),
        (1, 'Banana', 'keep');

        INSERT INTO t2 VALUES
        (1, 'Apple', 'older'),
        (2, 'Kiwi', 'insert me');

        MERGE INTO t1 USING t2 ON t1.id = t2.id AND t1.name = t2.name
            WHEN MATCHED AND t1.status = 'old' THEN DELETE
            WHEN NOT MATCHED THEN INSERT VALUES (t2.id, t2.name, 'new');
        """,
        cursor_class=snowflake.connector.cursor.DictCursor,
    )

    assert dcur.fetchall() == [{"number of rows inserted": 1, "number of rows deleted": 1}]

    dcur.execute("select * from t1 order by id")
    res = dcur.fetchall()
    assert res == [{"ID": 1, "NAME": "Banana", "STATUS": "keep"}, {"ID": 2, "NAME": "Kiwi", "STATUS": "new"}]


def test_merge_join_function(conn: snowflake.connector.SnowflakeConnection):
    *_, dcur = conn.execute_string(
        """
        CREATE OR REPLACE TABLE t1 (
            id INT,
            name VARCHAR(50),
            status VARCHAR(20)
        );

        CREATE OR REPLACE TABLE t2 (
            id INT,
            name VARCHAR(50),
            status VARCHAR(20)
        );

        INSERT INTO t1 VALUES
        (1, NULL, 'old'),
        (1, 'Banana', 'keep');

        INSERT INTO t2 VALUES
        (1, NULL, 'older'),
        (2, 'Kiwi', 'insert me');

        MERGE INTO t1 USING t2 ON t1.id = t2.id AND equal_null(t1.name, t2.name)
            WHEN MATCHED AND t1.status = 'old' THEN DELETE
            WHEN NOT MATCHED THEN INSERT VALUES (t2.id, t2.name, 'new');
        """,
        cursor_class=snowflake.connector.cursor.DictCursor,
    )

    assert dcur.fetchall() == [{"number of rows inserted": 1, "number of rows deleted": 1}]

    dcur.execute("select * from t1 order by id")
    res = dcur.fetchall()
    assert res == [{"ID": 1, "NAME": "Banana", "STATUS": "keep"}, {"ID": 2, "NAME": "Kiwi", "STATUS": "new"}]


def test_merge_with_source_subquery(conn: snowflake.connector.SnowflakeConnection):
    *_, dcur = conn.execute_string(
        """
        CREATE OR REPLACE TABLE LINE (
            ID INT PRIMARY KEY,
            BATCH_NUMBER INT,
            ACTIVE_STATUS INT,
            END_DATE DATE
        );

        CREATE OR REPLACE TABLE HEADER (
            ID INT PRIMARY KEY,
            BATCH_NUMBER INT,
            ACTIVE_STATUS INT
        );

        INSERT INTO LINE (ID, BATCH_NUMBER, ACTIVE_STATUS, END_DATE) VALUES
        (1, 1, 1, DATE '2001-01-01'),
        (2, 2, 2, DATE '2002-02-02');

        INSERT INTO HEADER (ID, BATCH_NUMBER, ACTIVE_STATUS) VALUES
        (2, 2, 1),  -- Case: match
        (3, 3, NULL);  -- Case: no match

        MERGE INTO LINE tgt USING (
            SELECT BATCH_NUMBER, ID, ACTIVE_STATUS FROM HEADER WHERE ACTIVE_STATUS = 1
        ) src
        ON tgt.BATCH_NUMBER = src.BATCH_NUMBER AND tgt.ID = src.ID
        AND tgt.ID = src.ID
        WHEN MATCHED THEN UPDATE
            SET tgt.ACTIVE_STATUS = src.ACTIVE_STATUS, tgt.END_DATE = NULL;
        """,
        cursor_class=snowflake.connector.cursor.DictCursor,
    )

    assert dcur.fetchall() == [{"number of rows updated": 1}]

    dcur.execute("select * from line order by id")
    res = dcur.fetchall()
    assert res == [
        {"ID": 1, "BATCH_NUMBER": 1, "ACTIVE_STATUS": 1, "END_DATE": datetime.date(2001, 1, 1)},
        {"ID": 2, "BATCH_NUMBER": 2, "ACTIVE_STATUS": 1, "END_DATE": None},
    ]


@pytest.mark.parametrize("source_alias", ["src", '"source rows"'])
def test_merge_matched_only_with_aliased_source(
    cur: snowflake.connector.cursor.SnowflakeCursor, source_alias: str
) -> None:
    cur.execute("CREATE OR REPLACE TABLE merge_target (id INT, value VARCHAR)")
    cur.execute("CREATE OR REPLACE TABLE merge_source (id INT, value VARCHAR)")
    cur.execute("INSERT INTO merge_target VALUES (1, 'old'), (2, 'unchanged')")
    cur.execute("INSERT INTO merge_source VALUES (1, 'updated'), (3, 'unmatched')")

    cur.execute(f"""
        MERGE INTO merge_target AS tgt USING merge_source AS {source_alias}
        ON tgt.id = {source_alias}.id
        WHEN MATCHED THEN UPDATE SET tgt.value = {source_alias}.value
    """)
    assert cur.fetchall() == [(1,)]

    cur.execute("SELECT id, value FROM merge_target ORDER BY id")
    assert cur.fetchall() == [(1, "updated"), (2, "unchanged")]


def test_merge_insert_values_bare_columns(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    # dbt generates the bare form, eg: INSERT ("ID", "VALUE") VALUES ("ID", "VALUE")
    cur.execute("CREATE OR REPLACE TABLE merge_target (id INT, value VARCHAR)")
    cur.execute("CREATE OR REPLACE TABLE merge_source (id INT, value VARCHAR)")
    cur.execute("INSERT INTO merge_target VALUES (1, 'old'), (2, 'unchanged')")
    cur.execute("INSERT INTO merge_source VALUES (1, 'updated'), (3, 'new')")

    cur.execute("""
        MERGE INTO merge_target AS dest USING merge_source AS src ON src.id = dest.id
        WHEN NOT MATCHED THEN INSERT ("ID", "VALUE") VALUES ("ID", "VALUE")
    """)
    assert cur.fetchall() == [(1,)]

    cur.execute("SELECT id, value FROM merge_target ORDER BY id")
    assert cur.fetchall() == [(1, "old"), (2, "unchanged"), (3, "new")]


def test_merge_with_bind_params(_fakesnow: None) -> None:
    # a MERGE is split into several statements, and only the one reading the source rows keeps
    # the placeholders. binding the params to all of them fails with a count mismatch.
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create or replace table t (id int, name varchar)")
        cur.execute("insert into t values (1, 'old')")

        merge = """
            MERGE INTO t tgt USING (SELECT ? AS id, ? AS name) src ON tgt.id = src.id
            WHEN MATCHED THEN UPDATE SET tgt.name = src.name
            WHEN NOT MATCHED THEN INSERT (id, name) VALUES (src.id, src.name)
            """

        cur.execute(merge, (1, "updated"))
        assert cur.fetchall() == [(0, 1)]

        cur.execute(merge, (2, "inserted"))
        assert cur.fetchall() == [(1, 0)]

        cur.execute("select id, name from t order by id")
        assert cur.fetchall() == [(1, "updated"), (2, "inserted")]


def test_merge_with_values_source(_fakesnow: None) -> None:
    # a values list carries its name in an alias, like a subquery, rather than in .this
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create or replace table t (id int, name varchar)")
        cur.execute("insert into t values (1, 'old')")

        merge = """
            MERGE INTO t tgt USING (VALUES (?, ?)) src (id, name) ON tgt.id = src.id
            WHEN MATCHED THEN UPDATE SET tgt.name = src.name
            WHEN NOT MATCHED THEN INSERT (id, name) VALUES (src.id, src.name)
            """

        cur.execute(merge, (1, "updated"))
        assert cur.fetchall() == [(0, 1)]

        cur.execute(merge, (2, "inserted"))
        assert cur.fetchall() == [(1, 0)]

        cur.execute("select id, name from t order by id")
        assert cur.fetchall() == [(1, "updated"), (2, "inserted")]


def test_merge_delete_lowercase(conn: snowflake.connector.SnowflakeConnection):
    # sql is case insensitive, and sqlglot keeps the case of the DELETE token, so the whens
    # can't be matched case sensitively
    with conn.cursor() as cur:
        cur.execute("create or replace table t (id int, v int)")
        cur.execute("insert into t values (1, 10), (2, 20)")

        cur.execute("merge into t using (select 1 as id) s on t.id = s.id when matched then delete")
        assert cur.fetchall() == [(1,)]

        cur.execute("select id from t order by id")
        assert cur.fetchall() == [(2,)]


def test_merge_rowcount(conn: snowflake.connector.SnowflakeConnection):
    # snowflake reports the rows affected across all the merge operations, not the single row
    # the counts are returned in
    with conn.cursor() as cur:

        def reset() -> None:
            cur.execute("create or replace table t (id int, v int)")
            cur.execute("insert into t values (1, 10), (2, 20)")

        matched_and_not = """
            merge into t using (select 1 as id, 99 as v union all select 3, 30) s on t.id = s.id
            when matched then update set t.v = s.v
            when not matched then insert values (s.id, s.v)
            """

        reset()
        cur.execute(matched_and_not)
        assert cur.fetchall() == [(1, 1)]
        assert cur.rowcount == 2

        reset()
        cur.execute("merge into t using (select 1 as id) s on t.id = s.id when matched then delete")
        assert cur.fetchall() == [(1,)]
        assert cur.rowcount == 1

        reset()
        cur.execute("""
            merge into t using (select 1 as id, 99 as v union all select 3, 30) s on t.id = s.id
            when matched and s.v > 50 then update set t.v = s.v
            when matched then delete
            when not matched then insert values (s.id, s.v)
            """)
        assert cur.fetchall() == [(1, 1, 0)]
        assert cur.rowcount == 2


def test_merge_no_rows_affected_returns_integer_counts(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE OR REPLACE TABLE t1 (id INT, name VARCHAR)")
    dcur.execute("CREATE OR REPLACE TABLE s1 (id INT, name VARCHAR)")
    dcur.execute("INSERT INTO s1 VALUES (1, 'a')")

    merge = """
        MERGE INTO t1 USING s1 ON t1.id = s1.id
        WHEN MATCHED AND t1.name IS DISTINCT FROM s1.name THEN UPDATE SET name = s1.name
        WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s1.id, s1.name)
    """
    dcur.execute(merge)
    assert dcur.fetchall() == [{"number of rows inserted": 1, "number of rows updated": 0}]

    # rerun: no clause affects any row, but the counts are integers, never NULL
    dcur.execute(merge)
    assert dcur.fetchall() == [{"number of rows inserted": 0, "number of rows updated": 0}]
    assert dcur.rowcount == 0


def test_merge_qualified_update_and_insert_columns(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE OR REPLACE TABLE t (id INT, val VARCHAR)")
    cur.execute("INSERT INTO t VALUES (1, 'old')")

    cur.execute("""
        MERGE INTO db1.schema1.t USING (SELECT 1 AS id, 'new' AS val UNION ALL SELECT 2, 'ins') s
        ON db1.schema1.t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.val = s.val
        WHEN NOT MATCHED THEN INSERT (t.id, t.val) VALUES (s.id, s.val)
    """)
    assert cur.fetchall() == [(1, 1)]
    cur.execute("SELECT id, val FROM t ORDER BY id")
    assert cur.fetchall() == [(1, "new"), (2, "ins")]


@pytest.mark.parametrize(
    "clause",
    [
        "WHEN MATCHED THEN UPDATE SET schema1.t.val = s.val",
        "WHEN NOT MATCHED THEN INSERT (schema1.t.id, schema1.t.val) VALUES (s.id, s.val)",
    ],
)
def test_merge_rejects_multi_part_qualified_target_columns(
    cur: snowflake.connector.cursor.SnowflakeCursor, clause: str
) -> None:
    cur.execute("CREATE OR REPLACE TABLE t (id INT, val VARCHAR)")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(
            f"MERGE INTO db1.schema1.t USING (SELECT 1 AS id, 'new' AS val) s ON db1.schema1.t.id = s.id {clause}"
        )
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")


def test_merge_single_op_with_merge_action_column(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE OR REPLACE TABLE t (id INT, merge_action VARCHAR)")
    cur.execute("INSERT INTO t VALUES (1, 'keep')")

    cur.execute("""
        MERGE INTO t USING (SELECT 1 AS id, 'updated' AS ma) s ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.merge_action = s.ma
    """)
    assert cur.fetchall() == [(1,)]
    cur.execute("SELECT id, merge_action FROM t")
    assert cur.fetchall() == [(1, "updated")]
