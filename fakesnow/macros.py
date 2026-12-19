from fakesnow.expr import sql_decode

# emulate the Snowflake FLATTEN function for ARRAYs and OBJECTTs
# see https://docs.snowflake.com/en/sql-reference/functions/flatten.html
FS_FLATTEN = """
CREATE OR REPLACE MACRO _fs_global.main._fs_flatten(input) AS TABLE
    SELECT
        -- SEQ: hash of input gives same value for all rows from same input, close enough to Snowflake's SEQ
        hash(TO_JSON(input))::UBIGINT AS SEQ,
        e.k AS KEY,
        COALESCE(e.k, '[' || (row_number() OVER () - 1) || ']') AS PATH,
        CASE WHEN e.k IS NOT NULL THEN NULL ELSE (row_number() OVER () - 1)::BIGINT END AS INDEX,
        e.v AS VALUE,
        TO_JSON(input) AS THIS
    FROM (
        SELECT UNNEST(
            CASE WHEN json_type(TO_JSON(input)) = 'OBJECT'
                 THEN list_transform(
                    json_keys(TO_JSON(input)),
                    lambda x: struct_pack(k := x, v := CAST(TO_JSON(input) -> x AS JSON))
                 )
                 ELSE list_transform(
                    CAST(TO_JSON(input) AS JSON[]),
                    lambda x: struct_pack(k := NULL::VARCHAR, v := x)
                 )
            END, recursive := true
        )
    ) AS e(k, v);
"""

# use json_group_object instead of json_object because it allows filtering pairs before construction
# see https://github.com/duckdb/duckdb/issues/19357
FS_OBJECT_CONSTRUCT = """
CREATE OR REPLACE MACRO _fs_global.main._fs_object_construct(keys, vals, keep_nulls) AS (
    WITH kv AS (
        SELECT
            key,
            list_extract(vals, idx) AS value
        FROM UNNEST(keys) WITH ORDINALITY AS u(key, idx)
        ORDER BY idx
    )
    SELECT COALESCE(json_group_object(key, value), '{}'::JSON) AS obj
    FROM kv
    WHERE key IS NOT NULL AND (keep_nulls OR value IS NOT NULL)
);
"""

FS_OBJECT_CONSTRUCT_STAR = f"""
CREATE OR REPLACE MACRO _fs_global.main._fs_object_construct_star(row_value) AS (
    SELECT COALESCE(json_group_object({sql_decode("key")}, value::JSON), '{{}}'::JSON)
    FROM (
        UNPIVOT (
            SELECT TO_JSON(COLUMNS(*))
            FROM (SELECT UNNEST(row_value))
        ) ON COLUMNS(*)::VARCHAR
        INTO NAME key VALUE value
    )
);
"""

FS_TO_TIMESTAMP = """
CREATE OR REPLACE MACRO _fs_global.main._fs_to_timestamp(val, scale) AS (
    CASE
        WHEN try_cast(val AS BIGINT) IS NOT NULL
            THEN
                CASE
                    WHEN scale = 0 THEN cast(to_timestamp(val::BIGINT) as TIMESTAMP)
                    WHEN scale = 3 THEN cast(to_timestamp(val::BIGINT / 1000) as TIMESTAMP)
                    WHEN scale = 6 THEN cast(to_timestamp(val::BIGINT / 1000000) as TIMESTAMP)
                    WHEN scale = 9 THEN cast(to_timestamp(val::BIGINT / 1000000000) as TIMESTAMP)
                    ELSE NULL
                END
        ELSE CAST(val AS TIMESTAMP)
    END
);
"""


# the UTC offset of a time zone at an instant, as Snowflake's TZH:TZM (sep = ':') or TZHTZM (sep = '')
# format it, eg: -05:00, +0530, or Z for UTC (zero offset). timezone(zone, ts) is the instant's wall-clock time in zone.
FS_TZ_OFFSET = """
CREATE OR REPLACE MACRO _fs_global.main._fs_tz_offset(ts, zone, sep) AS (
    SELECT CASE
        WHEN m = 0 THEN 'Z'
        ELSE printf('%s%02d%s%02d', CASE WHEN m < 0 THEN '-' ELSE '+' END, abs(m) // 60, sep, abs(m) % 60)
    END
    FROM (SELECT date_diff('minute', timezone('UTC', ts), timezone(zone, ts)) AS m)
);
"""


FS_HAVERSINE = """
CREATE OR REPLACE MACRO _fs_global.main._fs_haversine(lat1, lon1, lat2, lon2) AS (
    2 * 6371 * ASIN(SQRT(
        POWER(SIN(RADIANS(lat2 - lat1) / 2), 2) +
        COS(RADIANS(lat1)) * COS(RADIANS(lat2)) * POWER(SIN(RADIANS(lon2 - lon1) / 2), 2)
    ))
);
"""

# cast date_trunc's result back to DATE when its input is a DATE, because Snowflake returns the input's type but
# DuckDB returns a TIMESTAMP. the input's type selects the overload when the query is bound, so this works for
# columns too. Each overload references the input only once, so volatile expressions are evaluated once.
FS_DATE_TRUNC = """
CREATE OR REPLACE MACRO _fs_global.main._fs_date_trunc(part, input DATE) AS CAST(date_trunc(part, input) AS DATE),
    (part, input) AS date_trunc(part, input);
"""

# Snowflake implicitly casts VARCHAR and VARIANT arguments in numeric aggregates (SUM, AVG, etc.).
# Overload on VARCHAR so numeric inputs (including DECIMAL) keep their exact type and precision.
# DuckDB binds JSON/VARIANT to the VARCHAR overload as JSON text (e.g. '"123"' or 'true'),
# so fall back to TRY_CAST(TRY_CAST(input AS JSON) AS DOUBLE) when direct casting fails.
FS_TO_NUMERIC = """
CREATE OR REPLACE MACRO _fs_global.main._fs_to_numeric(input VARCHAR) AS
    COALESCE(TRY_CAST(input AS DOUBLE), TRY_CAST(TRY_CAST(input AS JSON) AS DOUBLE)),
    (input) AS input;
"""


def fs_global_creation_sql() -> str:
    return "\n".join(
        [
            FS_DATE_TRUNC,
            FS_FLATTEN,
            FS_HAVERSINE,
            FS_OBJECT_CONSTRUCT,
            FS_OBJECT_CONSTRUCT_STAR,
            FS_TO_NUMERIC,
            FS_TO_TIMESTAMP,
            FS_TZ_OFFSET,
        ]
    )
