from string import Template

# emulate the Snowflake FLATTEN function for ARRAYs and OBJECTTs
# see https://docs.snowflake.com/en/sql-reference/functions/flatten.html
FS_FLATTEN = Template(
    """
CREATE OR REPLACE MACRO ${catalog}._fs_flatten(input) AS TABLE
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
    ) AS e(k, v)
    """
)

# use json_group_object instead of json_object because it allows filtering pairs before construction
# see https://github.com/duckdb/duckdb/issues/19357
FS_OBJECT_CONSTRUCT = Template(
    """
CREATE OR REPLACE MACRO ${catalog}._fs_object_construct(keys, vals, keep_nulls) AS (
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
)

FS_OBJECT_CONSTRUCT_STAR = Template(
    """
CREATE OR REPLACE MACRO ${catalog}._fs_object_construct_star(row_value) AS (
    SELECT COALESCE(json_group_object(key, value::JSON), '{}'::JSON)
    FROM (
        UNPIVOT (
            SELECT TO_JSON(COLUMNS(*))
            FROM (SELECT UNNEST(row_value))
        ) ON COLUMNS(*)::VARCHAR
        INTO NAME key VALUE value
    )
);
"""
)

FS_TO_TIMESTAMP = Template(
    """
CREATE OR REPLACE MACRO ${catalog}._fs_to_timestamp(val, scale) AS (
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
)


# the UTC offset of a time zone at an instant, as Snowflake's TZH:TZM (sep = ':') or TZHTZM (sep = '')
# format it, eg: -05:00 or +0530. timezone(zone, ts) is the instant's wall-clock time in zone.
FS_TZ_OFFSET = Template(
    """
CREATE OR REPLACE MACRO ${catalog}._fs_tz_offset(ts, zone, sep) AS (
    CASE WHEN timezone(zone, ts::TIMESTAMPTZ) < timezone('UTC', ts::TIMESTAMPTZ) THEN '-' ELSE '+' END
    || strftime(
        TIMESTAMP '2000-01-01'
            + (greatest(timezone(zone, ts::TIMESTAMPTZ), timezone('UTC', ts::TIMESTAMPTZ))
               - least(timezone(zone, ts::TIMESTAMPTZ), timezone('UTC', ts::TIMESTAMPTZ))),
        '%H' || sep || '%M'
    )
);
"""
)


FS_HAVERSINE = Template(
    """
CREATE OR REPLACE MACRO ${catalog}._fs_haversine(lat1, lon1, lat2, lon2) AS (
    2 * 6371 * ASIN(SQRT(
        POWER(SIN(RADIANS(lat2 - lat1) / 2), 2) +
        COS(RADIANS(lat1)) * COS(RADIANS(lat2)) * POWER(SIN(RADIANS(lon2 - lon1) / 2), 2)
    ))
);
"""
)


def creation_sql(catalog: str) -> str:
    return f"""
        {FS_FLATTEN.substitute(catalog=catalog)};
        {FS_HAVERSINE.substitute(catalog=catalog)};
        {FS_OBJECT_CONSTRUCT.substitute(catalog=catalog)};
        {FS_OBJECT_CONSTRUCT_STAR.substitute(catalog=catalog)};
        {FS_TO_TIMESTAMP.substitute(catalog=catalog)};
        {FS_TZ_OFFSET.substitute(catalog=catalog)};
    """
