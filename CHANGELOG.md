<!-- markdownlint-disable MD012 MD024 -->

# Changelog

## [0.15.2](https://github.com/tekumara/fakesnow/compare/v0.15.1...v0.15.2) (2027-01-01)


### Features

* honor session TIME_OUTPUT_FORMAT on CAST(TIME AS VARCHAR) ([f05feea](https://github.com/tekumara/fakesnow/commit/f05feea84e326654b23648f987ad213d8751f2ac))
* list hybrid table keys in SHOW INDEXES and report is_hybrid ([#573](https://github.com/tekumara/fakesnow/issues/573)) ([7eb1619](https://github.com/tekumara/fakesnow/commit/7eb161995e55cf4b5aa34c4c9a3d5a1e39b4c955))
* lower TIME uniformly to TIME_NS with temporal arithmetic and lateral-alias dispatch ([0ee79d0](https://github.com/tekumara/fakesnow/commit/0ee79d0cba2b94c3c6a194edab2839f5385f3896))
* persist ColumnMeta per database and propagate temporal scale and column lengths ([7d1cbc3](https://github.com/tekumara/fakesnow/commit/7d1cbc3eac01fe071433173016f5900884500ac9))
* propagate VARCHAR and BINARY lengths in SELECT result metadata ([5ec2b4b](https://github.com/tekumara/fakesnow/commit/5ec2b4b1d22e444d2c7ab91907425a94d8b7cfb9))
* support DROP STAGE [IF EXISTS] ([#589](https://github.com/tekumara/fakesnow/issues/589)) ([1522ad1](https://github.com/tekumara/fakesnow/commit/1522ad17874f068862582ce0a5de59a840ce7ba4))
* support length parameter on BINARY and VARBINARY types ([#550](https://github.com/tekumara/fakesnow/issues/550)) ([59cc752](https://github.com/tekumara/fakesnow/commit/59cc75239dc01dbe635ed88534093925bb337bc6))
* support positional $1, $2 references in COPY INTO CSV transformations ([42fca61](https://github.com/tekumara/fakesnow/commit/42fca61d7c9c223f02c3c8848df992fe61c348bc))
* support qualified INFORMATION_SCHEMA column references ([#580](https://github.com/tekumara/fakesnow/issues/580)) ([6f2740f](https://github.com/tekumara/fakesnow/commit/6f2740f5ae5d31b6c149d0cfbf8d45f2ce5033f2))


### Bug Fixes

* accept a bound float rank in APPROX_PERCENTILE ([#579](https://github.com/tekumara/fakesnow/issues/579)) ([ae27417](https://github.com/tekumara/fakesnow/commit/ae274177ca72a545ee3886017b5b07c3a2dad99d))
* accept non-text operands in LIKE and ILIKE ([#582](https://github.com/tekumara/fakesnow/issues/582)) ([f12eb17](https://github.com/tekumara/fakesnow/commit/f12eb17aaea41d0ef5990aaee8075f0cc28fb1c0))
* accept NUMBER and FLOAT arguments in LEFT, RIGHT, SUBSTRING and bitwise functions ([#581](https://github.com/tekumara/fakesnow/issues/581)) ([fdd7c55](https://github.com/tekumara/fakesnow/commit/fdd7c5595ebc842cf0e6b354c5683b75c2d9d3d1))
* align temporal, bind, and COPY INTO behavior with live Snowflake ([92c160e](https://github.com/tekumara/fakesnow/commit/92c160ec7ee4ba935f77403eca5755e90f9a8f82))
* don't mistake pivoted or case-folded CTEs for tables ([#583](https://github.com/tekumara/fakesnow/issues/583)) ([78b8328](https://github.com/tekumara/fakesnow/commit/78b832840c5b9729c8501fd168de4c30844744b8))
* enforce temporal scale on casts, defaults, and DML via time_bucket ([49e31f8](https://github.com/tekumara/fakesnow/commit/49e31f8880605a2882f57a3faf2125f40a87adc6))
* report IF [NOT] EXISTS table status and raise 001998 on table/view mismatch ([#567](https://github.com/tekumara/fakesnow/issues/567)) ([ea4cbe6](https://github.com/tekumara/fakesnow/commit/ea4cbe65e35a417ec922d990248f84f66a8c4571))
* resolve qualified sequences in NEXTVAL ([#584](https://github.com/tekumara/fakesnow/issues/584)) ([31c8a9a](https://github.com/tekumara/fakesnow/commit/31c8a9a38ccaf54af37820e0eb011c2ef293df87))
* split CSV files on the comma delimiter in COPY INTO ([#588](https://github.com/tekumara/fakesnow/issues/588)) ([c33b909](https://github.com/tekumara/fakesnow/commit/c33b909c08fc15e09335115f28e63624cef164f7))


### Performance Improvements

* fast-path DML scale checks and plan inference via ColumnMetaIndex ([6ebde9b](https://github.com/tekumara/fakesnow/commit/6ebde9b2ddf86d3e119ec26b103ff3cfc19b96ae))


### Chores

* resolve pytest, connector 5.x, and pandas warnings ([57a16b1](https://github.com/tekumara/fakesnow/commit/57a16b10f60a35850ca4746f3e7bfcc31b5e88d6))


### Code Refactoring

* audit branch tests and align Snowflake error codes ([d4ba573](https://github.com/tekumara/fakesnow/commit/d4ba5731bbdaf3c6f9b8c15dc86671e2a41a8af6))
* replace pre-existing helper and SQL-snapshot tests with boundary proof ([46123ee](https://github.com/tekumara/fakesnow/commit/46123ee17fbaafa6aface12c5aff09971f15aaca))
* unify column-extension length metadata and CTAS cast extraction ([1579970](https://github.com/tekumara/fakesnow/commit/157997051ed8cb8a1fe2279c5e5daa959367dcf4))

## [0.15.1](https://github.com/tekumara/fakesnow/compare/v0.15.0...v0.15.1) (2026-12-28)


### Features

* support cursor iteration, query polling, and bytearray binary values in fakesnow.patch() ([#569](https://github.com/tekumara/fakesnow/issues/569)) ([bbfb8a8](https://github.com/tekumara/fakesnow/commit/bbfb8a896f5e94186c1823b70b3def65ef91792a))
* support JSON arrays in ARRAY_DISTINCT, ARRAY_SORT, and ARRAY_TO_STRING ([#564](https://github.com/tekumara/fakesnow/issues/564)) ([317624b](https://github.com/tekumara/fakesnow/commit/317624be87c447975928b008b27380e8ee413d0f))


### Bug Fixes

* preserve column types when adding multiple columns to a temporary table ([#568](https://github.com/tekumara/fakesnow/issues/568)) ([cbcf688](https://github.com/tekumara/fakesnow/commit/cbcf6887544b83156bcaee30d27eaa3f182c3f96))
* preserve table alias and joins when resolving IDENTIFIER() ([4869237](https://github.com/tekumara/fakesnow/commit/4869237e446b2a3c1550427c647c725515783cab))
* preserve TIME and TIMESTAMP precision and handle all Arrow temporal units ([#551](https://github.com/tekumara/fakesnow/issues/551)) ([a5a8fa6](https://github.com/tekumara/fakesnow/commit/a5a8fa675caa5639dae2f57e49158f7703788c4c))
* support 38-digit integer values and return scale-0 decimals as int ([#570](https://github.com/tekumara/fakesnow/issues/570)) ([dd7a2b0](https://github.com/tekumara/fakesnow/commit/dd7a2b0b7af1c7c1451104a5d965af3a4ed1ef15))

## [0.15.0](https://github.com/tekumara/fakesnow/compare/v0.14.2...v0.15.0) (2026-12-24)


### ci

* release 0.15.0 ([6f1e58d](https://github.com/tekumara/fakesnow/commit/6f1e58deac3eb976a6576a8bd9a6b4ee0e51a766))


### Features

* bind LIKE and LIMIT parameters in SHOW statements ([85d0dd4](https://github.com/tekumara/fakesnow/commit/85d0dd476e8bbd3fe40556a9fbbfd67fd55b22ea))
* enforce Snowflake 255-character object name length limit ([#552](https://github.com/tekumara/fakesnow/issues/552)) ([ae488d3](https://github.com/tekumara/fakesnow/commit/ae488d33f29947cc0d91f36ed3e15148c26da317))
* preserve TIMESTAMP_LTZ type metadata via bound plan inference ([0d65979](https://github.com/tekumara/fakesnow/commit/0d65979189acdb92685cfe5fe77d206e1f163646))
* support OUTER and PATH arguments in FLATTEN ([#556](https://github.com/tekumara/fakesnow/issues/556)) ([4047454](https://github.com/tekumara/fakesnow/commit/4047454a517a9803dcc768fc73298ad3c0ea6534))
* support SHOW SCHEMAS IN &lt;db&gt; without DATABASE keyword ([180333f](https://github.com/tekumara/fakesnow/commit/180333f0b0d617eab78803ee2b31538ad01c73f7))
* support string literal stage references in COPY INTO transformations ([#557](https://github.com/tekumara/fakesnow/issues/557)) ([cc2ba4c](https://github.com/tekumara/fakesnow/commit/cc2ba4cebd86a77828253aec9b0ce4f0f18968cc))
* translate DuckDB unknown timezone errors to Snowflake 100094 ([7245ee4](https://github.com/tekumara/fakesnow/commit/7245ee4c7236858be6934e6c5d233b3adbd80279))


### Bug Fixes

* allow ALTER TABLE ... RENAME TO of a temporary view ([#561](https://github.com/tekumara/fakesnow/issues/561)) ([bff9d4c](https://github.com/tekumara/fakesnow/commit/bff9d4c67a3b1db5b0421ea3eee3e46d1d45feb6))
* apply LIKE and LIMIT bindings in SHOW SCHEMAS and SHOW DATABASES ([b3fb9be](https://github.com/tekumara/fakesnow/commit/b3fb9bedc32cda56e510220c5fd4bb67e65e13f7))
* auto-scale epoch timestamp strings and preserve 2-arg CONVERT_TIMEZONE semantics ([044461c](https://github.com/tekumara/fakesnow/commit/044461ca9c45d15b061f3474b759b063240f5e1e))
* bind numeric placeholders by explicit index in SHOW statements ([7148995](https://github.com/tekumara/fakesnow/commit/714899567db5e46f0e8a84fa352811cd51d2fa9c))
* clear previous result and update metadata on cursor.describe() ([46b3550](https://github.com/tekumara/fakesnow/commit/46b3550b24043366d9d51da291f5e10145d81941))
* do not cache internal DESCRIBE results in results_cache ([68d9599](https://github.com/tekumara/fakesnow/commit/68d95998dde5349f675f7f31ae89b2053db87bcd))
* do not commit active transaction on ALTER TABLE CLUSTER BY ([df49da1](https://github.com/tekumara/fakesnow/commit/df49da132e4fc257d2e742302a6be7bb331385b9))
* enforce identifier length limit on CREATE TAG and JOIN USING ([fdf8379](https://github.com/tekumara/fakesnow/commit/fdf83790446044158cd5ae3db8f8a102b9edfe86))
* handle StrToTime, CONVERT_TIMEZONE, TRY_TO_TIMESTAMP, and DDL edge cases for TZ inference ([87a1225](https://github.com/tekumara/fakesnow/commit/87a122579f5bcde088d63cd6f8fa33159745dfda))
* keep numeric VARIANT inputs on numeric path in _fs_to_timestamptz ([d0173ce](https://github.com/tekumara/fakesnow/commit/d0173ce1b85080d9874bf228796dee63793311f9))
* keep the side and characters in LTRIM, RTRIM and TRIM ([#558](https://github.com/tekumara/fakesnow/issues/558)) ([14cac82](https://github.com/tekumara/fakesnow/commit/14cac82d6bc4f1214c17dc1ae6aa2ac922c0b6c0))
* preserve statement type for parseable nop_regexes matches ([c797b4e](https://github.com/tekumara/fakesnow/commit/c797b4e16ff4f796dfb226c7275cd17d3da2949b))
* read a single quote in a CSV file format's NULL_IF, FIELD_DELIMITER or FIELD_OPTIONALLY_ENCLOSED_BY ([#562](https://github.com/tekumara/fakesnow/issues/562)) ([6b6c04a](https://github.com/tekumara/fakesnow/commit/6b6c04a455c65d524c18b91c92c9eedff5cceb09))
* reject boolean VARIANT inputs in _fs_to_timestamptz ([39a565b](https://github.com/tekumara/fakesnow/commit/39a565b31c9b8781a4db71378cf8fc15c5511127))
* reject IN TABLE and multipart scopes in SHOW SCHEMAS ([91c49e5](https://github.com/tekumara/fakesnow/commit/91c49e51fc40afb464cd51b6c98a56f9902ad5f6))
* reject multi-part qualified target columns in MERGE ([739f9ab](https://github.com/tekumara/fakesnow/commit/739f9ab9a6a06e145c8d9dfdba21e269775c1177))
* reject multi-statement SQL even when matching nop_regexes ([a4f444f](https://github.com/tekumara/fakesnow/commit/a4f444fc85c2969d29ae4240f6b88d95d973a4cf))
* reject non-plain RESULT_SCAN queries instead of returning wrong schema ([040e424](https://github.com/tekumara/fakesnow/commit/040e42411a2085ea214a4a4e78ad9555f3fd8ab6))
* return errno 904 for missing sequence in NEXTVAL ([bdcf8c1](https://github.com/tekumara/fakesnow/commit/bdcf8c10454f8866a1a1124a203e448cb7b3211b))
* return errno 904 for single-part IDENTIFIER() over 255 chars ([a1a658a](https://github.com/tekumara/fakesnow/commit/a1a658a287efc45cbf0f965e16c4b7f538b9c2f7))
* return upload instructions for HTTP array-bound PUT ([35dc95e](https://github.com/tekumara/fakesnow/commit/35dc95efc52656edc63daf770ad06bfea01d732d))
* return uppercase INFORMATION_SCHEMA sorted first in SHOW SCHEMAS ([2b69122](https://github.com/tekumara/fakesnow/commit/2b691226c0c14aa981863e3f01a904607026d000))
* route SQL API and execute_string through Session.execute ([22fd587](https://github.com/tekumara/fakesnow/commit/22fd587a002554c22ab4366ecb4fae39b7254616))
* use bucket-relative keys for internal stage load history ([3a53962](https://github.com/tekumara/fakesnow/commit/3a539625db7e47475f8578bb9925b93418c30fec))


### Performance Improvements

* encode quoted identifiers directly in identifier_sql without AST copy ([283f42a](https://github.com/tekumara/fakesnow/commit/283f42a6cf86bb30f74a090677a7e169bd0f3349))


### Code Refactoring

* default DuckDB TIMESTAMPTZ to TIMESTAMP_LTZ and simplify TZ taint inference ([0b0d6ae](https://github.com/tekumara/fakesnow/commit/0b0d6ae850cd35708dd93726f7975cc4a7e218bb))
* defer PUA identifier encoding to FakesnowDuckDB codegen ([029786d](https://github.com/tekumara/fakesnow/commit/029786dcc63c65f6effb8150f6a6f046321424c9))
* encapsulate TZ type recovery and unify ColumnMeta storage ([821a6f7](https://github.com/tekumara/fakesnow/commit/821a6f786f082c598374b960cb3053f6a007fa6c))
* move leaf SQL lowerings into FakesnowDuckDB.Generator ([d2a0c39](https://github.com/tekumara/fakesnow/commit/d2a0c39585cf2c048f25399e83f762bf005adbd3))
* move numeric_agg_implicit_cast into FakesnowDuckDB.Generator ([0178565](https://github.com/tekumara/fakesnow/commit/017856543485cb98c708f5f96385dbcf6b3feb0e))
* regroup lowering modules into names, temporal, and expand ([b429ecb](https://github.com/tekumara/fakesnow/commit/b429ecb29173fe367d977cb9545889041c47c87c))
* separate protocol adapters, planner, 4-pass lowering, and catalog ([#549](https://github.com/tekumara/fakesnow/issues/549)) ([d85ab54](https://github.com/tekumara/fakesnow/commit/d85ab549dd8e294cdaf9b13a3dca50bb16e58e61))
* simplify engine, catalog, planner, lowering, wire, and tests ([3de3af0](https://github.com/tekumara/fakesnow/commit/3de3af068164823f626fef6b3aa7cfc5e3924c3d))

## [0.14.2](https://github.com/tekumara/fakesnow/compare/v0.14.1...v0.14.2) (2026-12-19)


### Bug Fixes

* echo login session parameters in server responses ([#544](https://github.com/tekumara/fakesnow/issues/544)) ([beabd0b](https://github.com/tekumara/fakesnow/commit/beabd0b5f99229238632a407d95625028fb417aa))
* preserve DISTINCT and DECIMAL precision in numeric aggregates ([#546](https://github.com/tekumara/fakesnow/issues/546)) ([d2ba204](https://github.com/tekumara/fakesnow/commit/d2ba204089f9665e9e178cb98b4b7cc15cd0d16c))
* record constraints on standard tables without enforcing them ([#540](https://github.com/tekumara/fakesnow/issues/540)) ([60faa9d](https://github.com/tekumara/fakesnow/commit/60faa9d8b479cdc53bd6adbc195e2489b7ae1c62))
* reject unquoted names Snowflake reserves, such as QUALIFY and ORDER ([#482](https://github.com/tekumara/fakesnow/issues/482)) ([eddaf33](https://github.com/tekumara/fakesnow/commit/eddaf33c35ea3ec50ddc2e31ee28c48238889733))
* reject unquoted ROWS as an identifier or alias ([0d2eda5](https://github.com/tekumara/fakesnow/commit/0d2eda5223cb4ccf4446967bf6623fc98a089097))
* return column nullability in SHOW COLUMNS and table comments in SHOW TABLES ([#545](https://github.com/tekumara/fakesnow/issues/545)) ([532f688](https://github.com/tekumara/fakesnow/commit/532f688f0effc9c93ccb744683e2b8fcf640a6c6))


### Performance Improvements

* batch simple INSERT VALUES via Arrow in executemany ([#547](https://github.com/tekumara/fakesnow/issues/547)) ([bcbd2d2](https://github.com/tekumara/fakesnow/commit/bcbd2d293804cf3843c4cce6cc26c7970f2415a2))


### Chores

* **deps:** update sqlglot to 30.41.0 ([fcc07f7](https://github.com/tekumara/fakesnow/commit/fcc07f73535c1a5584626296a77bd040bb844af4))
* **deps:** upgrade pyarrow-stubs to 20.0.0.20261214 ([9ee0684](https://github.com/tekumara/fakesnow/commit/9ee0684027e5799f42a10c9c4b9deb2de7e06b9d))

## [0.14.1](https://github.com/tekumara/fakesnow/compare/v0.14.0...v0.14.1) (2026-12-15)


### Features

* add COPY INTO support for quoted parquet fields ([#536](https://github.com/tekumara/fakesnow/issues/536)) ([ab2a305](https://github.com/tekumara/fakesnow/commit/ab2a3059341d345b0f0705661a2885f2ca322d53))
* filter SHOW SCHEMAS results by LIKE pattern ([#541](https://github.com/tekumara/fakesnow/issues/541)) ([cfe62ee](https://github.com/tekumara/fakesnow/commit/cfe62ee0e0c6be4faa34bf5b0155a717879b10cf))


### Bug Fixes

* escape quoted file format, schema and database names in file format SQL ([#527](https://github.com/tekumara/fakesnow/issues/527)) ([3ad4f34](https://github.com/tekumara/fakesnow/commit/3ad4f3431eb6ad4df58c96235c81c6e333a8f87b))
* escape quoted names and URLs in stage SQL ([#467](https://github.com/tekumara/fakesnow/issues/467)) ([80ae50c](https://github.com/tekumara/fakesnow/commit/80ae50c59531efb509be7cf4762c5ed1c1c763e3))
* format NaN floats as "NaN" in JSON results ([0d9d0cb](https://github.com/tekumara/fakesnow/commit/0d9d0cb04dd1d31142aed5f67cbdafe9e8e97e2a)), refs [#533](https://github.com/tekumara/fakesnow/issues/533)
* preserve duplicate column values in tuple cursor fetches ([#539](https://github.com/tekumara/fakesnow/issues/539)) ([a7fb8b9](https://github.com/tekumara/fakesnow/commit/a7fb8b9a706867051965b64a4366f77bdad3ed28))
* report constraint violations as Snowflake errors ([#537](https://github.com/tekumara/fakesnow/issues/537)) ([78fc8a4](https://github.com/tekumara/fakesnow/commit/78fc8a4b1637a0c3718fb6d4f81fb885013dee7a))
* resolve temporary tables and quoted names in write_pandas ([#468](https://github.com/tekumara/fakesnow/issues/468)) ([05092f3](https://github.com/tekumara/fakesnow/commit/05092f3023921cdd5a37e00d5db0f4bad3ef11d7))


### Chores

* **deps:** update sqlglot to 30.40.0 ([a80b8b4](https://github.com/tekumara/fakesnow/commit/a80b8b4dce7733708227ab2b9873d5a3c749ac29))
* remove obsolete Pyright ignore ([19512e5](https://github.com/tekumara/fakesnow/commit/19512e54815ac533344d23966aefe45895196c5a))


### Code Refactoring

* escape all DDL status messages via _status_sql helper ([af5c5ca](https://github.com/tekumara/fakesnow/commit/af5c5cae92ab4847044f67344c8c4bec1a865035))
* extract to_json_rows into fakesnow.json_rows ([d058403](https://github.com/tekumara/fakesnow/commit/d058403689532be3002ddfdb7f4dc730f4558e3e))

## [0.14.0](https://github.com/tekumara/fakesnow/compare/v0.13.2...v0.14.0) (2026-12-06)


### ⚠ BREAKING CHANGES

* auto-create PUBLIC schema and reset current schema like Snowflake

### Features

* enforce case-sensitive quoted identifiers ([#524](https://github.com/tekumara/fakesnow/issues/524)) ([2d88fc7](https://github.com/tekumara/fakesnow/commit/2d88fc7bf26a3ff9eed07081286e6c5dde6cc32a))
* **server:** support Arrow and JSON result format selection per client ([1b1bb1c](https://github.com/tekumara/fakesnow/commit/1b1bb1c6c08337c3bbe937411c658cff994ccb12))
* **server:** support Node.js connector which expects JSON results ([#519](https://github.com/tekumara/fakesnow/issues/519)) ([bdebe9b](https://github.com/tekumara/fakesnow/commit/bdebe9b1c869366c1d550df2cd015b49dcb3c581))
* support SHOW INDEXES and report keys in DESCRIBE TABLE ([#523](https://github.com/tekumara/fakesnow/issues/523)) ([c0bd175](https://github.com/tekumara/fakesnow/commit/c0bd1752612e9bae94f5f3b528658105ac08ae5b))


### Bug Fixes

* auto-create PUBLIC schema and reset current schema like Snowflake ([a785201](https://github.com/tekumara/fakesnow/commit/a7852016219306798a55b83c229a53d556efd3e0))
* DATE_TRUNC and TRUNC on a DATE return a DATE ([#471](https://github.com/tekumara/fakesnow/issues/471)) ([a1f4fed](https://github.com/tekumara/fakesnow/commit/a1f4fede9adc7e1b1321970bfbaf4b81fa2ab538))
* format the target zone's offset in TZH:TZM after CONVERT_TIMEZONE ([#521](https://github.com/tekumara/fakesnow/issues/521)) ([13bee98](https://github.com/tekumara/fakesnow/commit/13bee98e9cf13ee8cf91211c7b7d9e4c40822f2c))
* **server:** format JSON rowset booleans as 1/0 ([ea3b55c](https://github.com/tekumara/fakesnow/commit/ea3b55cedbd3cf9a667739977467cd2a109e4d5c))
* **server:** include default output format parameters in query responses ([1a97a92](https://github.com/tekumara/fakesnow/commit/1a97a92c9a51e6161c50380c3012e99ba44453f2))
* **server:** return JSON for describeOnly queries on Node.js sessions ([12d4a6c](https://github.com/tekumara/fakesnow/commit/12d4a6c463cd7c1797279db470d5f67110162187))


### Chores

* **deps-dev:** bump the pip group with 2 updates ([#517](https://github.com/tekumara/fakesnow/issues/517)) ([2f3da05](https://github.com/tekumara/fakesnow/commit/2f3da05b4ab7735128d18df1cfd688b2f30e3325))
* **deps:** update duckdb requirement from ~=2.0.0 to ~=2.0.1 ([#518](https://github.com/tekumara/fakesnow/issues/518)) ([88fbd5a](https://github.com/tekumara/fakesnow/commit/88fbd5a9ce1efea0a569b63df7beb756822d430a))


### Code Refactoring

* register all internal macros in _fs_global ([a1e5f20](https://github.com/tekumara/fakesnow/commit/a1e5f207a61cf51d3df28b839fb5a34e64da1db6))
* **server:** simplify query_result_response ([da76a4d](https://github.com/tekumara/fakesnow/commit/da76a4d502e51c69ffd840d41bb41182a2f617b6))

## [0.13.2](https://github.com/tekumara/fakesnow/compare/v0.13.1...v0.13.2) (2026-11-30)


### Features

* support ARRAY_CONSTRUCT_COMPACT as an argument to array functions ([#466](https://github.com/tekumara/fakesnow/issues/466)) ([e248918](https://github.com/tekumara/fakesnow/commit/e248918741c55721e4258cfc7e76c2cd57349d40))
* support bare columns in MERGE INSERT VALUES ([#515](https://github.com/tekumara/fakesnow/issues/515)) ([c9abf91](https://github.com/tekumara/fakesnow/commit/c9abf91efc097337f572115d5beaf20f12ec2b89))
* support schema-qualified temporary views ([#516](https://github.com/tekumara/fakesnow/issues/516)) ([34ec1d5](https://github.com/tekumara/fakesnow/commit/34ec1d59ad7e7258bf42092308cbb693454256b2))


### Bug Fixes

* convert aliased ARRAY_CONSTRUCT and list-returning array functions to JSON ([b295585](https://github.com/tekumara/fakesnow/commit/b2955857b81b6488f85c406afd1f1d145155368a))
* handle temporary view replacement, orphan pruning, and kind mismatches ([b2b1c7e](https://github.com/tekumara/fakesnow/commit/b2b1c7e3e2fa7bdfad5bd3f1637814bb6439ac26))

## [0.13.1](https://github.com/tekumara/fakesnow/compare/v0.13.0...v0.13.1) (2026-11-29)


### Features

* support schema-qualified temporary tables ([#510](https://github.com/tekumara/fakesnow/issues/510)) ([e55d1d6](https://github.com/tekumara/fakesnow/commit/e55d1d69a4152939fd57580c4956350da5ca2972))


### Bug Fixes

* align VARCHAR octet length and COPY INTO prefix skip with Snowflake ([864c7f2](https://github.com/tekumara/fakesnow/commit/864c7f2e84cd18d69e1a883a979e69a973d18d41))
* preserve aliased source columns in MERGE ([#511](https://github.com/tekumara/fakesnow/issues/511)) ([b5bf4dc](https://github.com/tekumara/fakesnow/commit/b5bf4dcbc127a9b21f4e6c924b79feaa66274924))


### Chores

* **deps:** update sqlglot to 30.35.0 ([20b7f94](https://github.com/tekumara/fakesnow/commit/20b7f94c8ba4435a9f0db0ac69782050c7169ec2))


### Code Refactoring

* decompose SessionCatalog and unify native table comments ([61e9b7e](https://github.com/tekumara/fakesnow/commit/61e9b7e956aa6472ca2de7828e834887b0764af6))
* promote TemporaryTableCatalog to unified SessionCatalog ([7c30b96](https://github.com/tekumara/fakesnow/commit/7c30b96d62c09079b863d83957f7c194a6d9e468))

## [0.13.0](https://github.com/tekumara/fakesnow/compare/v0.12.1...v0.13.0) (2026-11-25)


### ⚠ BREAKING CHANGES

* add back support for snowflake-connector-python 4.x

### Features

* add back support for snowflake-connector-python 4.x ([133d5e4](https://github.com/tekumara/fakesnow/commit/133d5e40d7717bad2812184054a042bfea76209b))
* support Snowflake SQL API v2 ([7bb09c4](https://github.com/tekumara/fakesnow/commit/7bb09c4cb33c4781003de3bbb6419d739489d341))
* support snowflake-connector-python 5.x ([#451](https://github.com/tekumara/fakesnow/issues/451)) ([aa0f544](https://github.com/tekumara/fakesnow/commit/aa0f54478d82d2a892b02d942a662386b4cccd36))


### Bug Fixes

* a statement that fails to compile no longer aborts the transaction ([#470](https://github.com/tekumara/fakesnow/issues/470)) ([b20fe7b](https://github.com/tekumara/fakesnow/commit/b20fe7bfd6972db2b77f2d481f16c489771b9509))
* align batched and pending query results ([1c09f60](https://github.com/tekumara/fakesnow/commit/1c09f60acb3a3100e842c3bf5791e5aa6b2abc07))
* align in-process metadata with connector 5 ([4425ade](https://github.com/tekumara/fakesnow/commit/4425ade8b391d41171c839ecbdded1a6956911d5))
* convert numeric and null server bindings ([168012c](https://github.com/tekumara/fakesnow/commit/168012c4caf364c7c0406f27d5de0765c59f56fe))
* include request ID in statement status URLs ([ab4a900](https://github.com/tekumara/fakesnow/commit/ab4a9001c34212d750c0d48b154174cd6f124fdc))
* parse casts after positional bindings ([3c06a6b](https://github.com/tekumara/fakesnow/commit/3c06a6bb989ac897b1faa0a4e37b2bbf20418b83))
* preserve metadata for cached query results ([9ef315e](https://github.com/tekumara/fakesnow/commit/9ef315e5f7422b04234b10f6c07aa140bd431d65))
* preserve staged filenames in connector 5 uploads ([ad662d0](https://github.com/tekumara/fakesnow/commit/ad662d0e00fbe723041808246937db0cdba497c5))
* replay SQL errors on statement retries ([64b7ff5](https://github.com/tekumara/fakesnow/commit/64b7ff5f61cde702a5b9db4f5cb05fcea7fb35e4))
* report missing positional bindings as compilation errors ([2c82294](https://github.com/tekumara/fakesnow/commit/2c82294aba646728ce1e31128e753c52cc448e4e))
* return raw error message from server query errors ([b2efcd5](https://github.com/tekumara/fakesnow/commit/b2efcd59b94c43cbc4f674e1cd2b741ef74518ba)), closes [#507](https://github.com/tekumara/fakesnow/issues/507)
* **server:** reject unsafe Go wildcard uploads ([f0caf67](https://github.com/tekumara/fakesnow/commit/f0caf6700573f8f49e48f94768350be548bd9ee0))
* **server:** return a NULL timestamp as NULL, not 1970-01-01 ([#465](https://github.com/tekumara/fakesnow/issues/465)) ([6d0c04c](https://github.com/tekumara/fakesnow/commit/6d0c04c92611cdf61c6318b87b498a943d2cfa0f))
* **server:** support Go and JDBC stage uploads ([b322b63](https://github.com/tekumara/fakesnow/commit/b322b635d1df5aa1e24cabda221248dd7d84a178))
* support connector 5 in server mode ([3f4168f](https://github.com/tekumara/fakesnow/commit/3f4168fea53e3f1b6853396df1b01b0fa73e646d))


### Performance Improvements

* avoid duckdb 2 extra arrow copy ([#503](https://github.com/tekumara/fakesnow/issues/503)) ([1a376bd](https://github.com/tekumara/fakesnow/commit/1a376bd03b285ed13eb4edac1a97c9df75c8066a))


### Chores

* **deps-dev:** bump the pip group across 1 directory with 5 updates ([#506](https://github.com/tekumara/fakesnow/issues/506)) ([90505e0](https://github.com/tekumara/fakesnow/commit/90505e08ac7f0a6ff32b859e530d2296c7864f3a))

## [0.12.1](https://github.com/tekumara/fakesnow/compare/v0.12.0...v0.12.1) (2026-10-25)


### Bug Fixes

* **server:** return results larger than one Arrow batch ([#457](https://github.com/tekumara/fakesnow/issues/457)) ([0d8d8aa](https://github.com/tekumara/fakesnow/commit/0d8d8aa2b7e0eb9e725d67fc106d7c5f66bf1226))


### Performance Improvements

* avoid repeated copies during transform ([#455](https://github.com/tekumara/fakesnow/issues/455)) ([daeb08f](https://github.com/tekumara/fakesnow/commit/daeb08fa1e705fd965ddda1f6c35c1e0a41d5d6c))

## [0.12.0](https://github.com/tekumara/fakesnow/compare/v0.11.22...v0.12.0) (2026-10-22)


### ⚠ BREAKING CHANGES

* require Python 3.11

### Features

* information_schema.schemata with Snowflake's columns ([#448](https://github.com/tekumara/fakesnow/issues/448)) ([1d99895](https://github.com/tekumara/fakesnow/commit/1d99895eecf0d1a8f702d70afd8bed9d81c1c080))


### Chores

* require Python 3.11 ([733f421](https://github.com/tekumara/fakesnow/commit/733f421dc04f407cb301798da25ab1e86906ac38))
* upgrade DuckDB to 2.0 ([3651d7c](https://github.com/tekumara/fakesnow/commit/3651d7c67bc29120622e975ba8fe89cad73f9171))

## [0.11.22](https://github.com/tekumara/fakesnow/compare/v0.11.21...v0.11.22) (2026-10-12)


### Features

* **server:** support session heartbeat endpoint ([#446](https://github.com/tekumara/fakesnow/issues/446)) ([d1a6027](https://github.com/tekumara/fakesnow/commit/d1a602795d6747721defdeb63ad1c23b6465abd4))

## [0.11.21](https://github.com/tekumara/fakesnow/compare/v0.11.20...v0.11.21) (2026-10-10)


### Bug Fixes

* return a result for BEGIN so the server can describe it ([#444](https://github.com/tekumara/fakesnow/issues/444)) ([27acf08](https://github.com/tekumara/fakesnow/commit/27acf082f304aa1422ff0a9c2dea57b36d71cdee))

## [0.11.20](https://github.com/tekumara/fakesnow/compare/v0.11.19...v0.11.20) (2026-10-03)


### Features

* support INSERT OVERWRITE ([#441](https://github.com/tekumara/fakesnow/issues/441)) ([0e3b8b3](https://github.com/tekumara/fakesnow/commit/0e3b8b35c2b36719f016dca58459ac25bb95d7b4))
* support JSON file format in COPY INTO ([#440](https://github.com/tekumara/fakesnow/issues/440)) ([f725d46](https://github.com/tekumara/fakesnow/commit/f725d46ceeb6b37325298937183c21030159b239))


### Bug Fixes

* align stage PUT, LIST and COPY INTO behaviour with Snowflake ([#442](https://github.com/tekumara/fakesnow/issues/442)) ([ea8994d](https://github.com/tekumara/fakesnow/commit/ea8994d7e938f9f9d112101de8e294df8e024b92))


### Chores

* **deps:** update sqlglot requirement from ~=30.17.0 to ~=30.20.0 ([#438](https://github.com/tekumara/fakesnow/issues/438)) ([59c81be](https://github.com/tekumara/fakesnow/commit/59c81bef9d4c364c775b86761ae2c40f2264e82f))

## [0.11.19](https://github.com/tekumara/fakesnow/compare/v0.11.18...v0.11.19) (2026-10-03)


### Features

* support named file formats and Snowflake CSV semantics in COPY INTO ([#423](https://github.com/tekumara/fakesnow/issues/423)) ([1dfe317](https://github.com/tekumara/fakesnow/commit/1dfe317a56d6e46ec6d07899575776c3d5b2f9c3))
* support table stages and staged file paths ([#424](https://github.com/tekumara/fakesnow/issues/424)) ([28b3933](https://github.com/tekumara/fakesnow/commit/28b3933847490645a2c2bc75822acc50ffc362ab))
* transfer PUT files over http in server mode ([#422](https://github.com/tekumara/fakesnow/issues/422)) ([ab59783](https://github.com/tekumara/fakesnow/commit/ab597833db6f5eb8e06dd4c1ccc7e1de5407bee8))


### Bug Fixes

* report only the CSV defaults handle_csv supports on CREATE FILE FORMAT ([8535d31](https://github.com/tekumara/fakesnow/commit/8535d3182042623ed26940f1a2573ba1497bd06c))


### Chores

* **deps-dev:** bump the pip group with 3 updates ([#436](https://github.com/tekumara/fakesnow/issues/436)) ([27e3cbe](https://github.com/tekumara/fakesnow/commit/27e3cbee5cbce3be36625cc3b972d874a09dd5a7))
* **deps:** update duckdb requirement from ~=1.5.5 to ~=1.5.6 ([#437](https://github.com/tekumara/fakesnow/issues/437)) ([5057214](https://github.com/tekumara/fakesnow/commit/5057214be9aff92306e65e5edbc8d17a00d62972))

## [0.11.18](https://github.com/tekumara/fakesnow/compare/v0.11.17...v0.11.18) (2026-09-22)


### Features

* support CREATE FILE FORMAT for named file formats ([#421](https://github.com/tekumara/fakesnow/issues/421)) ([e8012e3](https://github.com/tekumara/fakesnow/commit/e8012e39da96a91349b29e110c373e70c788dd17))
* support SHOW FILE FORMATS ([#431](https://github.com/tekumara/fakesnow/issues/431)) ([1f569a5](https://github.com/tekumara/fakesnow/commit/1f569a59e2cd682e064edfd1c67cff7281ba5bfc))
* support SHOW PARAMETERS with a basic set ([#426](https://github.com/tekumara/fakesnow/issues/426)) ([235ce2b](https://github.com/tekumara/fakesnow/commit/235ce2b0fe36c4433772c8e78a46ccf151808a1f))


### Bug Fixes

* PUT with an unquoted file url and honour AUTO_COMPRESS ([#428](https://github.com/tekumara/fakesnow/issues/428)) ([9974883](https://github.com/tekumara/fakesnow/commit/99748839b57c4055cc2445377492e81c0a0076f5))
* use of TIMESTAMP_LTZ with precision ([#427](https://github.com/tekumara/fakesnow/issues/427)) ([5e46cdb](https://github.com/tekumara/fakesnow/commit/5e46cdb3801c084f1f84b57eec266d61c89eade1))

## [0.11.17](https://github.com/tekumara/fakesnow/compare/v0.11.16...v0.11.17) (2026-09-18)


### Features

* report a server version from CURRENT_VERSION() and the login response ([#417](https://github.com/tekumara/fakesnow/issues/417)) ([57c35e3](https://github.com/tekumara/fakesnow/commit/57c35e39fc045dbca36fb8d58c8a3d69543484f2))
* support CREATE OR REPLACE STAGE and CREATE STAGE IF NOT EXISTS ([#419](https://github.com/tekumara/fakesnow/issues/419)) ([42753b2](https://github.com/tekumara/fakesnow/commit/42753b24cf35b7396336d17f82e5e9e4ae104930))
* support SHOW SEQUENCES ([#418](https://github.com/tekumara/fakesnow/issues/418)) ([1526138](https://github.com/tekumara/fakesnow/commit/15261384690dda08b3e8a9c463ff67a6da197757))
* support USE ROLE/WAREHOUSE as NOP instead of raising ([#415](https://github.com/tekumara/fakesnow/issues/415)) ([394bd01](https://github.com/tekumara/fakesnow/commit/394bd01d2cf5d95a8d47d28796fadec6dc98b191))


### Bug Fixes

* loading nested Parquet columns with MATCH_BY_COLUMN_NAME ([#429](https://github.com/tekumara/fakesnow/issues/429)) ([ccf1cee](https://github.com/tekumara/fakesnow/commit/ccf1ceeaa5268a57859df5263439735c787198f4))
* MERGE returns integer counts when no rows are affected ([#410](https://github.com/tekumara/fakesnow/issues/410)) ([755a29f](https://github.com/tekumara/fakesnow/commit/755a29f82331632bffa0b2fb70dacb48ec2b38bf))
* scope load history to the target table ([#411](https://github.com/tekumara/fakesnow/issues/411)) ([efd0ea2](https://github.com/tekumara/fakesnow/commit/efd0ea261d332df346005b9802c80f6757622c88))
* use schema after creation ([ae7c966](https://github.com/tekumara/fakesnow/commit/ae7c9664b86081eb396528cb23d2c7eaf5bbeea8))


### Chores

* **deps-dev:** bump the pip group with 5 updates ([#404](https://github.com/tekumara/fakesnow/issues/404)) ([31e6e81](https://github.com/tekumara/fakesnow/commit/31e6e81c4cad3b9adab28a3b1e93abcc376a4f43))
* **deps:** update sqlglot requirement from ~=30.15.0 to ~=30.17.0 ([#405](https://github.com/tekumara/fakesnow/issues/405)) ([945dc3b](https://github.com/tekumara/fakesnow/commit/945dc3baf33a94456a637ab5e147724de9250752))

## [0.11.16](https://github.com/tekumara/fakesnow/compare/v0.11.15...v0.11.16) (2026-08-31)


### Features

* support * as an argument to OBJECT_CONSTRUCT ([#395](https://github.com/tekumara/fakesnow/issues/395)) ([9b7e4d3](https://github.com/tekumara/fakesnow/commit/9b7e4d3bfbfadfb2c46ea481078c2532ab14d4b8))
* support more dtypes (more int widths, float, bool, category) in write_pandas auto_create_table ([#398](https://github.com/tekumara/fakesnow/issues/398)) ([11cb4e5](https://github.com/tekumara/fakesnow/commit/11cb4e5443db37fc81bb734522aa85b013d360cd))
* support timestamp and time dtypes in write_pandas auto_create_table under use_logical_type ([#401](https://github.com/tekumara/fakesnow/issues/401)) ([08b701c](https://github.com/tekumara/fakesnow/commit/08b701c273668e391c1e92be9b1b3fbfcda1b4fd))


### Bug Fixes

* report the rows affected by a MERGE as the total across its operations ([#402](https://github.com/tekumara/fakesnow/issues/402)) ([dff8018](https://github.com/tekumara/fakesnow/commit/dff801839fc601778ab71132ef10a94e972c2d4b))


### Chores

* bump dev venv to python 3.11 ([cf0b6d3](https://github.com/tekumara/fakesnow/commit/cf0b6d31b55c26d3e8ace08c080931e49f5c7378))

## [0.11.15](https://github.com/tekumara/fakesnow/compare/v0.11.14...v0.11.15) (2026-08-25)


### Bug Fixes

* describe DDL and MERGE without running them ([#392](https://github.com/tekumara/fakesnow/issues/392)) ([c9b4acc](https://github.com/tekumara/fakesnow/commit/c9b4acceabaaeb70b650c4e3ecbd103d768212f7))
* match the DELETE in a MERGE regardless of case ([#391](https://github.com/tekumara/fakesnow/issues/391)) ([2e1ea15](https://github.com/tekumara/fakesnow/commit/2e1ea15fbef36338128b94812be6d5c235a100e9))

## [0.11.14](https://github.com/tekumara/fakesnow/compare/v0.11.13...v0.11.14) (2026-08-22)


### Features

* support structured types (by treating as JSON without their element types) ([#390](https://github.com/tekumara/fakesnow/issues/390)) ([6083421](https://github.com/tekumara/fakesnow/commit/608342195bd63b3b8da58d4de4620cbd6a7a4f3a))


### Bug Fixes

* accept a space before a utc offset in timestamp literals ([#376](https://github.com/tekumara/fakesnow/issues/376)) ([14e15fc](https://github.com/tekumara/fakesnow/commit/14e15fc9b0a7aa5686d0a752147868636231a590)), closes [#372](https://github.com/tekumara/fakesnow/issues/372)
* describe statements without running them for describeOnly requests ([#384](https://github.com/tekumara/fakesnow/issues/384)) ([6961151](https://github.com/tekumara/fakesnow/commit/6961151d8daed0d0fc1dc5c9b63aa70b544088d3)), closes [#371](https://github.com/tekumara/fakesnow/issues/371)
* raise ProgrammingError for CREATE MACRO instead of creating it as a side effect ([#350](https://github.com/tekumara/fakesnow/issues/350)) ([0b9a651](https://github.com/tekumara/fakesnow/commit/0b9a651299a81d1225e31587be847b2ed357ea0f))
* support account-scoped SHOW KEYS ([d6c2071](https://github.com/tekumara/fakesnow/commit/d6c2071f256503bc2e02b46ac6d76458bed0166f)), closes [#373](https://github.com/tekumara/fakesnow/issues/373)
* support array bindings, ie: executemany over the server ([#383](https://github.com/tekumara/fakesnow/issues/383)) ([1992084](https://github.com/tekumara/fakesnow/commit/19920846f0fc4d81e7c7b17e04563f0d8c0ea7bd))
* support bind params and a values list source in MERGE ([#388](https://github.com/tekumara/fakesnow/issues/388)) ([720b390](https://github.com/tekumara/fakesnow/commit/720b390a7e0128d0571b198ecfb80d1ad7528cab))
* typed CTAS with aliased SELECT expression ([#386](https://github.com/tekumara/fakesnow/issues/386)) ([d827315](https://github.com/tekumara/fakesnow/commit/d82731507df2d1ce52eff4cc58306dc985d68197))

## [0.11.13](https://github.com/tekumara/fakesnow/compare/v0.11.12...v0.11.13) (2026-08-14)


### Bug Fixes

* honour overwrite in write_pandas ([#377](https://github.com/tekumara/fakesnow/issues/377)) ([9cdb23f](https://github.com/tekumara/fakesnow/commit/9cdb23fcbe5870421cdea3eb4d670ab858513328))
* match Snowflake USE statement type responses ([457080d](https://github.com/tekumara/fakesnow/commit/457080d6a97ec0775ffc043c14d5b8886116a2cf))
* support JDBC driver setTimestamp ([#375](https://github.com/tekumara/fakesnow/issues/375)) ([4f95d7b](https://github.com/tekumara/fakesnow/commit/4f95d7befa0d89230d5151c4087466364c559201))


### Chores

* **deps-dev:** update ruff requirement from ~=0.16.0 to ~=0.16.1 in the pip group ([#367](https://github.com/tekumara/fakesnow/issues/367)) ([232931b](https://github.com/tekumara/fakesnow/commit/232931bff96f09d50237431a3eef2719e25266c2))
* **deps:** update sqlglot requirement from ~=30.14.0 to ~=30.15.0 ([#368](https://github.com/tekumara/fakesnow/issues/368)) ([72b5426](https://github.com/tekumara/fakesnow/commit/72b54269699d0469cb1dfc8f297ccfe6ceb8147f))

## [0.11.12](https://github.com/tekumara/fakesnow/compare/v0.11.11...v0.11.12) (2026-08-09)


### Bug Fixes

* return statementTypeId so DML and DDL statements work when using the JDBC driver ([#365](https://github.com/tekumara/fakesnow/issues/365)) ([ce685db](https://github.com/tekumara/fakesnow/commit/ce685db56741b88c5346fda84cc8b31dd7e86472)), closes [#204](https://github.com/tekumara/fakesnow/issues/204)

## [0.11.11](https://github.com/tekumara/fakesnow/compare/v0.11.10...v0.11.11) (2026-07-17)


### Features

* support SHOW USER FUNCTIONS ([4423fe0](https://github.com/tekumara/fakesnow/commit/4423fe0b9cbf050dabdcdc1fd6fda4d5e40aa813)), closes [#359](https://github.com/tekumara/fakesnow/issues/359)


### Chores

* fix lints ([0873f25](https://github.com/tekumara/fakesnow/commit/0873f25c9e9409625719bd1b4706ab146c088617))

## [0.11.10](https://github.com/tekumara/fakesnow/compare/v0.11.9...v0.11.10) (2026-07-06)


### Features

* implement HAVERSINE function ([#348](https://github.com/tekumara/fakesnow/issues/348)) ([248aef6](https://github.com/tekumara/fakesnow/commit/248aef657a792cc3521dd977119107f07f6b22dd))


### Bug Fixes

* create macros for runtime-created databases ([#349](https://github.com/tekumara/fakesnow/issues/349)) ([24a8f8f](https://github.com/tekumara/fakesnow/commit/24a8f8f1e060368628922bea870aa1c5a65b0727))


### Chores

* replace deprecated DuckDB arrow fetch ([7455967](https://github.com/tekumara/fakesnow/commit/7455967dfa214cac7673c0e48b83797c23b1d053))
* support duckdb 1.5.4 ([ee65ea9](https://github.com/tekumara/fakesnow/commit/ee65ea90ee21d14496b9a7e3e634559c49f64efc))

## [0.11.9](https://github.com/tekumara/fakesnow/compare/v0.11.8...v0.11.9) (2026-06-13)


### Features

* publish linux/arm64 docker image ([24f1a57](https://github.com/tekumara/fakesnow/commit/24f1a57486837a49c3d63a76701b58d5aa92040f))

## [0.11.8](https://github.com/tekumara/fakesnow/compare/v0.11.7...v0.11.8) (2026-06-13)


### Features

* publish docker image ([#333](https://github.com/tekumara/fakesnow/issues/333)) ([d09ef30](https://github.com/tekumara/fakesnow/commit/d09ef3052c5faaa71e26a31d6b77373e6120fbbd))

## [0.11.7](https://github.com/tekumara/fakesnow/compare/v0.11.6...v0.11.7) (2026-06-02)


### Features

* Add named params support in server mode ([#334](https://github.com/tekumara/fakesnow/issues/334)) ([fbe2848](https://github.com/tekumara/fakesnow/commit/fbe28486b4871ac6c8c6a3cb9db1458e8d8c2641))


### Bug Fixes

* Handle join expressions in _missing_qualifiers ([#337](https://github.com/tekumara/fakesnow/issues/337)) ([910adaf](https://github.com/tekumara/fakesnow/commit/910adaf6f8fb9b8b44a6da7494c4dc413d5355a8))


### Chores

* **deps-dev:** bump the pip group with 6 updates ([#329](https://github.com/tekumara/fakesnow/issues/329)) ([639c41c](https://github.com/tekumara/fakesnow/commit/639c41c0ad4e5b53eec0548de6a5481044c515b7))
* **deps:** update duckdb requirement from ~=1.5.1 to ~=1.5.2 ([#330](https://github.com/tekumara/fakesnow/issues/330)) ([10dcbb6](https://github.com/tekumara/fakesnow/commit/10dcbb6156b4c9587564997831e224c368f423b2))

## [0.11.6](https://github.com/tekumara/fakesnow/compare/v0.11.5...v0.11.6) (2026-04-18)


### Bug Fixes

* allow fully-qualified tables in CTEs with there is no current database ([709c17f](https://github.com/tekumara/fakesnow/commit/709c17f44a36731ba4bf94cb1fd4ffed90af7380)), closes [#327](https://github.com/tekumara/fakesnow/issues/327)

## [0.11.5](https://github.com/tekumara/fakesnow/compare/v0.11.4...v0.11.5) (2026-04-11)


### Features

* implicit VARCHAR-to-numeric cast for aggregate functions ([#326](https://github.com/tekumara/fakesnow/issues/326)) ([3f47c30](https://github.com/tekumara/fakesnow/commit/3f47c30d01872e794185baa6a03daffc070889ed))


### Bug Fixes

* implicit VARCHAR-to-number cast matches snowflake column names ([5733c70](https://github.com/tekumara/fakesnow/commit/5733c7045e3e0f1fd43eed8efb8faa75d352bae3))


### Chores

* **deps-dev:** update snowflake-sqlalchemy requirement from ~=1.8.2 to ~=1.9.0 in the pip group across 1 directory ([#321](https://github.com/tekumara/fakesnow/issues/321)) ([b8f4ede](https://github.com/tekumara/fakesnow/commit/b8f4edeaa6e8f9667bf66ee81eba090480be4269))
* **deps:** update duckdb requirement from ~=1.4.1 to ~=1.5.1 ([#323](https://github.com/tekumara/fakesnow/issues/323)) ([e8f49a0](https://github.com/tekumara/fakesnow/commit/e8f49a0fe0a7bf04ee890fa544277d2913e5e194))
* **deps:** update sqlglot requirement from ~=29.0.1 to ~=30.2.0 ([#322](https://github.com/tekumara/fakesnow/issues/322)) ([3b434fa](https://github.com/tekumara/fakesnow/commit/3b434fabf80e739583b38c5106092b6b338be81b))

## [0.11.4](https://github.com/tekumara/fakesnow/compare/v0.11.3...v0.11.4) (2026-03-26)


### Features

* add object_agg transformation ([#315](https://github.com/tekumara/fakesnow/issues/315)) ([de8449b](https://github.com/tekumara/fakesnow/commit/de8449bb5df94c8f2dcdc73dad959b8f64f00d81))
* handle all Snowflake clustering statements as no-ops ([#318](https://github.com/tekumara/fakesnow/issues/318)) ([bcfa183](https://github.com/tekumara/fakesnow/commit/bcfa1830f73e99204082aba5c89b47ab1ecd21aa))
* support FLATTEN for JSON objects ([#317](https://github.com/tekumara/fakesnow/issues/317)) ([d7a0a3e](https://github.com/tekumara/fakesnow/commit/d7a0a3eb08745e923b155c463801b6047559d196))


### Chores

* **deps-dev:** bump the pip group with 2 updates ([#311](https://github.com/tekumara/fakesnow/issues/311)) ([021e082](https://github.com/tekumara/fakesnow/commit/021e08298e84dbd171b4d84aaa6a6ff62f0f3cf6))
* **deps:** update sqlglot requirement from ~=28.7.0 to ~=29.0.1 ([#312](https://github.com/tekumara/fakesnow/issues/312)) ([dccebd8](https://github.com/tekumara/fakesnow/commit/dccebd811b4f1ca254e10571e3857d9f61e24cf5))

## [0.11.3](https://github.com/tekumara/fakesnow/compare/v0.11.2...v0.11.3) (2026-02-25)


### Bug Fixes

* bracket access for object keys containing special characters (e.g. periods) ([#309](https://github.com/tekumara/fakesnow/issues/309)) ([a4d8f3f](https://github.com/tekumara/fakesnow/commit/a4d8f3f39b2bf7ecbd7cff7bf6d4ae0f2a5dd9c7))

## [0.11.2](https://github.com/tekumara/fakesnow/compare/v0.11.1...v0.11.2) (2026-02-14)


### Features

* COPY INTO with MATCH_BY_COLUMN_NAME ([#307](https://github.com/tekumara/fakesnow/issues/307)) ([7ee426c](https://github.com/tekumara/fakesnow/commit/7ee426cc978b3be1d21c804f89ab35a44eb3b4b2))
* **server:** provide option to set host address ([#304](https://github.com/tekumara/fakesnow/issues/304)) ([2b9097c](https://github.com/tekumara/fakesnow/commit/2b9097ce3ee319cec19708c072ea591d7eb8a965))


### Chores

* **deps-dev:** bump pyright from 1.1.407 to 1.1.408 in the pip group ([#305](https://github.com/tekumara/fakesnow/issues/305)) ([65f5381](https://github.com/tekumara/fakesnow/commit/65f53811165d96fd23b333db9813a01b9618671e))
* **deps:** update sqlglot requirement from ~=28.5.0 to ~=28.7.0 ([#306](https://github.com/tekumara/fakesnow/issues/306)) ([1c4c46c](https://github.com/tekumara/fakesnow/commit/1c4c46c502bba959f697e75f34585ec7a2747578))

## [0.11.1](https://github.com/tekumara/fakesnow/compare/v0.11.0...v0.11.1) (2026-01-07)


### Bug Fixes

* ArrowInvalid when returning timestamps ([de621c9](https://github.com/tekumara/fakesnow/commit/de621c97777f2dc7cedc56c79481b343b21b1900))
* do not propagate IF NOT EXISTS in ALTER TABLE to all columns ([967fab6](https://github.com/tekumara/fakesnow/commit/967fab6141ac722f970547a79c5fb252d053a133)), closes [#296](https://github.com/tekumara/fakesnow/issues/296)
* regex_substr when e parameter is used with no group_num ([785b61e](https://github.com/tekumara/fakesnow/commit/785b61e84749af7fed109b44adb174a41ea0df77)), closes [#289](https://github.com/tekumara/fakesnow/issues/289)
* treat hex strings as binary ([f907bbb](https://github.com/tekumara/fakesnow/commit/f907bbb3790bb1e66cf147214afc13fd91616ce5)), closes [#301](https://github.com/tekumara/fakesnow/issues/301)
* use 127.0.0.1 instead of localhost when connecting to server ([f0bdf0e](https://github.com/tekumara/fakesnow/commit/f0bdf0e17c99add019d26d2b5441897bfb052842)), closes [#300](https://github.com/tekumara/fakesnow/issues/300)


### Chores

* **deps-dev:** bump the pip group with 2 updates ([#298](https://github.com/tekumara/fakesnow/issues/298)) ([eab8957](https://github.com/tekumara/fakesnow/commit/eab895739de0810f4b359bd00100ce8e03ca5021))
* **deps:** update sqlglot requirement from ~=28.3.0 to ~=28.5.0 ([#302](https://github.com/tekumara/fakesnow/issues/302)) ([1083d19](https://github.com/tekumara/fakesnow/commit/1083d19a513f9bbc19e938f9f133c49179478d98))

## [0.11.0](https://github.com/tekumara/fakesnow/compare/v0.10.2...v0.11.0) (2025-12-15)


### ⚠ BREAKING CHANGES

* remove support for python 3.9 because its EOL

### Features

* support disabling autocommit ([4705108](https://github.com/tekumara/fakesnow/commit/4705108fccfe5da762e524b38f91850623432f8e)), closes [#280](https://github.com/tekumara/fakesnow/issues/280)


### Bug Fixes

* OBJECT_CONSTRUCT - drop null expressions ([085aa4d](https://github.com/tekumara/fakesnow/commit/085aa4dfdd5c1cb90a26a1872e2e5339dd23f8a3))


### Chores

* bump duckdb 1.4.1 ([73121bf](https://github.com/tekumara/fakesnow/commit/73121bf691e0dced10856fd93d27580163ada13c))
* bump sqlglot~=28.3.0 ([10fd18f](https://github.com/tekumara/fakesnow/commit/10fd18fbd97b9fd244ae7afbb5b1b6880dc09fc6))
* **deps-dev:** bump pyarrow-stubs from 20.0.0.20250928 to 20.0.0.20251107 in the pip group ([#278](https://github.com/tekumara/fakesnow/issues/278)) ([b4613de](https://github.com/tekumara/fakesnow/commit/b4613de2610a8959eb2cb887be363b465384d7a8))
* **deps-dev:** bump pyright from 1.1.404 to 1.1.406 ([#268](https://github.com/tekumara/fakesnow/issues/268)) ([c265221](https://github.com/tekumara/fakesnow/commit/c265221b14d236bd9224f6105bb031ce1a07ba72))
* **deps-dev:** bump pyright from 1.1.406 to 1.1.407 ([#274](https://github.com/tekumara/fakesnow/issues/274)) ([a382ec9](https://github.com/tekumara/fakesnow/commit/a382ec98b5436003a41fa9c6b564b16a660fa975))
* **deps-dev:** bump the pip group with 2 updates ([#275](https://github.com/tekumara/fakesnow/issues/275)) ([be6b599](https://github.com/tekumara/fakesnow/commit/be6b599b9342251925e625b7fe3132587254ba55))
* **deps-dev:** bump the pip group with 2 updates ([#287](https://github.com/tekumara/fakesnow/issues/287)) ([9bf2776](https://github.com/tekumara/fakesnow/commit/9bf277685d8f210669c85382550bd9f104464a47))
* **deps:** bump actions/cache from 4 to 5 ([#284](https://github.com/tekumara/fakesnow/issues/284)) ([68d9a97](https://github.com/tekumara/fakesnow/commit/68d9a97051247882cde371f1c10d900584918bd9))
* **deps:** bump actions/checkout from 4 to 6 ([#282](https://github.com/tekumara/fakesnow/issues/282)) ([d060d2a](https://github.com/tekumara/fakesnow/commit/d060d2abf10e88e8fb9bfaaf740201d62102947d))
* **deps:** bump actions/create-github-app-token from 1 to 2 ([#285](https://github.com/tekumara/fakesnow/issues/285)) ([f7d85d2](https://github.com/tekumara/fakesnow/commit/f7d85d28bec4ca025cdbfbdb649720b9162ed6c6))
* **deps:** bump actions/setup-python from 5 to 6 ([#286](https://github.com/tekumara/fakesnow/issues/286)) ([6ba1025](https://github.com/tekumara/fakesnow/commit/6ba10258d19b74afec16ba2dab2a0038c11b40d7))
* **deps:** bump astral-sh/setup-uv from 3 to 7 ([#283](https://github.com/tekumara/fakesnow/issues/283)) ([e24c5ef](https://github.com/tekumara/fakesnow/commit/e24c5efd4fa6a2749caebdde79eeaadb48fac7f9))
* **deps:** bump pyarrow-stubs from 20.0.0.20250825 to 20.0.0.20250928 ([#271](https://github.com/tekumara/fakesnow/issues/271)) ([50fd34f](https://github.com/tekumara/fakesnow/commit/50fd34f63086a77abb88916cd86e26a9ffbe0b96))
* **deps:** bump pyright from 1.1.404 to 1.1.405 ([#272](https://github.com/tekumara/fakesnow/issues/272)) ([a3eac9d](https://github.com/tekumara/fakesnow/commit/a3eac9dd2fcae31be9abbe0d5542345c3e74b72b))
* **deps:** update ruff requirement from ~=0.12.7 to ~=0.13.2 ([#273](https://github.com/tekumara/fakesnow/issues/273)) ([caacf93](https://github.com/tekumara/fakesnow/commit/caacf93ee07398ce279b42a98facc4e032fda869))
* **deps:** update sqlglot requirement from ~=27.12.0 to ~=27.20.0 ([#270](https://github.com/tekumara/fakesnow/issues/270)) ([073d0c3](https://github.com/tekumara/fakesnow/commit/073d0c31eb6ae803bb976fadfff718fa2b840c4e))
* **deps:** update sqlglot requirement from ~=27.20.0 to ~=27.29.0 ([#276](https://github.com/tekumara/fakesnow/issues/276)) ([f1472c6](https://github.com/tekumara/fakesnow/commit/f1472c6943b4907d44abd29078244f57c38ec81e))
* remove support for python 3.9 because its EOL ([45c7578](https://github.com/tekumara/fakesnow/commit/45c7578ce018312a0bdcb890fa446f8124ea77d8))

## [0.10.2](https://github.com/tekumara/fakesnow/compare/v0.10.1...v0.10.2) (2025-09-27)


### Bug Fixes

* MERGE support for expression in the join condition ([27e88ae](https://github.com/tekumara/fakesnow/commit/27e88ae9a4a2fe60dde8ae1a8888e72f81843d50)), closes [#266](https://github.com/tekumara/fakesnow/issues/266)
* MERGE when using alias on source table ([8798484](https://github.com/tekumara/fakesnow/commit/8798484cf680d801f9200f7f4707c6b9fc42e262)), closes [#265](https://github.com/tekumara/fakesnow/issues/265)

## [0.10.1](https://github.com/tekumara/fakesnow/compare/v0.10.0...v0.10.1) (2025-09-05)


### Features

* alter session QUOTED_IDENTIFIERS_IGNORE_CASE is no-op ([89b45a9](https://github.com/tekumara/fakesnow/commit/89b45a9d1e78a03d20e71730b8f865a18c14444b)), closes [#264](https://github.com/tekumara/fakesnow/issues/264)


### Chores

* **deps-dev:** bump pyright from 1.1.403 to 1.1.404 ([#262](https://github.com/tekumara/fakesnow/issues/262)) ([c726762](https://github.com/tekumara/fakesnow/commit/c7267627d716e5640103d5ea517e38f6e844c958))
* **deps:** bump pyarrow-stubs from 20.0.0.20250716 to 20.0.0.20250825 ([#260](https://github.com/tekumara/fakesnow/issues/260)) ([0b91898](https://github.com/tekumara/fakesnow/commit/0b9189839d03c85740288d86108977050e030266))
* **deps:** bump pyright from 1.1.403 to 1.1.404 ([#259](https://github.com/tekumara/fakesnow/issues/259)) ([cd59c2f](https://github.com/tekumara/fakesnow/commit/cd59c2f8af439fa98346a2d64c83d122beb30b0a))
* **deps:** update sqlglot requirement from ~=27.7.0 to ~=27.10.0 ([#261](https://github.com/tekumara/fakesnow/issues/261)) ([8deb200](https://github.com/tekumara/fakesnow/commit/8deb200e86d29c1d2265079a5ae5a4396e5ea834))

## [0.10.0](https://github.com/tekumara/fakesnow/compare/v0.9.49...v0.10.0) (2025-08-23)


### ⚠ BREAKING CHANGES

* **info schema:** uppercase column names

### Features

* **info schema:** tables includes last_altered and row_count ([6230f28](https://github.com/tekumara/fakesnow/commit/6230f2826b7b074a8f80e2ca61372b645ca07ae7)), closes [#134](https://github.com/tekumara/fakesnow/issues/134)
* support AUTOINCREMENT when creating table ([5eedff2](https://github.com/tekumara/fakesnow/commit/5eedff249719ea8f8a6d2729f98205ee29df9beb)), closes [#184](https://github.com/tekumara/fakesnow/issues/184)
* support sequences ([79abda1](https://github.com/tekumara/fakesnow/commit/79abda1ec00175d3b2be5e8248c54e7504cc55bc)), closes [#44](https://github.com/tekumara/fakesnow/issues/44)


### Bug Fixes

* **info schema:** uppercase column names ([b05ee7f](https://github.com/tekumara/fakesnow/commit/b05ee7ffdfe62c91ae3b57ed261b4bc27549abc7))


### Chores

* **deps-dev:** bump pyright from 1.1.402 to 1.1.403 ([#253](https://github.com/tekumara/fakesnow/issues/253)) ([74c8126](https://github.com/tekumara/fakesnow/commit/74c812616fa75cb7b14657c513b18b24b600f119))
* **deps:** bump pyarrow-stubs from 17.19 to 20.0.0.20250716 ([#256](https://github.com/tekumara/fakesnow/issues/256)) ([f2506cf](https://github.com/tekumara/fakesnow/commit/f2506cff61f3f306d72289ef2eca3dd5e6c2d6f1))
* **deps:** bump pyright from 1.1.399 to 1.1.403 ([#255](https://github.com/tekumara/fakesnow/issues/255)) ([92a96bf](https://github.com/tekumara/fakesnow/commit/92a96bf326742fba4a0204015e1478f61ba8ee7f))
* **deps:** update ruff requirement from ~=0.11.2 to ~=0.12.7 ([#254](https://github.com/tekumara/fakesnow/issues/254)) ([291390d](https://github.com/tekumara/fakesnow/commit/291390d58d25edb3a60c7181d3b6471473fccc2c))
* **deps:** update sqlglot requirement from ~=27.2.0 to ~=27.6.0 ([#252](https://github.com/tekumara/fakesnow/issues/252)) ([dcd256a](https://github.com/tekumara/fakesnow/commit/dcd256a8dcda1cf196dc6de9d69e54b43474849c))
* remove notebooks/ from .gitignore ([69c715a](https://github.com/tekumara/fakesnow/commit/69c715a29d4e695acdc84a8b02c4e0b35e2fa586))
* update .gitignore ([c5d3779](https://github.com/tekumara/fakesnow/commit/c5d377996e54edf95c9da06e31df9506750a2e5f))

## [0.9.49](https://github.com/tekumara/fakesnow/compare/v0.9.48...v0.9.49) (2025-07-28)


### Features

* **server:** support nop_regexes ([4d4154a](https://github.com/tekumara/fakesnow/commit/4d4154abc5b520efc9efa44e3a534622ab4d3abd)), closes [#251](https://github.com/tekumara/fakesnow/issues/251)


### Bug Fixes

* ALTER TABLE ADD COLUMN IF NOT EXISTS for multiple columns ([#248](https://github.com/tekumara/fakesnow/issues/248)) ([82ac939](https://github.com/tekumara/fakesnow/commit/82ac939a3b77e6b4d3c54ff1552bb6d07c8dcf94))

## [0.9.48](https://github.com/tekumara/fakesnow/compare/v0.9.47...v0.9.48) (2025-07-19)


### Features

* Add support for multi-column ALTER TABLE ADD COLUMN statements ([#247](https://github.com/tekumara/fakesnow/issues/247)) ([4423059](https://github.com/tekumara/fakesnow/commit/4423059179cfc4708ee79f295ae894b047983c48)), closes [#244](https://github.com/tekumara/fakesnow/issues/244)
* support DROP TAG as nop ([5ac11ca](https://github.com/tekumara/fakesnow/commit/5ac11ca54ec1b5a6daf0ddc9020d408320a3dedc)), closes [#245](https://github.com/tekumara/fakesnow/issues/245)


### Chores

* **deps:** bump sqlglot~=27.1.0 ([2529fef](https://github.com/tekumara/fakesnow/commit/2529fef2f55647c3211693d86657f9781ce07839))

## [0.9.47](https://github.com/tekumara/fakesnow/compare/v0.9.46...v0.9.47) (2025-07-15)


### Features

* support * anywhere  in CREATE TABLE AS .. SELECT *, .. ([deb0706](https://github.com/tekumara/fakesnow/commit/deb070658f78d1bb853dc9e4352189488817f0b1))


### Bug Fixes

* Support subqueries in CTAS with column list ([#243](https://github.com/tekumara/fakesnow/issues/243)) ([9e61fb6](https://github.com/tekumara/fakesnow/commit/9e61fb65b17742e9824c9a2e12d5b5c169753c1d))

## [0.9.46](https://github.com/tekumara/fakesnow/compare/v0.9.45...v0.9.46) (2025-07-13)


### Features

* CREATE TABLE AS with schema ([e56aa65](https://github.com/tekumara/fakesnow/commit/e56aa65f77453cfd8448702231377461a3763512)), closes [#235](https://github.com/tekumara/fakesnow/issues/235)
* support scale argument in to_timestamp function ([#240](https://github.com/tekumara/fakesnow/issues/240)) ([be2cb62](https://github.com/tekumara/fakesnow/commit/be2cb62f56a56772fd77dc47e53d17ad0775a4e3))


### Chores

* bump duckdb 1.3.2 ([009c492](https://github.com/tekumara/fakesnow/commit/009c49283c4eb8ce9d83d3c75cf6cefbbeace5c1))
* bump sqlglot~=27.0.0 ([2ed1139](https://github.com/tekumara/fakesnow/commit/2ed1139f943b9715eee90a035c7dbd9c16c2e6ba))

## [0.9.45](https://github.com/tekumara/fakesnow/compare/v0.9.44...v0.9.45) (2025-07-11)


### Features

* Add support for async queries ([#238](https://github.com/tekumara/fakesnow/issues/238)) ([5343558](https://github.com/tekumara/fakesnow/commit/5343558be9ed3911861ddcacdd51e4e3d0b581e7))


### Bug Fixes

* support snowflake-connector-python==3.16.0 ([7061490](https://github.com/tekumara/fakesnow/commit/706149052c7aabe6ebebfa691926bd12f216f515))


### Chores

* **deps-dev:** bump pyright from 1.1.401 to 1.1.402 ([#234](https://github.com/tekumara/fakesnow/issues/234)) ([466a9f6](https://github.com/tekumara/fakesnow/commit/466a9f60346af5fa932441281b5cb65111dda181))
* **deps:** update sqlglot requirement from ~=26.24.0 to ~=26.33.0 ([#233](https://github.com/tekumara/fakesnow/issues/233)) ([9cfcf6d](https://github.com/tekumara/fakesnow/commit/9cfcf6d091640167c2150b37a506f1a8e829fac9))

## [0.9.44](https://github.com/tekumara/fakesnow/compare/v0.9.43...v0.9.44) (2025-06-29)


### Features

* **server:** add -s option to start server from cli ([e498522](https://github.com/tekumara/fakesnow/commit/e49852277747ede8666d162c8ffd6900f8412ad7))
* to_timestamp with seconds ([db722d3](https://github.com/tekumara/fakesnow/commit/db722d386df0a349fa3a02d71434d3cfcf3e50b4)), closes [#220](https://github.com/tekumara/fakesnow/issues/220)


### Bug Fixes

* **server:** exit cli with error if server can't start ([1444232](https://github.com/tekumara/fakesnow/commit/1444232176270ece9e63d9bd0927710dbf0ecab3))


### Chores

* bump duckdb 1.3.1 ([a665386](https://github.com/tekumara/fakesnow/commit/a665386c7afb3336383c34eeae499c5e5ce4234f))

## [0.9.43](https://github.com/tekumara/fakesnow/compare/v0.9.42...v0.9.43) (2025-06-28)


### Features

* **server:** return database and schema on login and query ([c5868bc](https://github.com/tekumara/fakesnow/commit/c5868bcb2d18dff765919beba5f04121712631df))

## [0.9.42](https://github.com/tekumara/fakesnow/compare/v0.9.41...v0.9.42) (2025-06-21)


### Features

* LIST stage ([3ae9994](https://github.com/tekumara/fakesnow/commit/3ae99944743811e3b8fc34dae1fe53e73e52ecba))
* PUT when using in-process patching ([7e23b04](https://github.com/tekumara/fakesnow/commit/7e23b049761c19ee97cdfaaaa5467797f3bd9f4c)), closes [#35](https://github.com/tekumara/fakesnow/issues/35)
* **server:** support duckb's CREATE SECRET ([8bf03f6](https://github.com/tekumara/fakesnow/commit/8bf03f64937e55551ce7bd4b9e0a4ab3e209d188))
* support COPY INTO from internal stage ([02eae2b](https://github.com/tekumara/fakesnow/commit/02eae2bc23ce1f47acac23bf7fd54438421744eb))
* support COPY INTO with ON_ERROR = ? ([80c18f8](https://github.com/tekumara/fakesnow/commit/80c18f8ecc59425eb66ddeb01c355fa859d20a17))
* support COPY INTO with ON_ERROR = ABORT_STATEMENT ([3a686a6](https://github.com/tekumara/fakesnow/commit/3a686a62fb18e69733c33868b5b1f9e6120da95c))
* support COPY INTO with PURGE = TRUE for internal stage files ([a6578e5](https://github.com/tekumara/fakesnow/commit/a6578e54d6bb1e9e51042d17163479b055652e35))
* support COPY INTO without FILES ([872e768](https://github.com/tekumara/fakesnow/commit/872e7684ceb75ead5248302b8c642f0b971b1408))
* support IDENTIFIER(?) in all statements ([cede23c](https://github.com/tekumara/fakesnow/commit/cede23c4c0fbbd6dea251c8b9115af8d1c8e0f87))
* support PUT with qmark params ([7bca3f6](https://github.com/tekumara/fakesnow/commit/7bca3f620008ba64854b894ea5ef36f13de9ce60))
* support PUT with quoted stage names ([d880721](https://github.com/tekumara/fakesnow/commit/d88072140960a63921474d7b472af9fd5cad533a))


### Bug Fixes

* error when creating stage that already exists ([90d5587](https://github.com/tekumara/fakesnow/commit/90d5587e7dad5cea8a4edf37aae73055f6c0d793))

## [0.9.41](https://github.com/tekumara/fakesnow/compare/v0.9.40...v0.9.41) (2025-06-11)


### Bug Fixes

* MERGE when using table alias ([4eb1f45](https://github.com/tekumara/fakesnow/commit/4eb1f455bf55292d40568eead055aeac2dc39dde)), closes [#227](https://github.com/tekumara/fakesnow/issues/227)

## [0.9.40](https://github.com/tekumara/fakesnow/compare/v0.9.39...v0.9.40) (2025-06-10)


### Features

* PUT now errors if stage doesn't exist ([d6f13d3](https://github.com/tekumara/fakesnow/commit/d6f13d30101647aeb9ac08b306be59e03f51d7e1))
* **server:** support basic PUT ([#223](https://github.com/tekumara/fakesnow/issues/223)) ([f698b0f](https://github.com/tekumara/fakesnow/commit/f698b0f5fbf3b0017e9cb0c3506b36d2bb89f4d6))
* support ARRAY_CAT ([41a632e](https://github.com/tekumara/fakesnow/commit/41a632e99fd580b89ff242bbd2cba219992a5b67))
* support ARRAY_CONSTRUCT ([96a0bb1](https://github.com/tekumara/fakesnow/commit/96a0bb1b5d81db09faaf0eba1454cf84874957ee))
* support ARRAY_CONSTRUCT_COMPACT ([86befb6](https://github.com/tekumara/fakesnow/commit/86befb690874e67abca3bcaa0e306e3884586a1f))


### Chores

* **deps-dev:** bump pyright from 1.1.400 to 1.1.401 ([#225](https://github.com/tekumara/fakesnow/issues/225)) ([5f537fd](https://github.com/tekumara/fakesnow/commit/5f537fd06bc6a46e611f5871344dc63f08d80c5a))
* **deps:** update sqlglot requirement from ~=26.16.2 to ~=26.24.0 ([#226](https://github.com/tekumara/fakesnow/issues/226)) ([182ce7e](https://github.com/tekumara/fakesnow/commit/182ce7ee7ca9c8401db68c5bcc5be16d06ed7dcc))

## [0.9.39](https://github.com/tekumara/fakesnow/compare/v0.9.38...v0.9.39) (2025-06-01)


### Features

* CREATE STAGE + SHOW STAGES ([6e71d2f](https://github.com/tekumara/fakesnow/commit/6e71d2f0f71048f02261213fd2b3cd134565c964))
* parquet support for COPY INTO ([31b0b72](https://github.com/tekumara/fakesnow/commit/31b0b72e6e6f10594b854769f53f81acd5e3ad49))
* **server:** basic sessionInfo login response ([#222](https://github.com/tekumara/fakesnow/issues/222)) ([bf88baf](https://github.com/tekumara/fakesnow/commit/bf88baf3ed947f7387f71b58df82007a6e446120))
* support COPY_INTO without FORCE = TRUE ([2034881](https://github.com/tekumara/fakesnow/commit/2034881a1bb0aef7413aa903e4c7aa62cfa3f353))
* support CREATE STAGE identifier(?) ([11b3e74](https://github.com/tekumara/fakesnow/commit/11b3e7478dea7bdd831fb0a8d3ef2e89692035e5))
* support LOAD_HISTORY table ([8ea1847](https://github.com/tekumara/fakesnow/commit/8ea18476eb501829b728d8d887fe3d1a0249c7e9))


### Bug Fixes

* correct SHOW OBJECTS columns ([17d31d4](https://github.com/tekumara/fakesnow/commit/17d31d4031d1125a9427fdbb7c5c8c66b89a815f)), closes [#200](https://github.com/tekumara/fakesnow/issues/200)
* SHOW COLUMNS unqualified returns current db/schema objects only ([9b7271a](https://github.com/tekumara/fakesnow/commit/9b7271a7cc5f75f455da91f02e52ab161dae3206))
* SHOW TABLES unqualified returns current db/schema objects only ([7a8d6ef](https://github.com/tekumara/fakesnow/commit/7a8d6efa50089f2e2bcb5b0d7dc40796173fd532))


### Chores

* ignore uv.lock ([e77f458](https://github.com/tekumara/fakesnow/commit/e77f458950bdfbae046a62984c8a05a59d5733df))

## [0.9.38](https://github.com/tekumara/fakesnow/compare/v0.9.37...v0.9.38) (2025-05-22)


### Bug Fixes

* support identifiers containing dollar signs ([#218](https://github.com/tekumara/fakesnow/issues/218)) ([1fd60dc](https://github.com/tekumara/fakesnow/commit/1fd60dc2d8db16bf1e31729092b0697fc675a851))


### Chores

* add FUNDING.yml ([379322b](https://github.com/tekumara/fakesnow/commit/379322bda75b4bc1f615eef49419dc7923b2a721))

## [0.9.37](https://github.com/tekumara/fakesnow/compare/v0.9.36...v0.9.37) (2025-05-18)


### Features

* COPY INTO supports multiple files ([5c88fce](https://github.com/tekumara/fakesnow/commit/5c88fcefa7867766df51d5d3aa4d2d795b4ee534))
* support column renames in FLATTEN ([f24fbaa](https://github.com/tekumara/fakesnow/commit/f24fbaac915514c5f1aa75b18f8bd1b8e389248a)), closes [#198](https://github.com/tekumara/fakesnow/issues/198)
* support FLATTEN without alias ([0bfa83f](https://github.com/tekumara/fakesnow/commit/0bfa83f3f9bb55f54979ad77c36efbe6b8e45b30))
* support positional arg for FLATTEN ([1b7a4c8](https://github.com/tekumara/fakesnow/commit/1b7a4c8c7811fa7e6263820043f4b91b3b207945))
* support TABLE(FLATTEN(..)) ([8cc5f8f](https://github.com/tekumara/fakesnow/commit/8cc5f8f0bf7a0a0d29475d51e2d275898a77ba54))


### Chores

* bump sqlglot~=26.16.2 ([1b8370c](https://github.com/tekumara/fakesnow/commit/1b8370c3882d95faf349c20dde50ccbeca28259f))
* **deps-dev:** bump pyright from 1.1.398 to 1.1.400 ([#213](https://github.com/tekumara/fakesnow/issues/213)) ([58d01a8](https://github.com/tekumara/fakesnow/commit/58d01a849647a8636936d7b8dfef582ee8df7620))
* **deps:** update setuptools requirement from ~=78.1 to ~=80.1 ([#214](https://github.com/tekumara/fakesnow/issues/214)) ([eb24a12](https://github.com/tekumara/fakesnow/commit/eb24a12d39ebd2fd23d056830d6cba014d0053af))
* uv required in Makefile ([99f15a1](https://github.com/tekumara/fakesnow/commit/99f15a1cef443be6efe84b2db2f819f3c1a6ba18))

## [0.9.36](https://github.com/tekumara/fakesnow/compare/v0.9.35...v0.9.36) (2025-04-25)


### Features

* basic COPY INTO .... FORCE = TRUE ([#185](https://github.com/tekumara/fakesnow/issues/185)) ([6e45687](https://github.com/tekumara/fakesnow/commit/6e45687eb0792f99e130df48394433f37cf8762f))
* **server:** add fakesnow.server to start server ([8489720](https://github.com/tekumara/fakesnow/commit/84897204444602a7a14bf6c4172089bfed022c51))
* **server:** support client_session_keep_alive ([dfedaaa](https://github.com/tekumara/fakesnow/commit/dfedaaaaa670ae8a036c4ec656ff58d88d90e159))


### Chores

* remove portpicker ([456fec5](https://github.com/tekumara/fakesnow/commit/456fec508c1acffd6f0a10753cc710396af5b3d5))
* use portpicker ([eb9f66a](https://github.com/tekumara/fakesnow/commit/eb9f66af5de9ce926e59def20a4445ddc3105d8a))

## [0.9.35](https://github.com/tekumara/fakesnow/compare/v0.9.34...v0.9.35) (2025-04-06)


### Features

* **errors:** raise ProgrammingError for unimplemented features ([8fd8fdc](https://github.com/tekumara/fakesnow/commit/8fd8fdc0fe28cdd3fbd5030e6555b3459342a1c5)), closes [#202](https://github.com/tekumara/fakesnow/issues/202)
* **server:** support fetch_pandas_all ([c75f035](https://github.com/tekumara/fakesnow/commit/c75f035a1cd765b858be52be98a1bb0a309f44f0))
* **show:** SHOW VIEWS ([63f3ddf](https://github.com/tekumara/fakesnow/commit/63f3ddfd0131fe3563d171c22f973455384d1ce5))

## [0.9.34](https://github.com/tekumara/fakesnow/compare/v0.9.33...v0.9.34) (2025-04-03)


### Features

* **server:** support qmark parameter bindings ([f53d95d](https://github.com/tekumara/fakesnow/commit/f53d95d8288c63fc5d04f1ecaf6c4d7252eaf9fc))

## [0.9.33](https://github.com/tekumara/fakesnow/compare/v0.9.32...v0.9.33) (2025-04-02)


### Bug Fixes

* ARRAY_SIZE of empty array returns 0 ([2cdccf2](https://github.com/tekumara/fakesnow/commit/2cdccf2a55533aa6a4f1dd689c21deedb9d79c3f))


### Chores

* **deps-dev:** bump pyright from 1.1.396 to 1.1.398 ([#207](https://github.com/tekumara/fakesnow/issues/207)) ([bc79949](https://github.com/tekumara/fakesnow/commit/bc7994918d138b8b51c231226ba43ade435270a9))
* **deps:** update setuptools requirement from ~=76.0 to ~=78.1 ([#206](https://github.com/tekumara/fakesnow/issues/206)) ([2fd0569](https://github.com/tekumara/fakesnow/commit/2fd05694c9655106334a17492a73d671a1c6e6ae))
* **deps:** update sqlglot requirement from ~=26.10.1 to ~=26.12.1 ([#205](https://github.com/tekumara/fakesnow/issues/205)) ([5ae2d04](https://github.com/tekumara/fakesnow/commit/5ae2d04f11ca6e074068e60f638864d62ba244cb))

## [0.9.32](https://github.com/tekumara/fakesnow/compare/v0.9.31...v0.9.32) (2025-03-31)


### Features

* helpful error message when db_path doesn't exist ([9aca09a](https://github.com/tekumara/fakesnow/commit/9aca09ac42e24810fd5b58d3d809f2cf5126aa2a)), closes [#197](https://github.com/tekumara/fakesnow/issues/197)
* **server:** log sql text on SQL error ([a2e5502](https://github.com/tekumara/fakesnow/commit/a2e55029967caafedbe54166f21e6e9258c6d8ea))
* SHOW COLUMNS ([9734834](https://github.com/tekumara/fakesnow/commit/97348345c3194dd0b6f01b5a4221da18d5a0421f)), closes [#195](https://github.com/tekumara/fakesnow/issues/195)
* SHOW WAREHOUSES ([151e4b6](https://github.com/tekumara/fakesnow/commit/151e4b654a097939afb4d3f57407c599a397e33b)), closes [#203](https://github.com/tekumara/fakesnow/issues/203)
* unquote array values cast to varchar ([9c574fd](https://github.com/tekumara/fakesnow/commit/9c574fd87672399d8d30656844058769e1f10852))


### Bug Fixes

* SHOW OBJECTS/TABLES returns all columns ([93d9f66](https://github.com/tekumara/fakesnow/commit/93d9f66064491f95bba40cd751d5072392601d3d))
* USE DATABASE unsets schema ([e1d0a0c](https://github.com/tekumara/fakesnow/commit/e1d0a0c8bf35d5ae87785a78b44f3c92c1eb4127))


### Chores

* **tools:** add decode tool to analysis arrow rowsets ([3b469bd](https://github.com/tekumara/fakesnow/commit/3b469bdf7db9f889161eee9304ca56d0e850da02))

## [0.9.31](https://github.com/tekumara/fakesnow/compare/v0.9.30...v0.9.31) (2025-03-18)


### Features

* handle additional syntax errors ([4044e7a](https://github.com/tekumara/fakesnow/commit/4044e7a9badcb37c4922abaad8d76afb0ef3ef9b))
* SHOW TERSE TABLES LIKE ([58abdda](https://github.com/tekumara/fakesnow/commit/58abddaee6a8ebffcc265c79b991144b36e2c63b))
* treat number(38,0) as int ([0d8160d](https://github.com/tekumara/fakesnow/commit/0d8160d223c069890eb96e265a16430492fb75c1)), closes [#193](https://github.com/tekumara/fakesnow/issues/193)


### Chores

* bump pyarrow-stubs 17.19 ([647c032](https://github.com/tekumara/fakesnow/commit/647c03279681cc0ef5cd89994d70d95ccc2232a5))

## [0.9.30](https://github.com/tekumara/fakesnow/compare/v0.9.29...v0.9.30) (2025-03-16)


### Features

* **server:** log sql text on unhandled exception during query ([2fbb9d8](https://github.com/tekumara/fakesnow/commit/2fbb9d8636bcd924b9bb218ca5e91679a6bc7774))
* **server:** return AUTOCOMMIT parameter for JDBC driver ([89bcb69](https://github.com/tekumara/fakesnow/commit/89bcb69f11c5a32fcc5b58aa6d427fd3f6b375a3)), closes [#178](https://github.com/tekumara/fakesnow/issues/178)
* **server:** support session close ([f93f924](https://github.com/tekumara/fakesnow/commit/f93f924931253c68379b38f5164e854a9b8ecdfa)), closes [#176](https://github.com/tekumara/fakesnow/issues/176)
* show databases ([8615334](https://github.com/tekumara/fakesnow/commit/8615334de2d5b0b86c2e9e3789f33c57e4da1127)), closes [#179](https://github.com/tekumara/fakesnow/issues/179)
* show functions ([cd8f602](https://github.com/tekumara/fakesnow/commit/cd8f6026ad3e9f6a272937bc88916c33a486c191)), closes [#186](https://github.com/tekumara/fakesnow/issues/186)
* show procedures ([29b7a8d](https://github.com/tekumara/fakesnow/commit/29b7a8d7c3747f62f2195f2d55110400e9e0299c)), closes [#187](https://github.com/tekumara/fakesnow/issues/187)


### Bug Fixes

* _fs_* tables showing in dbeaver ([77def7f](https://github.com/tekumara/fakesnow/commit/77def7f4851f1d6ae5cfd2b18f14dd2df3092b70)), closes [#188](https://github.com/tekumara/fakesnow/issues/188)
* allow SHOW when not database set ([c6ec3db](https://github.com/tekumara/fakesnow/commit/c6ec3dbda8fbd9222b3d75f86c0bdc6406f4ba65))
* handle syntax errors ([53f4632](https://github.com/tekumara/fakesnow/commit/53f463201c76bf4de07fa036927a7c5fb21ee518))
* USE DATABASE/SCHEMA description ([5c208ad](https://github.com/tekumara/fakesnow/commit/5c208ad1531b1fb8ed8af922164d9cc41591dd91))


### Chores

* **deps-dev:** bump pyright from 1.1.393 to 1.1.396 ([#182](https://github.com/tekumara/fakesnow/issues/182)) ([822e98a](https://github.com/tekumara/fakesnow/commit/822e98af0660322ee35c5cfce37ad248f3dce69d))
* **deps:** update ruff requirement from ~=0.9.4 to ~=0.11.0 ([#190](https://github.com/tekumara/fakesnow/issues/190)) ([08f53df](https://github.com/tekumara/fakesnow/commit/08f53dff319547f67518be581eae2c2c7f1f3805))
* **deps:** update setuptools requirement from ~=75.6 to ~=76.0 ([#192](https://github.com/tekumara/fakesnow/issues/192)) ([6c60c34](https://github.com/tekumara/fakesnow/commit/6c60c343ad94bdb481d67203b22d199a3f7ed078))
* **deps:** update sqlglot requirement from ~=26.6.0 to ~=26.7.0 ([#180](https://github.com/tekumara/fakesnow/issues/180)) ([4668547](https://github.com/tekumara/fakesnow/commit/466854728271af0ced11b55e79c032b94a80d6cf))
* **deps:** update sqlglot requirement from ~=26.7.0 to ~=26.10.1 ([#191](https://github.com/tekumara/fakesnow/issues/191)) ([5986c9a](https://github.com/tekumara/fakesnow/commit/5986c9acd7ff4e96cfde1ec59a6e5b7fb4665f80))

## [0.9.29](https://github.com/tekumara/fakesnow/compare/v0.9.28...v0.9.29) (2025-02-16)


### Features

* **server:** support non-gzipped requests ([e24366a](https://github.com/tekumara/fakesnow/commit/e24366ae1405a58d6b2969f066e6d5e0167c9a57))
* support paramstyle as connection argument ([f7d0215](https://github.com/tekumara/fakesnow/commit/f7d02156d36c7e014362473f1e1550e2bf2546ef))


### Bug Fixes

* info schema with current database objects only ([f5b3903](https://github.com/tekumara/fakesnow/commit/f5b3903f258fe665d1ea513aff20568ddd18f324))


### Chores

* **deps:** bump duckdb 1.2.0 ([17eb5d5](https://github.com/tekumara/fakesnow/commit/17eb5d56657fc9beea93638a79c28b1f1aa2a9ae))
* **deps:** update sqlglot requirement from ~=26.3.9 to ~=26.6.0 ([#171](https://github.com/tekumara/fakesnow/issues/171)) ([74b8817](https://github.com/tekumara/fakesnow/commit/74b8817de862bfe42f23122defbc73247320f00a))

## [0.9.28](https://github.com/tekumara/fakesnow/compare/v0.9.27...v0.9.28) (2025-02-09)


### Features

* sqlid as a uuid with server support ([cd988d8](https://github.com/tekumara/fakesnow/commit/cd988d8c35ab2064219d218376fd1d65025641b0))


### Bug Fixes

* add connection autocommit ([f634311](https://github.com/tekumara/fakesnow/commit/f634311a642e0a51e3ad5161d8bb348a11a7a983))
* don't require numpy at import time ([7d89904](https://github.com/tekumara/fakesnow/commit/7d89904fe91cf2d94c79e92a55ec0ecc349be071))
* **server:** rowcount ([58e15c5](https://github.com/tekumara/fakesnow/commit/58e15c5f3e1e274164d343b511e4b10bf0ff6a9f))
* **server:** support duckdb uint64 ([7a6f9a3](https://github.com/tekumara/fakesnow/commit/7a6f9a3897e66b79b060624a400c609a7bc04595))
* support duckdb int128 description ([feffa8c](https://github.com/tekumara/fakesnow/commit/feffa8c2e87e486ef87a393dec24c76b1b9c67c4))
* support duckdb uint64 description ([62ef477](https://github.com/tekumara/fakesnow/commit/62ef477b79326611ad4664922c9aad9d6078a732))


### Chores

* **deps-dev:** bump pyright from 1.1.389 to 1.1.393 ([#167](https://github.com/tekumara/fakesnow/issues/167)) ([ccf090a](https://github.com/tekumara/fakesnow/commit/ccf090ac03fdd8ac95923b7973bf9225c0acfcff))
* **deps-dev:** bump ruff~=0.9.4 ([2d11ce6](https://github.com/tekumara/fakesnow/commit/2d11ce6919a4859e0a98facdefd12bc845084f9a))
* **deps:** bump sqlglot~=26.3.9 ([2e4583c](https://github.com/tekumara/fakesnow/commit/2e4583c9bd6704de54fb591283b1a7bbc686e9be))

## [0.9.27](https://github.com/tekumara/fakesnow/compare/v0.9.26...v0.9.27) (2024-12-08)


### Bug Fixes

* aliased column with table identifier used in join ([26794da](https://github.com/tekumara/fakesnow/commit/26794da2de361ccf60eb284309e2a814ed6b6145)), closes [#159](https://github.com/tekumara/fakesnow/issues/159)


### Chores

* **deps-dev:** bump pyright from 1.1.387 to 1.1.389 ([#158](https://github.com/tekumara/fakesnow/issues/158)) ([113c44c](https://github.com/tekumara/fakesnow/commit/113c44c5625b73bc62211a8c77d6992df4b81834))
* **deps:** update ruff requirement from ~=0.7.2 to ~=0.8.1 ([#157](https://github.com/tekumara/fakesnow/issues/157)) ([341dfed](https://github.com/tekumara/fakesnow/commit/341dfed78bd210d7d3c3346c773715b9981c4f15))
* **deps:** update setuptools requirement from ~=69.1 to ~=75.6 ([#155](https://github.com/tekumara/fakesnow/issues/155)) ([04d0a91](https://github.com/tekumara/fakesnow/commit/04d0a91db7bed425bc3d72b99759c47703b836e0))
* **deps:** update snowflake-sqlalchemy requirement from ~=1.6.1 to ~=1.7.0 ([#153](https://github.com/tekumara/fakesnow/issues/153)) ([10a4d31](https://github.com/tekumara/fakesnow/commit/10a4d31ee2a2134a9efba0cb1fcb5f6c8a8fb24e))
* **deps:** update sqlglot requirement from ~=25.24.1 to ~=25.34.0 ([#161](https://github.com/tekumara/fakesnow/issues/161)) ([58fb469](https://github.com/tekumara/fakesnow/commit/58fb469b7a60705fbc9a979b4c7df95ac4315750))
* **deps:** update twine requirement from ~=5.0 to ~=6.0 ([#156](https://github.com/tekumara/fakesnow/issues/156)) ([aef5a2b](https://github.com/tekumara/fakesnow/commit/aef5a2ba44cef0e2b602358e9e790357522b710f))

## [0.9.26](https://github.com/tekumara/fakesnow/compare/v0.9.25...v0.9.26) (2024-11-09)


### Features

* flatten returns an index column ([f603d0c](https://github.com/tekumara/fakesnow/commit/f603d0c7bf35c6c3a743bbbbde87cdd0e7654f71)), closes [#143](https://github.com/tekumara/fakesnow/issues/143)
* Support TRUNCATE TABLE description ([#144](https://github.com/tekumara/fakesnow/issues/144)) ([234bbaf](https://github.com/tekumara/fakesnow/commit/234bbaf1e4ff0f9447e3f61d07d91041ef539f45))


### Chores

* bump sqlglot 25.22.0 ([3c1f244](https://github.com/tekumara/fakesnow/commit/3c1f244144911aa106ebe5260797686fa25035f7))
* cruft update ([5d09f8b](https://github.com/tekumara/fakesnow/commit/5d09f8bdd9a256d85fe0624df1cf6c6e6f1dcbf4))
* **deps-dev:** bump pyright from 1.1.378 to 1.1.382 ([#142](https://github.com/tekumara/fakesnow/issues/142)) ([a3898ce](https://github.com/tekumara/fakesnow/commit/a3898ce3bfe17424820519f256e8e759a674ef92))
* **deps-dev:** bump pyright from 1.1.382 to 1.1.387 ([#145](https://github.com/tekumara/fakesnow/issues/145)) ([d6058d7](https://github.com/tekumara/fakesnow/commit/d6058d7c089e54f27bd807d9c8a5f6237efb57f8))
* **deps:** update duckdb requirement from ~=1.0.0 to ~=1.1.3 ([#150](https://github.com/tekumara/fakesnow/issues/150)) ([ecd4d46](https://github.com/tekumara/fakesnow/commit/ecd4d4629f2110ee2d4799b64fb3ab00ddcdf7ac))
* **deps:** update pre-commit requirement from ~=3.4 to ~=4.0 ([#147](https://github.com/tekumara/fakesnow/issues/147)) ([5a1f866](https://github.com/tekumara/fakesnow/commit/5a1f8665682c5bdc41f6695d3642bfa543f50a07))
* **deps:** update ruff requirement from ~=0.6.3 to ~=0.7.2 ([#146](https://github.com/tekumara/fakesnow/issues/146)) ([e9ae13a](https://github.com/tekumara/fakesnow/commit/e9ae13a2cb157ed32dbc4a9364bfbb1c3646c5a1))
* **deps:** update snowflake-sqlalchemy requirement from ~=1.5.0 to ~=1.6.1 ([#119](https://github.com/tekumara/fakesnow/issues/119)) ([89a315a](https://github.com/tekumara/fakesnow/commit/89a315a1b35120cd8221322fee74c075241df3d4))
* **deps:** update sqlglot requirement from ~=25.22.0 to ~=25.24.1 ([#141](https://github.com/tekumara/fakesnow/issues/141)) ([8e7c343](https://github.com/tekumara/fakesnow/commit/8e7c343fbb6bce08ce32839d38ba337001006619))

## [0.9.25](https://github.com/tekumara/fakesnow/compare/v0.9.24...v0.9.25) (2024-09-16)


### Features

* Adds MERGE INTO transform ([#109](https://github.com/tekumara/fakesnow/issues/109)) ([d5e14a7](https://github.com/tekumara/fakesnow/commit/d5e14a79b576bcd515c20704b4b3c701d68229fc))
* close duckdb connection ([223f8e2](https://github.com/tekumara/fakesnow/commit/223f8e21898cdc610d3003582e55b0cbaec9d1e7))
* **server:** handle snowflake ProgrammingError ([9455a43](https://github.com/tekumara/fakesnow/commit/9455a438d7392061dd87954a5968986aa21ea87b))
* **server:** support empty result set ([b967b69](https://github.com/tekumara/fakesnow/commit/b967b69809c0d5421caf122ad78437f39a842fd4))
* **server:** support FAKESNOW_DB_PATH ([af79f77](https://github.com/tekumara/fakesnow/commit/af79f7728a1af2396ad8d4c88a1235112185e3c8))
* **server:** support time & timestamp types ([1606a3e](https://github.com/tekumara/fakesnow/commit/1606a3e4570b24057a3e21e01d5b50e06c4e530b))
* support MERGE with multiple join columns and source subqueries  ([#136](https://github.com/tekumara/fakesnow/issues/136)) ([9b5a7a0](https://github.com/tekumara/fakesnow/commit/9b5a7a08ef2c7225f1f5324dd667b5518015026e)), closes [#24](https://github.com/tekumara/fakesnow/issues/24)


### Chores

* **deps-dev:** bump pyright from 1.1.374 to 1.1.378 ([#133](https://github.com/tekumara/fakesnow/issues/133)) ([593a420](https://github.com/tekumara/fakesnow/commit/593a4205a0364149d18bc8b1aa53a71fceacce45))
* **deps:** update ruff requirement from ~=0.5.1 to ~=0.6.3 ([#130](https://github.com/tekumara/fakesnow/issues/130)) ([6b37d8b](https://github.com/tekumara/fakesnow/commit/6b37d8bb968b9c5b2e51e8e6b76f9f517b2de532))

## [0.9.24](https://github.com/tekumara/fakesnow/compare/v0.9.23...v0.9.24) (2024-08-21)


### Bug Fixes

* don't require pandas at import time ([2a7944e](https://github.com/tekumara/fakesnow/commit/2a7944eeb371c6b2180016a84dce915449520fea)), closes [#127](https://github.com/tekumara/fakesnow/issues/127)

## [0.9.23](https://github.com/tekumara/fakesnow/compare/v0.9.22...v0.9.23) (2024-08-20)


### Features

* **server:** support bool, int, float types ([efd4942](https://github.com/tekumara/fakesnow/commit/efd4942dcb5246b96501fcb65448c4b5da5509cb))
* **server:** support cur.description ([6e9c1a5](https://github.com/tekumara/fakesnow/commit/6e9c1a582e7f95e3475ad676312cc1d9d3338386))
* support conn.is_closed() ([36dd461](https://github.com/tekumara/fakesnow/commit/36dd4612017626e044cc26032acac6a998a59d58)), closes [#125](https://github.com/tekumara/fakesnow/issues/125)

## [0.9.22](https://github.com/tekumara/fakesnow/compare/v0.9.21...v0.9.22) (2024-08-11)


### Features

* DESCRIBE VIEW ([b874fc1](https://github.com/tekumara/fakesnow/commit/b874fc1ed511c8943cc5a4c0a66628068c737167))
* describe view information_schema.* ([facc390](https://github.com/tekumara/fakesnow/commit/facc390a55c976749cba6258c457ca131ab1fcc5))


### Bug Fixes

* column types for DESCRIBE ([572eaf5](https://github.com/tekumara/fakesnow/commit/572eaf58d8b268559687185fd543da0a777e956a))
* fetchmany supports irregular sizes ([3115afd](https://github.com/tekumara/fakesnow/commit/3115afd35a66f95eed3b1e4fb92dca0660c8b709))
* log all sql executed (in debug mode) ([6faa120](https://github.com/tekumara/fakesnow/commit/6faa120b17434f405d3e221f0770c15936bb4c94))


### Chores

* **deps:** update sqlglot requirement from ~=25.5.1 to ~=25.9.0 ([#123](https://github.com/tekumara/fakesnow/issues/123)) ([da78574](https://github.com/tekumara/fakesnow/commit/da78574e682c742d42c727b8bd67cb4447e02f5d))

## [0.9.21](https://github.com/tekumara/fakesnow/compare/v0.9.20...v0.9.21) (2024-08-04)


### Features

* alter table cluster by ([9a78fc2](https://github.com/tekumara/fakesnow/commit/9a78fc2658d3da8838c93381e10b4142405fb2b6))


### Bug Fixes

* Allow connection with schema=information_schema ([#122](https://github.com/tekumara/fakesnow/issues/122)) ([51e4e68](https://github.com/tekumara/fakesnow/commit/51e4e685f7c78bd520e88ef5351d39601b81a276))
* columns returned by describe view information_schema.columns ([83c62b6](https://github.com/tekumara/fakesnow/commit/83c62b6a1fdf38a864ffee8fb40a1cef3dcb9057))
* Ensure type column in information_schema views is not null ([#121](https://github.com/tekumara/fakesnow/issues/121)) ([7340a4a](https://github.com/tekumara/fakesnow/commit/7340a4a55d0657579ec1b158a1219751c6c7c84f))
* Only set variables for SetItem expressions ([#116](https://github.com/tekumara/fakesnow/issues/116)) ([0e0711c](https://github.com/tekumara/fakesnow/commit/0e0711c821fa8487bd94a9c10d14103a3a3c71c4))


### Chores

* bump sqlglot 25.5.1 ([713d93d](https://github.com/tekumara/fakesnow/commit/713d93d06fd3fb67064fc8f67b728b1bc0152628))
* cruft update ([72b791b](https://github.com/tekumara/fakesnow/commit/72b791b186bf5147a3737733d38bc6bbb39dcb10))
* **deps-dev:** bump pyright from 1.1.369 to 1.1.374 ([#118](https://github.com/tekumara/fakesnow/issues/118)) ([17a8760](https://github.com/tekumara/fakesnow/commit/17a876004114ae6382dd7febae39598932ed1e42))

## [0.9.20](https://github.com/tekumara/fakesnow/compare/v0.9.19...v0.9.20) (2024-07-10)


### Features

* SHOW PRIMARY KEYS for table ([#114](https://github.com/tekumara/fakesnow/issues/114)) ([2c006b3](https://github.com/tekumara/fakesnow/commit/2c006b31c4f1f4e39ac6bb5d435182ec7d43e938))


### Bug Fixes

* $$  not considered a variable ([235fbc1](https://github.com/tekumara/fakesnow/commit/235fbc16081e85d309f911ae0662fc4332f14de0))
* concurrent connection write-write conflict ([96ba682](https://github.com/tekumara/fakesnow/commit/96ba6826d879fdcab6bb1bf4e0aea3a3f2d406cc))

## [0.9.19](https://github.com/tekumara/fakesnow/compare/v0.9.18...v0.9.19) (2024-07-08)


### Features

* Implements basic snowflake session variables via SET/UNSET ([#111](https://github.com/tekumara/fakesnow/issues/111)) ([7696cbd](https://github.com/tekumara/fakesnow/commit/7696cbdae629971f7f61546be4301c35dd9e8173))


### Chores

* **deps-dev:** bump pyright from 1.1.366 to 1.1.369 ([#112](https://github.com/tekumara/fakesnow/issues/112)) ([7656ab9](https://github.com/tekumara/fakesnow/commit/7656ab910034e166e2b92703bf9af5a7f7fb1668))

## [0.9.18](https://github.com/tekumara/fakesnow/compare/v0.9.17...v0.9.18) (2024-06-29)


### Bug Fixes

* execute_string ignores comments ([e6513f7](https://github.com/tekumara/fakesnow/commit/e6513f79e50af5c97634849d4be02b818ab7e796))
* Support IF NOT EXISTS in CREATE DATABASE statements ([#108](https://github.com/tekumara/fakesnow/issues/108)) ([e7f3f97](https://github.com/tekumara/fakesnow/commit/e7f3f97b26fccc7758892d004e1bfab339d9c732))

## [0.9.17](https://github.com/tekumara/fakesnow/compare/v0.9.16...v0.9.17) (2024-06-23)


### Features

* SPLIT ([28f0d98](https://github.com/tekumara/fakesnow/commit/28f0d98ef863b55964f14393b0b7417d4bd83ccc))


### Bug Fixes

* ARRAY_AGG with OVER ([6d94c61](https://github.com/tekumara/fakesnow/commit/6d94c613dfc8ecfcf268ac769a56d41d777bdebf)), closes [#92](https://github.com/tekumara/fakesnow/issues/92)
* flatten VALUE cast to varchar as raw string ([818efcc](https://github.com/tekumara/fakesnow/commit/818efccacf36fecc71bf61385c192e0f0cc596eb))
* more selective flatten_value_cast_as_varchar ([7748fbf](https://github.com/tekumara/fakesnow/commit/7748fbf10db59919759acd37d2ad9cc5f1c57349))


### Chores

* **deps:** update duckdb requirement from ~=0.10.3 to ~=1.0.0 ([#107](https://github.com/tekumara/fakesnow/issues/107)) ([8ead354](https://github.com/tekumara/fakesnow/commit/8ead354202b096559605b218358dc96a2ff4058c))
* **deps:** update sqlglot requirement from ~=24.1.0 to ~=25.3.0 ([#106](https://github.com/tekumara/fakesnow/issues/106)) ([89bee6f](https://github.com/tekumara/fakesnow/commit/89bee6f06e9adc99e8524c03e91cc173e6c2b8d3))

## [0.9.16](https://github.com/tekumara/fakesnow/compare/v0.9.15...v0.9.16) (2024-06-21)


### Bug Fixes

* CREATE DATABASE when using db_path ([#103](https://github.com/tekumara/fakesnow/issues/103)) ([1f6db72](https://github.com/tekumara/fakesnow/commit/1f6db72d25691fe484256b77ac5d1ce2d5ee72d2))

## [0.9.15](https://github.com/tekumara/fakesnow/compare/v0.9.14...v0.9.15) (2024-06-07)


### Bug Fixes

* ALTER TABLE result output ([#100](https://github.com/tekumara/fakesnow/issues/100)) ([3e0e236](https://github.com/tekumara/fakesnow/commit/3e0e236fe630e41062f9ad5edb1a889f039b617b))


### Chores

* **deps-dev:** bump pyright from 1.1.361 to 1.1.366 ([#102](https://github.com/tekumara/fakesnow/issues/102)) ([81839a4](https://github.com/tekumara/fakesnow/commit/81839a4cabf2c694c0c5eca582a469ca4cf29a53))

## [0.9.14](https://github.com/tekumara/fakesnow/compare/v0.9.13...v0.9.14) (2024-06-02)


### Features

* support alias in join ([8d31dce](https://github.com/tekumara/fakesnow/commit/8d31dcec4f8b25089fa49d8baad796836785b553)), closes [#90](https://github.com/tekumara/fakesnow/issues/90)
* support TIMESTAMP_NTZ ([0493ce6](https://github.com/tekumara/fakesnow/commit/0493ce6e068931d25c5f2fef333e135c2f0988a0)), closes [#96](https://github.com/tekumara/fakesnow/issues/96)


### Bug Fixes

* CREATE TAG is a no-op ([5085b59](https://github.com/tekumara/fakesnow/commit/5085b599b5b666b426ef727dd5536d96ccb6777c)), closes [#94](https://github.com/tekumara/fakesnow/issues/94)


### Chores

* bump duckdb 0.10.3 ([7c2a29b](https://github.com/tekumara/fakesnow/commit/7c2a29bd65c84b046e77f238921ee27ed0c90167))
* bump sqlglot 24.1.0 ([d3750be](https://github.com/tekumara/fakesnow/commit/d3750be9c81bdb93f3c8ef0ea30ed24aa2b72cfc))

## [0.9.13](https://github.com/tekumara/fakesnow/compare/v0.9.12...v0.9.13) (2024-05-08)


### Features

* nop regexes to ignore unimplemented commands ([f3783bb](https://github.com/tekumara/fakesnow/commit/f3783bbac5cdc1c38f777842cc39cd2b83ded5e8))


### Chores

* bump sqlglot 23.14.0 ([e1255c0](https://github.com/tekumara/fakesnow/commit/e1255c0322d18d88711c966ff09b2695ae52ea50))

## [0.9.12](https://github.com/tekumara/fakesnow/compare/v0.9.11...v0.9.12) (2024-05-07)


### Features

* add write_pandas support for auto_create_table param ([b78ba1d](https://github.com/tekumara/fakesnow/commit/b78ba1ddedffbac7bed74462b07a9ea2def52ed0))

## [0.9.11](https://github.com/tekumara/fakesnow/compare/v0.9.10...v0.9.11) (2024-05-07)


### Bug Fixes

* write_pandas using database and schema params ([d210c0b](https://github.com/tekumara/fakesnow/commit/d210c0b4abed024ed658a017e0bc6510f2340349))

## [0.9.10](https://github.com/tekumara/fakesnow/compare/v0.9.9...v0.9.10) (2024-05-05)


### Features

* support CREATE TABLE .. CLONE ([ad049d9](https://github.com/tekumara/fakesnow/commit/ad049d99a077cec9a843a28e0efb8c8087717545))


### Chores

* **deps-dev:** bump pyright from 1.1.355 to 1.1.361 ([#85](https://github.com/tekumara/fakesnow/issues/85)) ([adfa9f0](https://github.com/tekumara/fakesnow/commit/adfa9f0d495e1377131e6d8a64f079315abebb42))
* **deps:** update ruff requirement from ~=0.3.2 to ~=0.4.2 ([#86](https://github.com/tekumara/fakesnow/issues/86)) ([d2ec882](https://github.com/tekumara/fakesnow/commit/d2ec8827f5e250d83be07f702b5a3afb1bd5ad08))

## [0.9.9](https://github.com/tekumara/fakesnow/compare/v0.9.8...v0.9.9) (2024-05-01)


### Bug Fixes

* CREATE TABLE AS with aliases and combined fields ([dbffa01](https://github.com/tekumara/fakesnow/commit/dbffa01b3abf35f8c9ed5bfda62839756fb4526c)), closes [#82](https://github.com/tekumara/fakesnow/issues/82)
* patching in fakesnow.ipynb ([388c0ef](https://github.com/tekumara/fakesnow/commit/388c0eff80b843ad9a1a72fde58e29bad1d795a5))


### Chores

* bump sqlglot 23.12.2 ([d22facb](https://github.com/tekumara/fakesnow/commit/d22facb70d605ef7589bdbf095245504f3915482)), closes [#83](https://github.com/tekumara/fakesnow/issues/83)

## [0.9.8](https://github.com/tekumara/fakesnow/compare/v0.9.7...v0.9.8) (2024-04-19)


### Features

* support trim with numeric and variant types ([#69](https://github.com/tekumara/fakesnow/issues/69)) ([00ab619](https://github.com/tekumara/fakesnow/commit/00ab619985e50624c047a704aa85060ad7938407))


### Bug Fixes

* don't double transform cur.description sql ([76551ef](https://github.com/tekumara/fakesnow/commit/76551efabc94444de4a755fa78b58a0e2fd95c14)), closes [#61](https://github.com/tekumara/fakesnow/issues/61)
* GET_PATH precedence for JSONExtractScalar ([#78](https://github.com/tekumara/fakesnow/issues/78)) ([8a888a1](https://github.com/tekumara/fakesnow/commit/8a888a1f2b048afa7201679bf03e9689bffa4caa))
* **json extraction:** only return string when casting to varchar ([#77](https://github.com/tekumara/fakesnow/issues/77)) ([173344e](https://github.com/tekumara/fakesnow/commit/173344ec4b6358aab49fc227372edd494da1a9fc))

## [0.9.7](https://github.com/tekumara/fakesnow/compare/v0.9.6...v0.9.7) (2024-04-08)


### Features

* add TRY_PARSE_JSON ([#67](https://github.com/tekumara/fakesnow/issues/67)) ([5ebf0ba](https://github.com/tekumara/fakesnow/commit/5ebf0ba3e0fba4462862374135ee4ca4820af492))
* add TRY_TO_{DECIMAL,...} ([#68](https://github.com/tekumara/fakesnow/issues/68)) ([5903af6](https://github.com/tekumara/fakesnow/commit/5903af6aa8b3235796e669246893521f3bcff698))
* cast string literals to timestamp in dateadd ([#72](https://github.com/tekumara/fakesnow/issues/72)) ([5af0a36](https://github.com/tekumara/fakesnow/commit/5af0a3676b9c3875eb9062a9fffe2a4364dc1a4e))
* cast string literals to timestamp in datediff ([#79](https://github.com/tekumara/fakesnow/issues/79)) ([c8d7b26](https://github.com/tekumara/fakesnow/commit/c8d7b26ef960be10eca506aa86c3fd4be7b87a7a))
* mimic dateadd with date + day/week/month/year ([#71](https://github.com/tekumara/fakesnow/issues/71)) ([6a8ebe2](https://github.com/tekumara/fakesnow/commit/6a8ebe2a03a9ae0a83ef49568e7a94abb14da5fc))
* support sha2 and sha2_hex with digest size of 256 ([#63](https://github.com/tekumara/fakesnow/issues/63)) ([ce345e9](https://github.com/tekumara/fakesnow/commit/ce345e9bbda17579049d60339734024bcac1d99b))


### Bug Fixes

* remove only null key/values in object_construct ([#74](https://github.com/tekumara/fakesnow/issues/74)) ([d09edb6](https://github.com/tekumara/fakesnow/commit/d09edb63a9fcfa4d0d4b3dfac663d3ec75a0965c))
* write_pandas quotes columns when inserting dataframe ([#65](https://github.com/tekumara/fakesnow/issues/65)) ([f62ab03](https://github.com/tekumara/fakesnow/commit/f62ab034204bbe029962f60938736bbf53fea73b))


### Chores

* **deps:** bump sqlglot to 23.3.0 ([#75](https://github.com/tekumara/fakesnow/issues/75)) ([9dce794](https://github.com/tekumara/fakesnow/commit/9dce794c7df0ca714344b6a242b7bc071d84a4f9))

## [0.9.6](https://github.com/tekumara/fakesnow/compare/v0.9.5...v0.9.6) (2024-03-24)


### Features

* support sqlalchemy metadata reflection ([#55](https://github.com/tekumara/fakesnow/issues/55)) ([904156c](https://github.com/tekumara/fakesnow/commit/904156c701b6430dcb600b07e7b45c7409e932d7))


### Chores

* add ruff-format (cruft update) ([46fd572](https://github.com/tekumara/fakesnow/commit/46fd5723ee8aa46ad99047b3af4c2b9ae9c40f45))
* **deps-dev:** bump pyright from 1.1.330 to 1.1.355 ([#58](https://github.com/tekumara/fakesnow/issues/58)) ([9060a2e](https://github.com/tekumara/fakesnow/commit/9060a2ee23f40bb46420d58d6a77fbb162abf304))

## [0.9.5](https://github.com/tekumara/fakesnow/compare/v0.9.4...v0.9.5) (2024-02-23)


### Features

* SHOW PRIMARY KEYS + description for CREATE VIEW + fix information_schema.columns to work with sqlalchemy ([#52](https://github.com/tekumara/fakesnow/issues/52)) ([ff0ab13](https://github.com/tekumara/fakesnow/commit/ff0ab13587cb57b615e77a95041aeac5c54a1931))


### Bug Fixes

* GET_PATH has higher precedence than comparison operators ([91c57a5](https://github.com/tekumara/fakesnow/commit/91c57a544116279e6d1e7d385b79ef20d95420d8)), closes [#53](https://github.com/tekumara/fakesnow/issues/53)

## [0.9.4](https://github.com/tekumara/fakesnow/compare/v0.9.3...v0.9.4) (2024-02-18)


### Features

* implement information_schema.views ([#50](https://github.com/tekumara/fakesnow/issues/50)) ([c6d0bab](https://github.com/tekumara/fakesnow/commit/c6d0bab95319ed7e2ccd26bbf3dfd40eeb03dcb0))

## [0.9.3](https://github.com/tekumara/fakesnow/compare/v0.9.2...v0.9.3) (2024-02-17)


### Features

* connection close ([2715d04](https://github.com/tekumara/fakesnow/commit/2715d0451036dbf6df6b1a6a82995190c7c3d6f4)), closes [#45](https://github.com/tekumara/fakesnow/issues/45)
* support snowflake.connector.paramstyle ([524d136](https://github.com/tekumara/fakesnow/commit/524d13625f4a427bec24323a13df62a5b211e1b4)), closes [#46](https://github.com/tekumara/fakesnow/issues/46)

## [0.9.2](https://github.com/tekumara/fakesnow/compare/v0.9.1...v0.9.2) (2024-02-15)


### Features

* Implement SHOW USERS. ([#47](https://github.com/tekumara/fakesnow/issues/47)) ([1be00bc](https://github.com/tekumara/fakesnow/commit/1be00bc231e285c306b2bfbd2de23608c76ef4a5))

## [0.9.1](https://github.com/tekumara/fakesnow/compare/v0.9.0...v0.9.1) (2024-02-09)


### Features

* describe deletes ([#41](https://github.com/tekumara/fakesnow/issues/41)) ([c9d41b9](https://github.com/tekumara/fakesnow/commit/c9d41b99bc144c0eae23a2ffcc49a03e97e4d3ca))

## [0.9.0](https://github.com/tekumara/fakesnow/compare/v0.8.2...v0.9.0) (2024-02-08)


### ⚠ BREAKING CHANGES

* change to Apache License

### Features

* cursor.rowcount now returns count ([8a8264e](https://github.com/tekumara/fakesnow/commit/8a8264e22ea8c7208cd15458640d493c67d70969))
* DESCRIBE TABLE ([7d0d3a7](https://github.com/tekumara/fakesnow/commit/7d0d3a7bde08a94d2a65e54b41092d60873fd1d3))
* EQUAL_NULL ([f108a36](https://github.com/tekumara/fakesnow/commit/f108a361acbd9733b9fd182c12d41eb310179c2a))
* extract column comments ([27ff048](https://github.com/tekumara/fakesnow/commit/27ff048d0f8aa1f8e77b7e5cab87466d355ac509))
* include params in debug output ([7452756](https://github.com/tekumara/fakesnow/commit/7452756a2911a1298603192caa502f809229cce8))
* SHOW OBJECTS ([84e16e8](https://github.com/tekumara/fakesnow/commit/84e16e86f699ae1d0a94d3130152f0fea4ebf82d))
* SHOW SCHEMAS ([74cd1a7](https://github.com/tekumara/fakesnow/commit/74cd1a75193de1aa1df10d8ed0cd58bb3637a522))
* SHOW TABLES ([56f6a0b](https://github.com/tekumara/fakesnow/commit/56f6a0baafbd6a1cd4a4ea448843b242121bef53)), closes [#38](https://github.com/tekumara/fakesnow/issues/38)
* support description for TIMESTAMP WITH TIME ZONE ([40a3a1e](https://github.com/tekumara/fakesnow/commit/40a3a1ec27241adfcecd7cefa444243c86c13bf1))
* support description without db/schema + dropping current schema ([3315d99](https://github.com/tekumara/fakesnow/commit/3315d99263a79df64acb8ab5bfe99cdf4ed43021))
* support on-disk databases ([6043f3d](https://github.com/tekumara/fakesnow/commit/6043f3d61f4fcc79bbfc41538365b5ae5c4f003a))
* UPDATE returns number of rows updated ([f1187b1](https://github.com/tekumara/fakesnow/commit/f1187b122c9578063d89ae5bd48e0797bcfbb585))


### Bug Fixes

* casing in description() ([db35a5d](https://github.com/tekumara/fakesnow/commit/db35a5de752984155740709b2846f8323ab09f69))
* cli passes -m and -d to target ([83254d3](https://github.com/tekumara/fakesnow/commit/83254d30a2c5b3405c8d7a4c7167873ed20d6391))
* COMMENT ON supports raw string ([50f0253](https://github.com/tekumara/fakesnow/commit/50f02535037a7cf3dc95accd687bbb47dd6a5145))
* FAKESNOW_DEBUG=snowflake corrupting sql ([81d7e3c](https://github.com/tekumara/fakesnow/commit/81d7e3cfcf13ec2dbe9b4b9bef1c364f5e955e67))
* SHOW OBJECTS shows information_schema objects ([6318881](https://github.com/tekumara/fakesnow/commit/63188813ad4bedf9b33457ccb7f06fabdf7b5cde))
* store result set per results set ([69f00a6](https://github.com/tekumara/fakesnow/commit/69f00a60812bb6cf6da99de5df35da9500b6a214))
* TO_DATE(VARCHAR) ([c5b5d7b](https://github.com/tekumara/fakesnow/commit/c5b5d7bf09c2f7aaa736c7447b1f05e666fb496a))
* write_pandas supports dicts with different keys ([5962801](https://github.com/tekumara/fakesnow/commit/59628011bef6725f5cfc943f1ea37123f5711b34))


### Chores

* bump sqlglot 21.0.1 ([e7c6c6e](https://github.com/tekumara/fakesnow/commit/e7c6c6e2b8571b047a225810571661179c5a3ec7))
* change to Apache License ([ce2e4a5](https://github.com/tekumara/fakesnow/commit/ce2e4a575b50c2170f0d110adce3b61431bf7b7e))

## [0.8.2](https://github.com/tekumara/fakesnow/compare/v0.8.1...v0.8.2) (2024-01-05)


### Features

* FAKESNOW_DEBUG=snowflake prints original snowflake sql statement ([42db788](https://github.com/tekumara/fakesnow/commit/42db788e55acca0889d91ead2c4383da8f31ee73))
* support ARRAY_SIZE ([c35d14b](https://github.com/tekumara/fakesnow/commit/c35d14b792ea7c6467bd1b7d820db0b043430550))
* support GET_PATH on nested json ([7430067](https://github.com/tekumara/fakesnow/commit/743006707feaf14a8dcb872c36851de89e53a235))
* support IDENTIFIER ([a40ac61](https://github.com/tekumara/fakesnow/commit/a40ac612dffeb899ad0c57efc85eca8365df16d5))
* support OBJECT_CONSTRUCT_KEEP_NULL ([47168fb](https://github.com/tekumara/fakesnow/commit/47168fb1e2684a9f0c885d216fac076226bfea52))
* support RANDOM ([93c2a07](https://github.com/tekumara/fakesnow/commit/93c2a077f39b44f2de2935926b005636b098ce50))
* support ResultBatch.to_pandas() ([4bfbf45](https://github.com/tekumara/fakesnow/commit/4bfbf45580752b21edd672f255844113270e295a))
* support SAMPLE ([437343f](https://github.com/tekumara/fakesnow/commit/437343f211905b135df7f76990b4804756fcd8d5))
* support TO_TIMESTAMP_NTZ ([e351fee](https://github.com/tekumara/fakesnow/commit/e351feeebfaeea715d2b16a8b01643e39f28c4ba))


### Bug Fixes

* upper/lower converts extracted json to varchar ([44cd871](https://github.com/tekumara/fakesnow/commit/44cd8713815e0b8d365e54765d081f7c131bd40a))

## [0.8.1](https://github.com/tekumara/fakesnow/compare/v0.8.0...v0.8.1) (2024-01-03)


### Features

* add fakesnow cli ([13b28df](https://github.com/tekumara/fakesnow/commit/13b28df9239b24607c701270f42f98b26df6dd36))
* FAKESNOW_DEBUG=1 prints sql commands ([e9919b7](https://github.com/tekumara/fakesnow/commit/e9919b765e75f10deb950af569cc696b45c0675c))
* support fetchmany ([382a9bf](https://github.com/tekumara/fakesnow/commit/382a9bfa7ca461808494cc47520f841abdb3bc53))
* support FLATTEN ([0b6267f](https://github.com/tekumara/fakesnow/commit/0b6267fbe33006052b3baf4f7e353f2529d1b6fd))


### Bug Fixes

* description for CREATE DATABASE ([6015ac8](https://github.com/tekumara/fakesnow/commit/6015ac81099662aca38e791aa90e10cfb3801ba9))
* description for CREATE SCHEMA ([f9b1a4d](https://github.com/tekumara/fakesnow/commit/f9b1a4d69a24c2ddc3006405ced8f831359eb94f))
* description for CREATE TABLE ([8e8374a](https://github.com/tekumara/fakesnow/commit/8e8374acf0a869e4a0914a7d8a7df3de120ee06d))
* description for DROP statements ([a3da822](https://github.com/tekumara/fakesnow/commit/a3da822f05fc7c824ddb448a71f0ce620d4d1ff4))
* description for INSERT ([ef93ad3](https://github.com/tekumara/fakesnow/commit/ef93ad3e8506a0e4436a462498f29e327ae0c8b6))
* flatten order matches array ([fc3d24f](https://github.com/tekumara/fakesnow/commit/fc3d24fe4a3ef5f988b519cd91f6acc258c466ef))
* handle commit without transaction ([d939b43](https://github.com/tekumara/fakesnow/commit/d939b435840361535f4fac84cd27d1c6f287e91d))
* handle rollback outside transaction ([af0d7ab](https://github.com/tekumara/fakesnow/commit/af0d7ab0b702731a793f85ba8e2fd82c3a456491))
* notebook no active connection ([d60f5db](https://github.com/tekumara/fakesnow/commit/d60f5db7f4dee8f484f572c4786fdd98c194ec4f))


### Chores

* add notebooks used for development ([3055fd4](https://github.com/tekumara/fakesnow/commit/3055fd4a8f6010fcca20c9af8f4941e496119016))
* bump sqlglot 20.4.0 ([2b216f9](https://github.com/tekumara/fakesnow/commit/2b216f9c2b0eaf0c160eab3a10936e04b35768b1))
* bump sqlglot 20.5.0 ([6963493](https://github.com/tekumara/fakesnow/commit/69634939dba25f5cce922a7eecc91ccbf22324f3))

## [0.8.0](https://github.com/tekumara/fakesnow/compare/v0.7.1...v0.8.0) (2023-12-28)


### ⚠ BREAKING CHANGES

* support arrays

### Features

* support arrays ([f12ddf4](https://github.com/tekumara/fakesnow/commit/f12ddf44aafba051c831c284c190a36210342922)), closes [#19](https://github.com/tekumara/fakesnow/issues/19) [#20](https://github.com/tekumara/fakesnow/issues/20) [#21](https://github.com/tekumara/fakesnow/issues/21)


### Chores

* change versioning strategy ([#29](https://github.com/tekumara/fakesnow/issues/29)) ([858e4c3](https://github.com/tekumara/fakesnow/commit/858e4c3ba850b0763e8a129bbb66a2f510c109bf))

## [0.7.1](https://github.com/tekumara/fakesnow/compare/v0.7.0...v0.7.1) (2023-12-27)


### Bug Fixes

* No module named 'pandas.core.arrays.arrow.dtype' ([6ed1d2a](https://github.com/tekumara/fakesnow/commit/6ed1d2aad7ff193f2fe24168f303b9f22de3842e))


### Chores

* bump sqlglot 19.5.1 ([9177a7f](https://github.com/tekumara/fakesnow/commit/9177a7f1f2a20c87da204bb5278cc5a909022ec6))
* cruft update ([bf6f7e1](https://github.com/tekumara/fakesnow/commit/bf6f7e12ed3816efe1e0b1280fd5356a735956f3))

## [0.7.0](https://github.com/tekumara/fakesnow/compare/v0.6.0...v0.7.0) (2023-09-09)


### Features

* add information_schema.databases ([6953d00](https://github.com/tekumara/fakesnow/commit/6953d0033c489a48374ef7add2510444a1739ad2)), closes [#22](https://github.com/tekumara/fakesnow/issues/22)

## [0.6.0](https://github.com/tekumara/fakesnow/compare/v0.5.1...v0.6.0) (2023-08-19)


### Features

* dictionary params ([01ce713](https://github.com/tekumara/fakesnow/commit/01ce7135a69c40d539e5430387f6323ca03f5041))
* support describe and info schema for ARRAY and OBJECT ([0826d1c](https://github.com/tekumara/fakesnow/commit/0826d1c988969b3116ad1172d99705518b368182))
* to_decimal, to_number, to_numeric ([8c19a8b](https://github.com/tekumara/fakesnow/commit/8c19a8bda8d9a4f1380c8b593af5c5af4d7fd280))


### Chores

* better doc strings ([53f798e](https://github.com/tekumara/fakesnow/commit/53f798ee2f2db68b0acdfb4e8d8130611bd4956a))

## [0.5.1](https://github.com/tekumara/fakesnow/compare/v0.5.0...v0.5.1) (2023-07-24)


### Bug Fixes

* describe on INTEGER column type in info schema ([652525d](https://github.com/tekumara/fakesnow/commit/652525d6e46fca6624754bb31a6d88c1ae52c6d5)), closes [#16](https://github.com/tekumara/fakesnow/issues/16)

## [0.5.0](https://github.com/tekumara/fakesnow/compare/v0.4.1...v0.5.0) (2023-07-23)


### Features

* cursor sqlstate ([04aa92e](https://github.com/tekumara/fakesnow/commit/04aa92e2e828c50471bd5bb8bb1c97c64110d227))
* sqlid ([18985e9](https://github.com/tekumara/fakesnow/commit/18985e90441c9ab7d99acbd0778e8b001d339073))
* support BINARY type in description and info schema ([32d5952](https://github.com/tekumara/fakesnow/commit/32d5952fb5fb2078d7822592ea0a7a896f457847))
* support TIME in description & TIMESTAMP in info schema ([7014d8d](https://github.com/tekumara/fakesnow/commit/7014d8dbe8f5c424a74bb62f8fd5a1d46edd2347))


### Bug Fixes

* info schema now returns FLOAT types correctly ([55d84c1](https://github.com/tekumara/fakesnow/commit/55d84c1023622b200980a673a7ec9524114e0fe1))


### Chores

* add test coverage for BOOLEAN in info schema ([9c4f254](https://github.com/tekumara/fakesnow/commit/9c4f2540a005252a6ad0c1cfd37c0a29176ea7b9))

## [0.4.1](https://github.com/tekumara/fakesnow/compare/v0.4.0...v0.4.1) (2023-07-16)


### Bug Fixes

* remove stray debugging print ([0ecc853](https://github.com/tekumara/fakesnow/commit/0ecc853608afabcf33c4f17c8297a76683e423c1))

## [0.4.0](https://github.com/tekumara/fakesnow/compare/v0.3.0...v0.4.0) (2023-07-16)


### Features

* support indices on variants ([8269552](https://github.com/tekumara/fakesnow/commit/826955239516927abf01d48c486ba8359ddb630a))
* support regexp_substr ([98abc33](https://github.com/tekumara/fakesnow/commit/98abc33a13ed7f8a60d746811089aa558ae4a243))
* very basic rowcount support ([d1116d8](https://github.com/tekumara/fakesnow/commit/d1116d8d96e2f06ff5379ce2d67380866bd40a35))


### Bug Fixes

* dataframe integer columns are int64 ([13d36df](https://github.com/tekumara/fakesnow/commit/13d36dfc81ac197590d2ece276348e6abf0bd7df))
* info schema now returns NUMBER for numeric types ([b108110](https://github.com/tekumara/fakesnow/commit/b108110b0a1e96842c7e99d37ea72fc495ac5630))
* info schema now returns TEXT for text types ([3ea4f5f](https://github.com/tekumara/fakesnow/commit/3ea4f5fc9aa04790048ac504b1fe04e9830aeba0))
* support parse_json on values columns ([d5198b8](https://github.com/tekumara/fakesnow/commit/d5198b828aa081add7a50ec8bfdab42bca17312b))


### Chores

* remove unneeded type ignore ([5214ff9](https://github.com/tekumara/fakesnow/commit/5214ff94a8c7f5c572c29e72196c3d5029ac3b1d))

## [0.3.0](https://github.com/tekumara/fakesnow/compare/v0.2.0...v0.3.0) (2023-07-15)


### Features

* info schema columns returns lengths for text types ([edb91e5](https://github.com/tekumara/fakesnow/commit/edb91e56adc8026b405c12582cfce2ccfe5fc10d)), closes [#11](https://github.com/tekumara/fakesnow/issues/11)
* support ALTER TABLE .. SET COMMENT ([6470bae](https://github.com/tekumara/fakesnow/commit/6470baeafc492a451696fc828242ed4d6e88f667))
* support setting the timezone ([228e884](https://github.com/tekumara/fakesnow/commit/228e884cd0d9ef864a1bbd6080bf762a4f9ca85c))
* support timestamp_ntz(9) as a table column ([ef28927](https://github.com/tekumara/fakesnow/commit/ef2892746e958d2cd7320d55d75e1c14b927d2f8))
* treat float as 64 bit ([cce50ba](https://github.com/tekumara/fakesnow/commit/cce50bac0ad818fe76db4dbe56422fe1d8e9eea0))


### Bug Fixes

* alter table .. add column ([612e1aa](https://github.com/tekumara/fakesnow/commit/612e1aa41668d7afdbe4e0961de4fbcc853a52d1))
* fetchone() when using DictCursor ([e1e50f7](https://github.com/tekumara/fakesnow/commit/e1e50f701a2d17d042ee5207d8d71bff8df5a5fe))
* match snowflake's integer precision ([49afda2](https://github.com/tekumara/fakesnow/commit/49afda20f93fd8f2f581225060eb1e53b528c9c8)), closes [#12](https://github.com/tekumara/fakesnow/issues/12)


### Chores

* bump sqlglot 16.8.1 ([8f30d1a](https://github.com/tekumara/fakesnow/commit/8f30d1a5e4c8d1e37b86e2a73c718cb9e11a4adb))

## [0.2.0](https://github.com/tekumara/fakesnow/compare/v0.1.0...v0.2.0) (2023-06-24)


### Features

* support commit and rollback on connection ([c5520b0](https://github.com/tekumara/fakesnow/commit/c5520b08cf6df4fd0511cbe471292d121af7a469)), closes [#6](https://github.com/tekumara/fakesnow/issues/6)


### Bug Fixes

* describe to work with parameterized SQL queries ([#7](https://github.com/tekumara/fakesnow/issues/7)) ([1adaad0](https://github.com/tekumara/fakesnow/commit/1adaad01782801a364e17233dc0591990379f58b))
* No module named 'pandas' when using pdm ([f60d45d](https://github.com/tekumara/fakesnow/commit/f60d45d4526d7d2b0da57a904596389242e62f98)), closes [#5](https://github.com/tekumara/fakesnow/issues/5)

## [0.1.0](https://github.com/tekumara/fakesnow/compare/0.0.2...v0.1.0) (2023-06-20)


### Features

* cursor description ([d7d0bb3](https://github.com/tekumara/fakesnow/commit/d7d0bb30bd2c0e854ce13fa8cf6599e88587eae5))
* describe supports more column types ([b16175d](https://github.com/tekumara/fakesnow/commit/b16175da81427efbfef02c03a5790ff1826e08d0))
* support executemany ([94f17b2](https://github.com/tekumara/fakesnow/commit/94f17b28403d469d716cc9578cb2b6b1bcc603c0))
* support object_construct ([6d3e82a](https://github.com/tekumara/fakesnow/commit/6d3e82a017bf986a5ba83b21854f9fba965510f4))
* support pyformat style params ([3ba53f9](https://github.com/tekumara/fakesnow/commit/3ba53f94d6bbc547b1a4489a461c5bd1ea13c9bc))
* support write_pandas for dataframes with dict values ([ba210cd](https://github.com/tekumara/fakesnow/commit/ba210cdf66b67e7ace2edeacff400993e5f7ec5b))
* support write_pandas with partial columns ([02fd6a4](https://github.com/tekumara/fakesnow/commit/02fd6a40a05f7841ddc8ffb063cb3fb2085a71db))
* to_date supports timestamp(9) ([2263430](https://github.com/tekumara/fakesnow/commit/2263430637f06db6cb91adb7a39efd5a2055098a))


### Bug Fixes

* don't order object keys alphabetically ([cbef428](https://github.com/tekumara/fakesnow/commit/cbef4285e4d5611003386b5bb30649d589f9f3e7))
* object_construct now supports different types ([fa50752](https://github.com/tekumara/fakesnow/commit/fa50752ff36694d6e2255f26999cd3854e5541bb))
* remove docformatter ([890f1df](https://github.com/tekumara/fakesnow/commit/890f1df9b59028382afdfb8b41a3b081103413e7)), closes [#1](https://github.com/tekumara/fakesnow/issues/1)


### Documentation

* add pip install ([4472976](https://github.com/tekumara/fakesnow/commit/44729761db556237aa734b0c25b9640b5bcbe18e))
* better example of imports ([1b4c78e](https://github.com/tekumara/fakesnow/commit/1b4c78ec47d3034e6a7111bc2a0ae6fbb9979c99))
