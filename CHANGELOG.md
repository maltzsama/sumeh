# Changelog

## [3.5.1](https://github.com/maltzsama/sumeh/compare/v3.5.0...v3.5.1) (2026-12-23)


### Bug Fixes

* **engines:** compare table-level metrics with baseline_provider ([a4c795d](https://github.com/maltzsama/sumeh/commit/a4c795da61fc32b74b149f2e102bdfa6b4e12122))

## [3.5.0](https://github.com/maltzsama/sumeh/compare/v3.4.2...v3.5.0) (2026-12-23)


### Features

* **deps:** support pandas 3 and rich 15 ([525237f](https://github.com/maltzsama/sumeh/commit/525237fbd34d18de17566302f39823b90732a32c))
* **deps:** support polars 2, DuckDB 2 and dask 2026 ([67abedb](https://github.com/maltzsama/sumeh/commit/67abedbcf4411a312d8541edd8a0a3c0408de437))
* **deps:** support PySpark 4 and Snowflake connector 5 ([951a7bd](https://github.com/maltzsama/sumeh/commit/951a7bd933bc27c7c4a38b30cb901d8bf040d84c))
* **deps:** support sqlglot 28+ and PyAthena 5 ([65d5376](https://github.com/maltzsama/sumeh/commit/65d53762ed31df99aa4467be0b8927f6ffc504ee))
* support Python 3.11 through 3.15 and drop Python 3.10 ([36cae97](https://github.com/maltzsama/sumeh/commit/36cae97a6d4631f62e50b2af512bc3f47d5bc1e3))


### Bug Fixes

* **cli:** preserve JSON reports, split outputs and executable DDL ([7c345cc](https://github.com/maltzsama/sumeh/commit/7c345cc652213604324d7ab0d98f2e8536df5550))
* **config:** preserve rule values and disabled flags in CSV round trips ([c3455ab](https://github.com/maltzsama/sumeh/commit/c3455ab4166ca63ae388471505716a5c2f51a305))
* **core:** preserve input rule order in validation reports ([f706d2a](https://github.com/maltzsama/sumeh/commit/f706d2a9a65589c75171b6f2adea6fee515f76cb))
* **core:** preserve row masks when splitting empty validation batches ([c8ecb35](https://github.com/maltzsama/sumeh/commit/c8ecb35b6e50c939fc2cef4142e024a90c091215))
* **core:** report multi-column rule fields as comma-joined names on every engine ([950eed2](https://github.com/maltzsama/sumeh/commit/950eed2a037d4e90f8eda394734246602ef3bf73))
* **dask:** fail clearly on numeric rules over string-converted columns ([b448bfe](https://github.com/maltzsama/sumeh/commit/b448bfed61aed3aa640d619a4eb54deb9ebeccf7))
* **deps:** raise minimum versions to patched releases ([ffa12e5](https://github.com/maltzsama/sumeh/commit/ffa12e507e5e9af562b473daba66c753ac82fd94))
* **deps:** require trino 0.341.0, which no longer depends on orjson ([5684328](https://github.com/maltzsama/sumeh/commit/5684328a69644bf0f4016a9a3c51beef3eb928fd))
* **duckdb:** keep bifurcated output free of helper columns and in input order ([82dac54](https://github.com/maltzsama/sumeh/commit/82dac54cae757afee64a1e0de0efb6f405b3eca1))
* **duckdb:** report a non-boolean satisfies as an ERROR for that rule only ([a5b0ab9](https://github.com/maltzsama/sumeh/commit/a5b0ab98aa82f35836c015c77f2645c7da6d7877))
* **engines:** accept dotted names on PySpark and report real failure counts ([1c8de06](https://github.com/maltzsama/sumeh/commit/1c8de065389729cd5a8b843a823e83eadc199c01))
* **engines:** implement advertised check types on DataFrame engines ([9fd9648](https://github.com/maltzsama/sumeh/commit/9fd9648264e33234bbeb35265b29188dea8688e5))
* **exporters:** map OpenMetadata test definitions with parameters and unique names ([c456b88](https://github.com/maltzsama/sumeh/commit/c456b88298c8d8f64445c956734409b1c843ce01))
* **generators:** emit DDL that each dialect accepts ([14737e1](https://github.com/maltzsama/sumeh/commit/14737e1df664bfb75fd9bf5b75dabeac45fc9175))
* **pandas:** accept dates outside the datetime64[ns] range and date32 columns ([6511381](https://github.com/maltzsama/sumeh/commit/651138117414dd95b005f1d31bb382828188877a))
* **pandas:** compare categorical columns by value and stringify nullable numerics for has_pattern ([20a699e](https://github.com/maltzsama/sumeh/commit/20a699e853a9758b66f1270596029b341879d18a)), refs [#70](https://github.com/maltzsama/sumeh/issues/70)
* **pandas:** preserve source index labels and validate rule thresholds ([a9a7d60](https://github.com/maltzsama/sumeh/commit/a9a7d608d9f0d994c970ece88cd38406cea5fe96))
* **polars:** align validation for membership, dates and missing values ([fe3cb61](https://github.com/maltzsama/sumeh/commit/fe3cb616fa5dfbb764ecf1aa4558d7f7ee865944))
* **profiler:** report accurate null counts and sampling status ([8917cbb](https://github.com/maltzsama/sumeh/commit/8917cbbcc9cced6adbda561aa8c5a9dab753dab9))
* **pyflink:** report the rules left out and quote names and values ([ddeb5a6](https://github.com/maltzsama/sumeh/commit/ddeb5a659f8ff2fd5f54a71d9941e7b4c696c69e))
* **rules:** stop advertising all_date_checks and has_infogain ([f2e61bd](https://github.com/maltzsama/sumeh/commit/f2e61bd205fd33a2319e9579167d3dcf7def37c9))
* **schema:** normalize extended dtypes and enforce nullability and nested contracts ([118fd08](https://github.com/maltzsama/sumeh/commit/118fd08b6e2389ce851511e4357cde38b238d8b8))
* **schema:** read null counts only when a contract needs them ([3ddc145](https://github.com/maltzsama/sumeh/commit/3ddc145c9e7587fa9ff959e107801997e306c64e))
* **sql:** generate dialect-correct SQL independent of the sqlglot version ([5aab209](https://github.com/maltzsama/sumeh/commit/5aab209af2423aece1fcfabe1802da2b2f1521af)), refs [#61](https://github.com/maltzsama/sumeh/issues/61)
* **sql:** honor the strftime format of validate_date_format ([c5af58e](https://github.com/maltzsama/sumeh/commit/c5af58e35c13f25a6cede40b555519dc05d0e483))
* **sql:** ignore NULL in membership lists and reject scalar values ([b530777](https://github.com/maltzsama/sumeh/commit/b530777d5caaaf303dda77a2093b05db31427c43))
* **sql:** keep Athena NULLs and count BigQuery views ([1136743](https://github.com/maltzsama/sumeh/commit/1136743544d3cd11f773add84467ba983a2dcb73))
* **sql:** keep plain Unicode column names unquoted ([9cdb53f](https://github.com/maltzsama/sumeh/commit/9cdb53f7b1593746189b7d40ca92ed5150b16bd4))
* **sql:** pass empty input on is_complete and sum no values to 0 in has_sum ([2963bc4](https://github.com/maltzsama/sumeh/commit/2963bc4625b7b40c7c1c0a89424b0dee8bbf7c68))
* **sql:** quote column names that are reserved words ([f04d80c](https://github.com/maltzsama/sumeh/commit/f04d80c55284cd37bd38f2736c03d982d649cccf))
* **sql:** quote field names as one identifier instead of parsing them as SQL ([fc13b78](https://github.com/maltzsama/sumeh/commit/fc13b78c3ab1384d29a0b3967b671b2e20943f50))
* **sql:** read satisfies conditions in the target engine's dialect ([9ba5699](https://github.com/maltzsama/sumeh/commit/9ba5699e62d1f853d450fc46eff6c6e9efe35cde))
* **sql:** validate ISO dates through the guarded calendar path and reject year 0000 ([dc542cf](https://github.com/maltzsama/sumeh/commit/dc542cf36bb8b14dc5eded8aa4e00d08d2af72e6))


### Performance Improvements

* compute PySpark rule metrics in a single aggregation pass ([8f50b2c](https://github.com/maltzsama/sumeh/commit/8f50b2cd98f9861fc9a9f510d8bd9392061f01d7))
* compute PySpark rule metrics in a single aggregation pass ([bf34a08](https://github.com/maltzsama/sumeh/commit/bf34a086bc5cadee1e79a4dcbe082e700ad838c4))
* **pyspark:** run distinct counts outside the combined aggregation ([c76d59c](https://github.com/maltzsama/sumeh/commit/c76d59cca0386a0901ef47ee1600c06b9e3bb087))
* **pyspark:** split rows by fail condition instead of the error array ([1ce7c02](https://github.com/maltzsama/sumeh/commit/1ce7c0270e7ec69d90048ca3c4b838582759dd31))
* vectorize _dq_errors construction in pandas and polars ([3243015](https://github.com/maltzsama/sumeh/commit/324301506f16a1ed51eb0c9e41c367dc274d562a))
* vectorize _dq_errors construction in pandas and polars ([ff585ff](https://github.com/maltzsama/sumeh/commit/ff585ffeb763d097fa9f34514c3858be2194879a))

## v3.4.2 (2026-12-15)

### Bug Fixes

- **config**: Parse CSV rule values with the shared RuleDefinition parser
  ([`ea14412`](https://github.com/maltzsama/sumeh/commit/ea14412eceb529a7ccef526546c26fe467d5731c))

- **core**: Report bifurcation capability only for engines whose split() works
  ([`c216413`](https://github.com/maltzsama/sumeh/commit/c2164133b5338116e079d46919b20ffc92784b22))

- **generators**: Render Databricks DDL options and reject unsupported ones
  ([`564797e`](https://github.com/maltzsama/sumeh/commit/564797ecd0a18030c3e87899a064400084e6daff))

### Documentation

- Make README and quickstart examples match the current API
  ([`1959a8c`](https://github.com/maltzsama/sumeh/commit/1959a8cb81db4de913ca144f7191a701f40e1028))

### Testing

- Execute README and quickstart examples
  ([`ea83292`](https://github.com/maltzsama/sumeh/commit/ea8329288827883a28e378b4cf95eab054f3532f))


## v3.4.1 (2026-12-15)

### Bug Fixes

- **bigquery**: Always backtick-quote table references
  ([`8b17a2f`](https://github.com/maltzsama/sumeh/commit/8b17a2fea1d96e4ec64e68e2065ab489552bdf9f))

- **sql**: Add sqlglot-based table identifier helper and use it in the compiler
  ([`a01c5e8`](https://github.com/maltzsama/sumeh/commit/a01c5e877475e2194e74da7fcbc9007b14a996af))

- **sql**: Build engine count and bifurcation queries as sqlglot ASTs
  ([`c80c7e2`](https://github.com/maltzsama/sumeh/commit/c80c7e2ebebf44e7ba7a6dd9d94d6609a228f384))

- **sql**: Render pyflink and DDL table names through sqlglot
  ([`8a1f9b9`](https://github.com/maltzsama/sumeh/commit/8a1f9b9f805e5af1c59efc3fdabd74f9a005903d))

### Testing

- **sql**: Cover table identifier validation and rendering
  ([`210d5b4`](https://github.com/maltzsama/sumeh/commit/210d5b471230357737836da04590815c5af8ebb1))


## v3.4.0 (2026-12-15)

### Bug Fixes

- **dask**: Share pandas date semantics and support is_t_minus_2/3
  ([`a7b4410`](https://github.com/maltzsama/sumeh/commit/a7b44105de01fa8ce1f9dc9b53fa83d0572ae4d1))

- **pandas**: Compare date rules by calendar date for tz-aware and string columns
  ([`1cbf49f`](https://github.com/maltzsama/sumeh/commit/1cbf49fb8a8697711fd0daad8bbad85a72c38579))

- **pandas**: Test NaN with math.isnan
  ([`5b034f7`](https://github.com/maltzsama/sumeh/commit/5b034f7075a86bae2af2e89be8862388c78ef4bd))

- **polars**: Parse string dates, use ISO weekdays and the shared clock
  ([`d38d41d`](https://github.com/maltzsama/sumeh/commit/d38d41da1f0574136db9c52cca08c700c8a14e91))

- **pyspark**: Parse string dates, inject today as a literal and honor the shared clock
  ([`5e49aef`](https://github.com/maltzsama/sumeh/commit/5e49aef78bc1e4c9d8b80d700a5ce3e72f526fb0))

- **ray**: Share pandas date semantics
  ([`9c5d490`](https://github.com/maltzsama/sumeh/commit/9c5d490a80382b373bbb78556e3c5fb69ca1972e))

- **sql-core**: Date rules with the shared clock, ISO text parsing and portable weekdays
  ([`f6ff91f`](https://github.com/maltzsama/sumeh/commit/f6ff91fa4a495cbd5be9e53e2227e9f6f11bcc52))

### Documentation

- Document date rule semantics
  ([`abc0af3`](https://github.com/maltzsama/sumeh/commit/abc0af34dd886a87c35c6190b59b37096b75bcdd))

### Features

- **core**: Add single clock and ISO date parser for date rules
  ([`c6dd70b`](https://github.com/maltzsama/sumeh/commit/c6dd70bdba1634f55d108df5f5e549bd422a416c))

### Refactoring

- **core**: Drop unused date helpers and type the rule value parser
  ([`d63f327`](https://github.com/maltzsama/sumeh/commit/d63f327bee99407555fbdbcb6a22d1976bd823c4))

- **core**: Use union type hints in the clock
  ([`a09a6b8`](https://github.com/maltzsama/sumeh/commit/a09a6b8018bda18f4e02b0adc0938482cfc93d5e))

### Testing

- Add cross-engine date conformance matrix
  ([`b9ef6a2`](https://github.com/maltzsama/sumeh/commit/b9ef6a239d51927468ab790d677fe10f239aa40a))

- Pass the spark fixture as a parameter in date tests
  ([`876f970`](https://github.com/maltzsama/sumeh/commit/876f970ec572585c254fe304668f7e917f61ae7a))


## v3.3.1 (2026-12-15)

### Bug Fixes

- **dask**: Ignore missing values in value rules and count all duplicate rows
  ([`7939c95`](https://github.com/maltzsama/sumeh/commit/7939c955656f5b5020136f6517c08ca646088e65))

- **pandas**: Ignore missing values in value rules and use search regex
  ([`1540ad3`](https://github.com/maltzsama/sumeh/commit/1540ad3aa833c796216b9bafb408e28266289f94))

- **polars**: Ignore missing values in value rules and null-aware uniqueness
  ([`9111fb5`](https://github.com/maltzsama/sumeh/commit/9111fb5f483ae44877dbff263e1b504819929c95))

- **pyspark**: Ignore missing values in value rules and null-aware uniqueness
  ([`acc8a1b`](https://github.com/maltzsama/sumeh/commit/acc8a1bff958ba934b0c5fc4efb02be04cadea69))

- **pyspark**: Treat any whitespace-only value as not legit
  ([`7573e26`](https://github.com/maltzsama/sumeh/commit/7573e26f5bee6fd63cb4983a582fa61418a3f437))

- **ray**: Ignore missing values in value rules and use search regex
  ([`479f022`](https://github.com/maltzsama/sumeh/commit/479f02208c98f1266d9dfa4c387ed2d223ba26a4))

- **sql-core**: Align NULL, regex, uniqueness and filter semantics with other engines
  ([`ad1183f`](https://github.com/maltzsama/sumeh/commit/ad1183f5f2ca71b852d32d3eb6b7c29a74ba4eaf))

- **sql-core**: Treat any whitespace-only value as not legit
  ([`6a53870`](https://github.com/maltzsama/sumeh/commit/6a53870deec765969aa63383a9c167ab156339b0))

### Documentation

- Document cross-engine rule semantics
  ([`973d317`](https://github.com/maltzsama/sumeh/commit/973d31785e8a3b677bb089d47e232e6899194e68))

### Testing

- Add cross-engine conformance matrix
  ([`dd498d1`](https://github.com/maltzsama/sumeh/commit/dd498d10ef61d7a842be0daae9d2d90745eea85c))


## v3.3.0 (2026-12-15)

### Bug Fixes

- **duckdb**: Flag failing rows in bifurcation and keep NULL rows
  ([`4792a27`](https://github.com/maltzsama/sumeh/commit/4792a279751818726685422f330404139f1e1701))

- **pyspark**: Build _dq_errors from fail-condition columns
  ([`50d7cb1`](https://github.com/maltzsama/sumeh/commit/50d7cb1873cd9c3844683bd46167aa30265b6fbb))

### Features

- **core**: Add stable rule ids and per-rule SQL filter
  ([`536e1c7`](https://github.com/maltzsama/sumeh/commit/536e1c7e98bb02675d1def00d73157b4a7cf4757))

### Testing

- Add bifurcation invariants and cross-engine split tests
  ([`5612012`](https://github.com/maltzsama/sumeh/commit/5612012dd83d279be6cc5198d884d5ddae500d28))


## v3.2.0 (2026-12-15)

### Bug Fixes

- **core**: Address static analysis findings in tolerance handling
  ([#7](https://github.com/maltzsama/sumeh/pull/7),
  [`386ed39`](https://github.com/maltzsama/sumeh/commit/386ed3989f1de84d14acac643d37c8a42652532b))

- **core**: Judge aggregation rules with explicit tolerance
  ([#7](https://github.com/maltzsama/sumeh/pull/7),
  [`a849d1d`](https://github.com/maltzsama/sumeh/commit/a849d1dd066370ceb79d930725d4658edb5f6cc3))

### Features

- **core**: Add tolerance field for table-level rules
  ([#7](https://github.com/maltzsama/sumeh/pull/7),
  [`2f42aad`](https://github.com/maltzsama/sumeh/commit/2f42aad5daa4f0a974a89502c69ace556620db1a))


## v3.1.0 (2026-12-15)

### Bug Fixes

- **cli**: Gate --fail-on-error on report.ok and show skipped/errors
  ([`c29f7bd`](https://github.com/maltzsama/sumeh/commit/c29f7bd724861b078208012dd5139af016a7ead4))

- **config**: Honor the execute column when loading rules from CSV
  ([`e900b28`](https://github.com/maltzsama/sumeh/commit/e900b28f4c3fe93e104a57f1a0514143502723a5))

- **dask**: Isolate per-rule failures and stop dropping rules silently
  ([`d0f87f8`](https://github.com/maltzsama/sumeh/commit/d0f87f844ac56b305b03d2d1c721742032c226c0))

- **engines**: Report execute=False rules as SKIPPED in pandas, polars, pyspark and ray
  ([`110eae6`](https://github.com/maltzsama/sumeh/commit/110eae652ee2f565d06978fb5df5d331674f3b15))

- **exporters**: Map SKIPPED results to Aborted in OpenMetadata
  ([`90d0c9a`](https://github.com/maltzsama/sumeh/commit/90d0c9a9f90df1d51bb4bc8d8febb539faf54728))

- **pyflink**: Leave execute=False rules out of the generated query
  ([`fafc429`](https://github.com/maltzsama/sumeh/commit/fafc42901e4ac9263bb6bf8efdda430ef5869623))

- **sql**: Classify row vs table level by rule level in sql_core validator
  ([`1328bd7`](https://github.com/maltzsama/sumeh/commit/1328bd72c60fd90b7b2d886b98dc98f99f049d59))

- **sql**: Isolate failing rules in SQL engines and report skipped rules
  ([`6d8b983`](https://github.com/maltzsama/sumeh/commit/6d8b98347d7813ccf8674e138eb43e412e47b8c2))

### Features

- **core**: Add SKIPPED status and report ok/skipped properties
  ([`4804d8a`](https://github.com/maltzsama/sumeh/commit/4804d8a4bd36ee39c91b8424722704baf781d2e5))


## v3.0.1 (2026-12-15)

### Bug Fixes

- **cli**: Support duckdb and pyspark engines in validate
  ([#20](https://github.com/maltzsama/sumeh/pull/20),
  [`34f40ce`](https://github.com/maltzsama/sumeh/commit/34f40ce624aa3f59ed20d3e6a80359f0c3f6f143))

- **core**: Stricter engine detection and unified capability registry
  ([#26](https://github.com/maltzsama/sumeh/pull/26),
  [`715bdc2`](https://github.com/maltzsama/sumeh/commit/715bdc254c0d0ab6d93d72ac3adf99df23c67ddf))

- **dask**: Treat has_pattern as a row-level rule
  ([#10](https://github.com/maltzsama/sumeh/pull/10),
  [`8e66664`](https://github.com/maltzsama/sumeh/commit/8e666645808a81599e184fc1e5801702003b178a))

- **io**: Consistent ndjson/json handling and explicit errors on save
  ([#24](https://github.com/maltzsama/sumeh/pull/24),
  [`1c6be97`](https://github.com/maltzsama/sumeh/commit/1c6be979ce9025b6443c98368924990a6f06720e))

- **pandas**: Allow re-validating a frame that already has _dq_errors
  ([#17](https://github.com/maltzsama/sumeh/pull/17),
  [`51089ee`](https://github.com/maltzsama/sumeh/commit/51089ee95ed8aeec5d43da40d8aa7d6902196439))

- **pandas**: Do not stringify missing values in has_pattern
  ([#15](https://github.com/maltzsama/sumeh/pull/15),
  [`1939c2d`](https://github.com/maltzsama/sumeh/commit/1939c2d0f9fbfc6e497f9d09781ff24b114454a2))

- **polars**: Use a private row index instead of the user _row_id column
  ([#16](https://github.com/maltzsama/sumeh/pull/16),
  [`6b924b5`](https://github.com/maltzsama/sumeh/commit/6b924b5c09a32f0b2da41097c7f2fb8f4be86943))

- **pyflink**: Replace eval with a safe literal parser in membership UDFs
  ([#18](https://github.com/maltzsama/sumeh/pull/18),
  [`586e12d`](https://github.com/maltzsama/sumeh/commit/586e12dd7166c5b1f5b74f039b4d3ea0f1082bac))

- **sql_core**: Map metrics to rules positionally
  ([#11](https://github.com/maltzsama/sumeh/pull/11),
  [`7685685`](https://github.com/maltzsama/sumeh/commit/7685685ca8ade0cdb95efa8f3e1a402c5760700e))

- **sql_core**: Round fail count and handle NULL on empty table
  ([#21](https://github.com/maltzsama/sumeh/pull/21),
  [`05a66b4`](https://github.com/maltzsama/sumeh/commit/05a66b4cacb4867c0df46c2b8f8682974e8b8333))

### Continuous Integration

- Allow source builds only for mysqlclient and pyspark, type-ignore bigquery import
  ([`154c1da`](https://github.com/maltzsama/sumeh/commit/154c1dab0ecb69934afad7467926cfb5e74a59f3))

- Install from hash-locked requirements with binary-only wheels
  ([`332cbec`](https://github.com/maltzsama/sumeh/commit/332cbec492cac7a7898fd9b52500ae87601214fe))

- Make lint, type-check and PySpark tests blocking
  ([`b113132`](https://github.com/maltzsama/sumeh/commit/b1131328f06f5c8cfe71ae599e83cab512b6bfff))

- Only build and publish when semantic-release cuts a version
  ([`eac557f`](https://github.com/maltzsama/sumeh/commit/eac557fd44c71d55e913e614da83c828853b3ac0))

- Pin semantic-release action to a commit SHA
  ([`4a40420`](https://github.com/maltzsama/sumeh/commit/4a404209711ae81429fcdcc956ac6842d74674cb))

- Scope concurrency per workflow and only cancel PR runs
  ([`65c8d7c`](https://github.com/maltzsama/sumeh/commit/65c8d7c4ab5be350be966afe75ec730ff9e3bdf9))

- Use per-Python hash-locked requirements
  ([`fd4aa81`](https://github.com/maltzsama/sumeh/commit/fd4aa81899439286db7586848a2c87b1a43ccc32))

### Documentation

- Update remaining rule_model references
  ([`2e194d3`](https://github.com/maltzsama/sumeh/commit/2e194d3c7b53df32857c0fd169a7aea14b43b97e))

### Refactoring

- Keep rule_model import path as deprecated alias
  ([`e52d082`](https://github.com/maltzsama/sumeh/commit/e52d082869f7f39bb7a23c7c1ffabff9e3e796ba))

- Rename rule_model.py to rule_definition.py
  ([`c22992b`](https://github.com/maltzsama/sumeh/commit/c22992b5cb5ef871616e46264d995391c8c5b978))


## v3.0.0 (2026-06-15)

### Bug Fixes

- Pyspark replace coalesce with OR for multi-field completeness
  ([`5695591`](https://github.com/maltzsama/sumeh/commit/5695591b6a857c8e8bcc2eeb839fc0e3ee2ed64a))

### Chores

- Expand mypy ignore list and fix polars type annotation
  ([`1e16ded`](https://github.com/maltzsama/sumeh/commit/1e16ded5578b1442a554046b7b71a7f84183e068))

### Code Style

- Format code with ruff and fix blank lines
  ([`ad495f1`](https://github.com/maltzsama/sumeh/commit/ad495f18d3de3a2cc11c3bfdad1033e076274cac))

- Reorganize imports and fix module order
  ([`e29fc37`](https://github.com/maltzsama/sumeh/commit/e29fc376a703514b703677cb6ddf116579bd55b0))

### Continuous Integration

- Add CI workflow with Codecov integration
  ([`e6beaaa`](https://github.com/maltzsama/sumeh/commit/e6beaaa58bf13ecb39566338d76c2b156e2c4ec6))

- Add test gate before PyPI publish
  ([`beca5eb`](https://github.com/maltzsama/sumeh/commit/beca5ebcd33a3687fa11ab1a35229eaf222a2431))

- Add workflow_call to ci.yml and rename yaml → yml
  ([`4479834`](https://github.com/maltzsama/sumeh/commit/44798343a37af02bc81c7dd42115c5fdac0a1e2c))

- Remove pyflink from CI to fix build error
  ([`a19553a`](https://github.com/maltzsama/sumeh/commit/a19553ae8f7ae8b44a2936ae81c894fc574b0d8e))

- Replace uv with pip to fix CI cache errors
  ([`747a0aa`](https://github.com/maltzsama/sumeh/commit/747a0aa7091f39fbecc3e48ea6252ff289bc3130))

### Features

- Add PyFlink stream validator protocol
  ([`580e8da`](https://github.com/maltzsama/sumeh/commit/580e8da6aa0776ff37b2c855a84d4641b4dff091))

- Expand SQL engine coverage and fix manifest engine support
  ([`71b2ded`](https://github.com/maltzsama/sumeh/commit/71b2dedd31bf95ca26684f5bcb58192e076d8aa9))

### Refactoring

- Rename ray_data module to ray for consistency
  ([`7aecf16`](https://github.com/maltzsama/sumeh/commit/7aecf163c66d14f2ef19d1ba892532bf558dee2d))

### Testing

- Add comprehensive sql_core unit tests
  ([`7090acb`](https://github.com/maltzsama/sumeh/commit/7090acbbcde07dd77029d1bb2ec512f338da1b32))

### Breaking Changes

- Ray engine now imported as 'from sumeh import ray' instead of 'ray_data'


## v2.1.0 (2026-06-14)

### Documentation

- Expand README with comprehensive rule documentation and Why Sumeh section
  ([`cb91074`](https://github.com/maltzsama/sumeh/commit/cb9107464ef4f0719f27ec66d320fe4858e0a280))

### Features

- Add PEP 561 typing marker
  ([`3ea5333`](https://github.com/maltzsama/sumeh/commit/3ea5333ce8fd0b6b694d9ade1cf8890c54b5fa58))

- Improve type safety across DDL, rules, and SQL engines
  ([`981cfb8`](https://github.com/maltzsama/sumeh/commit/981cfb8923283ad0ce83edbb5af2378a238a25ff))

- Type safety improvements and SQL execution tracking
  ([`a85a7e0`](https://github.com/maltzsama/sumeh/commit/a85a7e008cf54dfe9d6ad20207bd98ebbbab7bbf))


## v2.0.1 (2026-03-10)

### Bug Fixes

- **polars**: Update deprecated Polars API and add missing unit tests
  ([`45adf0b`](https://github.com/maltzsama/sumeh/commit/45adf0b6c9bf2da6176138c6ff29b945f24efd61))

- **schema**: Correct type mapping logic and add comprehensive test suite
  ([`051df56`](https://github.com/maltzsama/sumeh/commit/051df563b34778806dd132d14f7d0a3f51b47c9e))

### Code Style

- Add missing blank lines and fix line break formatting
  ([`54c2a12`](https://github.com/maltzsama/sumeh/commit/54c2a124dd325334ed7ecf564399d1aaffb1894a))

### Continuous Integration

- Migrate build system from Poetry to Hatch
  ([`f4fff7b`](https://github.com/maltzsama/sumeh/commit/f4fff7bac5eed5895f55b4f1b4de5e62ab437cc3))

### Documentation

- Add Mermaid architecture diagram and API docstrings
  ([`4c54b20`](https://github.com/maltzsama/sumeh/commit/4c54b2094da10b3daaff6f23cfa39b17daf90a4a))

- Complete v2.0 documentation overhaul
  ([`1583ee6`](https://github.com/maltzsama/sumeh/commit/1583ee6163b9dbbd5feec42d28d29c15f989cf19))

### Testing

- Add comparator logic unit tests
  ([`5572ef4`](https://github.com/maltzsama/sumeh/commit/5572ef4a7495d25985c3b32a0ac3048948e9249a))

- Add core rule registry and rule model tests
  ([`b1d149d`](https://github.com/maltzsama/sumeh/commit/b1d149d6b7e29b6c1acee476bd3d6195db581181))

- Add global fixtures and CSV config tests for all rule categories
  ([`7161882`](https://github.com/maltzsama/sumeh/commit/7161882abc7caa3f057f3ab66b992f354e912495))

- Add OpenMetadata exporter unit tests
  ([`de5e791`](https://github.com/maltzsama/sumeh/commit/de5e791b53fda6ec263e156c652e44e481b2a548))

- Add pandas engine unit tests
  ([`e5477d9`](https://github.com/maltzsama/sumeh/commit/e5477d94280a690c4ff3ccbe955933017ff8f438))

- Add validation models unit tests
  ([`ff2840a`](https://github.com/maltzsama/sumeh/commit/ff2840a4af55e410b48df3eee6075a83713e45e0))

- **cli**: Add full test coverage for CLI commands (ddl, sql, validate)
  ([`e77d2e2`](https://github.com/maltzsama/sumeh/commit/e77d2e247505753d59d2e794d188e66c135e814d))

- **config**: Add validation tests for rules schema and rule dicts
  ([`7c1402e`](https://github.com/maltzsama/sumeh/commit/7c1402ea92d8d4b7de7d44641a33026e93287161))

- **duckdb**: Add full test coverage for SQL core and DuckDB engine
  ([`7f8c341`](https://github.com/maltzsama/sumeh/commit/7f8c34178c41d8b89a98188230bc4de181aebb6f))

- **generators**: Add comprehensive test suite for SQL DDL generation
  ([`ce5c302`](https://github.com/maltzsama/sumeh/commit/ce5c3023184ed9617696ddc07085f17f9b1d339d))

- **generators**: Add comprehensive tests for SQL transpiler
  ([`dfad1cc`](https://github.com/maltzsama/sumeh/commit/dfad1cc7f9f6c50cd948a866269e067814b105eb))

- **profiler**: Add comprehensive unit tests for DataProfiler
  ([`99b95b9`](https://github.com/maltzsama/sumeh/commit/99b95b9955ca9a3a13de000d9de439fbc8f6deb4))


## v2.0.0 (2026-03-09)

### Bug Fixes

- **pandas**: Resolve indexing mismatch when filling empty error lists
  ([`ea89997`](https://github.com/maltzsama/sumeh/commit/ea89997b96722db748caa8b963d82739b52a313f))

- **sql**: Ensure proper table identifier formatting and import structure
  ([`cb2de80`](https://github.com/maltzsama/sumeh/commit/cb2de8024a90b2c5cb8c45c78f3864eb0e138ba5))

### Build System

- **deps**: Update Python version to 3.10 and bump dependencies
  ([`9f9d32c`](https://github.com/maltzsama/sumeh/commit/9f9d32c0ba19160770b6e8a5e32487f94fc6193c))

### Chores

- Clean up pyproject.toml dependencies and extras
  ([`571aa3b`](https://github.com/maltzsama/sumeh/commit/571aa3b8ca7ca1f8c1f203fd98f270bb74a38242))

- Remove legacy monolithic engine
  ([`5c96bcc`](https://github.com/maltzsama/sumeh/commit/5c96bcca8f92b33b69099768fe85aefe6aac9204))

- Remove legacy monolithic engine files
  ([`a21b217`](https://github.com/maltzsama/sumeh/commit/a21b2172292a6f07c799fb80ea744e3e36f9cc39))

- **cleanup**: Remove empty baseline and sinks modules
  ([`53fffbf`](https://github.com/maltzsama/sumeh/commit/53fffbf61b86ae2859fb2e33e77d8969427e58c2))

- **tests**: Remove outdated v1.3.0 test suite
  ([`d7b2f21`](https://github.com/maltzsama/sumeh/commit/d7b2f21eca2576283f58a1cb7a6d8f9bc8e3bebb))

### Code Style

- Apply consistent code formatting across all modules
  ([`7db9778`](https://github.com/maltzsama/sumeh/commit/7db9778b8d3404d11bb4a46498432e9a7a1fe8e9))

- Fix formatting and imports across sink modules
  ([`aac1e9f`](https://github.com/maltzsama/sumeh/commit/aac1e9f76fbc21543e93fa4df4cc6c7d271fc412))

- Fix import ordering and remove unused imports across codebase
  ([`01d6c59`](https://github.com/maltzsama/sumeh/commit/01d6c59f5f6f9dd04f0a99c1f8dd1ed5825c1f24))

- Format code with consistent imports and line breaks
  ([`cbff8e0`](https://github.com/maltzsama/sumeh/commit/cbff8e0dfa3946e2a58b6091154262e51cb4c461))

- Normalize quotes and formatting across codebase
  ([`bbd15a3`](https://github.com/maltzsama/sumeh/commit/bbd15a3bc67d46d64558d4725cc81c0633954236))

### Documentation

- Update module docstrings and implement lazy engine loading
  ([`85aafaa`](https://github.com/maltzsama/sumeh/commit/85aafaa12a25428f9e501fb6537556ce6e793312))

- **init**: Shorten top-level engine exports comment
  ([`30d5173`](https://github.com/maltzsama/sumeh/commit/30d5173f8d223ead60273e5a2b458f3dac289452))

### Features

- Add auto-profiler, schema validation, and engine capabilities
  ([`6a47750`](https://github.com/maltzsama/sumeh/commit/6a477509457cab5ccdcf54d329e6c4ea05a7d211))

- Add AWS Athena SQL-based validation engine
  ([`7a2b018`](https://github.com/maltzsama/sumeh/commit/7a2b018ad1d78fd526d54e1e049085a7be6a6b48))

- Add CSV rule loader and SQL generators
  ([`32bee27`](https://github.com/maltzsama/sumeh/commit/32bee274f9c49802025cb03649694712c9d52e0d))

- Add DataFrame accessors to ValidationReport
  ([`5c426c5`](https://github.com/maltzsama/sumeh/commit/5c426c5010e2e9f152c77cffe3925eddf610f075))

- Add distributed Dask engine with lazy evaluation
  ([`976f2f3`](https://github.com/maltzsama/sumeh/commit/976f2f3a1671bace1eab7addb47c0b561054c84f))

- Add get_validation_sql helper to BigQuery and DuckDB engines
  ([`f304dc3`](https://github.com/maltzsama/sumeh/commit/f304dc320eea4fbaf5df2079b6da370d168fda0f))

- Add OpenMetadata sink with SinkProtocol
  ([`fe4a940`](https://github.com/maltzsama/sumeh/commit/fe4a9401750d5289c3c2beca177963da68d5f19a))

- Add PyFlink streaming validation engine
  ([`e62d2d5`](https://github.com/maltzsama/sumeh/commit/e62d2d55d85ed3bda8945ecb69d71ad86c736f2f))

- Add PySpark engine with pure Column API (zero UDFs)
  ([`f488d47`](https://github.com/maltzsama/sumeh/commit/f488d475b2526154df63d39941ca0bba45599309))

- Add rule validation and metadata preservation
  ([`0722918`](https://github.com/maltzsama/sumeh/commit/072291883a24ab1d73150c5e924984a78f2ec9ae))

- Add Snowflake engine with pure SQL validation
  ([`5c5d416`](https://github.com/maltzsama/sumeh/commit/5c5d4163c292d39f69afb4a20a699866434fa019))

- Add SQL generator for Flink validation queries
  ([`15df523`](https://github.com/maltzsama/sumeh/commit/15df523a331356547589ad65406824522aed9024))

- Add SQLCore-based BigQuery engine
  ([`00b6b23`](https://github.com/maltzsama/sumeh/commit/00b6b23499dd3b82db3f4fece34f58835b2a9e3f))

- Add Trino, Redshift, and Doris SQL engines
  ([`13a3d3e`](https://github.com/maltzsama/sumeh/commit/13a3d3e73c0ef8305da686adde9d1834888c6eb3))

- Complete analyzers with all date, comparison, and aggregation rules
  ([`02616fe`](https://github.com/maltzsama/sumeh/commit/02616fefb36a26d19e3d8a1deaf1f5efeaf687cf))

- Complete README rewrite and project restructure for v2.0 release
  ([`6ff4d39`](https://github.com/maltzsama/sumeh/commit/6ff4d39ac3e31c538ce69de9744012e851bca9ea))

- Expand PyFlink validation engine to full feature parity
  ([`c5840d4`](https://github.com/maltzsama/sumeh/commit/c5840d4348423d9d0d076c9d24ece04661486097))

- Implement DuckDB engine with SQLCore validation
  ([`8aef6a7`](https://github.com/maltzsama/sumeh/commit/8aef6a7c01551d1dd5328744498a0b54bdf288f9))

- **duckdb**: Add data bifurcation and standardize code formatting
  ([`b64bbc1`](https://github.com/maltzsama/sumeh/commit/b64bbc1bfd8aeca4846cc090d8854c6e34d3339a))

- **exporters**: Add IExporter protocol for pure metadata formatting
  ([`4866921`](https://github.com/maltzsama/sumeh/commit/4866921cd6d643889c8d821167093160e8a8a241))

- **init**: Replace dynamic engine loading with explicit imports for better IDE support
  ([`cfc3859`](https://github.com/maltzsama/sumeh/commit/cfc385938f8599c6005abf39f199e2c691b4f3f0))

- **polars**: Add Polars engine with optimized bulk error aggregation
  ([`6b337ef`](https://github.com/maltzsama/sumeh/commit/6b337ef748abcc1393a549a0aa8233ddde5352cd))

- **sumeh**: V2.0 rewrite with analyzer/constraint architecture
  ([`cc05b17`](https://github.com/maltzsama/sumeh/commit/cc05b17dc1b0ee3fdf4d3cddec103afcf5e10d06))

### Performance Improvements

- Optimize pandas and polars engines with bulk error aggregation
  ([`bba5d81`](https://github.com/maltzsama/sumeh/commit/bba5d818edba342170a0c0176b37ee7ed8cab333))

### Refactoring

- Remove OOM-prone ID collection from analyzers
  ([`d5b6401`](https://github.com/maltzsama/sumeh/commit/d5b640143ea7a68abf874ca5ad686f7463bac952))

- Simplify Ray Data engine implementation
  ([`4e753d9`](https://github.com/maltzsama/sumeh/commit/4e753d914af0afd167fefc6988b3ebb9fe9c9b30))

- Split CLI into modular command files
  ([`29253e3`](https://github.com/maltzsama/sumeh/commit/29253e32a447dc1ddbf6da31d7a1aa8fd7a5c40b))

- **core**: Consolidate protocols and remove dead code
  ([`ef6b43e`](https://github.com/maltzsama/sumeh/commit/ef6b43e5cd3b1384b1a1d2b23cce8b6dcdd45262))

- **core**: Rename RuleDef to RuleDefinition for consistency
  ([`c54432c`](https://github.com/maltzsama/sumeh/commit/c54432c194383fa4759e6779483058ddb5c29f1d))

- **core**: Reorganize core module structure for better maintainability
  ([`79a3298`](https://github.com/maltzsama/sumeh/commit/79a32983a025fd09c3315e03dfe1b5670a11f747))

- **engines**: Simplify engine package exports
  ([`deb9c45`](https://github.com/maltzsama/sumeh/commit/deb9c45dc33f7b96851521d2052d7564c5449700))

- **models**: Remove duplicate SinkResult class
  ([`a8579bb`](https://github.com/maltzsama/sumeh/commit/a8579bb358cc49c1874a2f3cc94d3e679de47158))

- **polars**: Use consistent timestamp and simplify error aggregation
  ([`c57fd5e`](https://github.com/maltzsama/sumeh/commit/c57fd5e98ac11b9ba4c2c0e421db44e7ca92cbae))

- **profiler**: Clean up DataProfiler with better docs and safety checks
  ([`3ba2565`](https://github.com/maltzsama/sumeh/commit/3ba25657471378ae72765bab6627ec747ba7b900))


## v1.3.0 (2025-10-16)

### Bug Fixes

- Dask dependancie error
  ([`f8c1b62`](https://github.com/maltzsama/sumeh/commit/f8c1b62a09c2e503c8d342a27092fc82ea15e59b))

### Code Style

- Improve readability with standardized line breaks and spacing
  ([`a220071`](https://github.com/maltzsama/sumeh/commit/a220071979be0b9444da74e598519de3b0caae86))

- Standardize and clean up import ordering
  ([`99cc1ae`](https://github.com/maltzsama/sumeh/commit/99cc1ae5b36c4013e7762855455f60beb71e77b0))

### Continuous Integration

- Simplify Poetry install by using `--all-extras` in publish workflow
  ([`a8d59b3`](https://github.com/maltzsama/sumeh/commit/a8d59b32559d51e6d279d174278d677de383a7cf))

### Features

- Add full BigQuery table-level validation support and unify rule model across engines
  ([`af58f5c`](https://github.com/maltzsama/sumeh/commit/af58f5cc9c877b14e1544537455f8fc27801126f))

- Enhance DuckDB detection and refactor Pandas date checks
  ([`39a64ca`](https://github.com/maltzsama/sumeh/commit/39a64ca9547ffcdca772f2add84a4dfbacb9d81f))

- Enhance rule parsing and standardize rule usage in engines
  ([`945ae8b`](https://github.com/maltzsama/sumeh/commit/945ae8bc98fe25fb0c0406acca9450d228c36ec6))

- Refactor validation engine to use RuleDef model and fix ambiguity issues
  ([`808ff22`](https://github.com/maltzsama/sumeh/commit/808ff222254484a1387a901966f25761f1a9edb0))

- Standardize aggregation checks and implement multi-level validation
  ([`bc56830`](https://github.com/maltzsama/sumeh/commit/bc5683029991f84bf25fb3f788a40fffcd37d181))

- Unify table-level validation engine interface across all backends
  ([`e1234fa`](https://github.com/maltzsama/sumeh/commit/e1234fa615227af4e722866d84e243edabcace16))

- **core**: Implement Dispatcher pattern for core modules
  ([`13a4349`](https://github.com/maltzsama/sumeh/commit/13a43495cb5c5902bf53724b9c58e23345d7c4c5))

- **duckdb**: Enhance validation dispatchers, add robust error handling & input checks**
  ([`82c4274`](https://github.com/maltzsama/sumeh/commit/82c427413d76c97db722fde9673790c1f9c37e61))

### Refactoring

- Clean up and organize imports across core modules and engines
  ([`7953b20`](https://github.com/maltzsama/sumeh/commit/7953b20899bfb9b37b68325b56ddd4304fa6a681))

- Introduce RuleDef model and registry for configuration
  ([`90522e5`](https://github.com/maltzsama/sumeh/commit/90522e52aa8dc146f4b1eef805bb2c60b6f05720))

- Remove obsolete extract_params test and align test suite with current codebase_
  ([`5bfc07b`](https://github.com/maltzsama/sumeh/commit/5bfc07b7c45098db01c7eaf0df4037176705e051))

- Standardize code formatting and improve error handling in BigQuery engine
  ([`20c994a`](https://github.com/maltzsama/sumeh/commit/20c994ad953d09b6877e543e75adeb41afd3944c))

- Unify and modernize configuration dispatchers with clear, consistent API
  ([`8915815`](https://github.com/maltzsama/sumeh/commit/8915815e87407cc369368cbfeff3b7ae0653fde2))

- Unify date validation aliases across all engines for consistency
  ([`7becdd5`](https://github.com/maltzsama/sumeh/commit/7becdd5285f803f8fbf5dc59721670b48f6f5e3b))

- **cli**: Migrate CLI implementation from argparse to Typer
  ([`e161748`](https://github.com/maltzsama/sumeh/commit/e161748a4493dfe52216c14313c5bde731412f3e))

- **pyspark**: Standardize validation functions and remove legacy logic
  ([`fc03b78`](https://github.com/maltzsama/sumeh/commit/fc03b78e2713b9432c33a31659c283a6f520dcde))


## v1.2.0 (2025-10-09)

### Chores

- **deps**: Update AWS, caching, and core dependencies
  ([`e6821e0`](https://github.com/maltzsama/sumeh/commit/e6821e03c02aa435a901a09239c0bc9a1e2250d2))

### Documentation

- Show private members in MkDocs API documentation
  ([`3f447e5`](https://github.com/maltzsama/sumeh/commit/3f447e54308c001a628daa494822949a21e29da0))

### Features

- **bigquery**: Implement native Data Quality validation and summarization
  ([`eeaf615`](https://github.com/maltzsama/sumeh/commit/eeaf615fb5040d093a70e58cec8730dab271c8eb))

- **bigquery**: Rewrite validation to use 100% SQLGlot and improve docs
  ([`5ad0d7f`](https://github.com/maltzsama/sumeh/commit/5ad0d7f760ae07a86c482144c58fa2438b068971))


## v1.1.0 (2025-10-08)

### Features

- **schema**: Decouple schema extraction and improve validation output
  ([`852c36b`](https://github.com/maltzsama/sumeh/commit/852c36b2205385dbe0a6946341ba7428b6254ae2))

### Refactoring

- **core, duckdb**: Minor cleanup and improved schema error formatting
  ([`cfbb695`](https://github.com/maltzsama/sumeh/commit/cfbb695f08f969c25682eec86f4de6b7e4f671d7))


## v1.0.1 (2025-10-08)

### Bug Fixes

- Correctly parse field lists and handle complex string inputs
  ([`66a5a39`](https://github.com/maltzsama/sumeh/commit/66a5a393705c149c9b8c7cbb1fd91545295813f7))


## v1.0.0 (2025-10-08)

### Bug Fixes

- Sync version numbers with latest release tag
  ([`b65b420`](https://github.com/maltzsama/sumeh/commit/b65b42082290d3d1f462292c2f1b6ac99b868c05))


## v1.0.0-rc.1 (2025-10-07)

### Bug Fixes

- **engines**: Correct inverse logic for comparison validation functions
  ([`64dd3da`](https://github.com/maltzsama/sumeh/commit/64dd3da6a99b2cdb73384bc23a84f50b41a89f54))

### Build System

- Update pyproject.toml with complete metadata
  ([`03f4fd2`](https://github.com/maltzsama/sumeh/commit/03f4fd23ad610aff264447ee75b3b351ec778059))

### Continuous Integration

- Adopt Trusted Publishers for PyPI deployment and refactor release flow
  ([`e507717`](https://github.com/maltzsama/sumeh/commit/e5077175e51797b12dafe6d08e4f0fb0c7778830))

- Fix on ci/cd deployment
  ([`420454f`](https://github.com/maltzsama/sumeh/commit/420454f7ed6854a90268cece69aeda10d5ae7958))

- **config**: Add python-semantic-release configuration
  ([`95b3113`](https://github.com/maltzsama/sumeh/commit/95b311390e95f73db7749ecca253e9d522ebcfb2))

- **workflow**: Configure conditional PyPI publishing for releases
  ([`72f3bb6`](https://github.com/maltzsama/sumeh/commit/72f3bb6db37d9132f5b5906f873684b569ea3f01))

### Documentation

- Improve configuration examples and workflow clarity
  ([`bf09a5f`](https://github.com/maltzsama/sumeh/commit/bf09a5f2e27401b9fa2049867448de557ae48a61))

- Update documentation structure following module refactoring
  ([`f938382`](https://github.com/maltzsama/sumeh/commit/f9383828c1aa9aa0877e8d0503c4bed95030629f))

### Features

- Add Schema Validation feature and various data source support
  ([`4415c92`](https://github.com/maltzsama/sumeh/commit/4415c920224e7dfe7c91013b059b1400ad0129c8))

- Centralized schema definition using Schema Registry
  ([`53ee185`](https://github.com/maltzsama/sumeh/commit/53ee185602f121f46f8399582b9716c83dfe71ed))

- Implement interactive Streamlit dashboard for validation results
  ([`7c9804a`](https://github.com/maltzsama/sumeh/commit/7c9804adaf243b7c04a48989592506adba233c5a))

- Introduce Databricks rule source and refine configuration methods
  ([`03ef55c`](https://github.com/maltzsama/sumeh/commit/03ef55c0d6ebb1a81a5bebc32ca2d76b3f92329c))

- **ci**: Major package refactoring, automate PyPI publishing, and enhance SQL connections
  ([`69bd9c7`](https://github.com/maltzsama/sumeh/commit/69bd9c7d65a0b01ca17f7776f4bf30559da54913))

- **cli**: Add SQL DDL generation for 8 database dialects
  ([`82ca12c`](https://github.com/maltzsama/sumeh/commit/82ca12cdaca563b527199eecbbdfc2f081b6611b))

- **dashboard**: Rework Streamlit dashboard with advanced visuals and filters
  ([`64dd3da`](https://github.com/maltzsama/sumeh/commit/64dd3da6a99b2cdb73384bc23a84f50b41a89f54))

### Refactoring

- General code cleanup and API simplification
  ([`99368aa`](https://github.com/maltzsama/sumeh/commit/99368aa8b001cebe9f6ab47326ac821a94d51943))

- Make schema lookup flexible and enhance security checks
  ([`ee2b41d`](https://github.com/maltzsama/sumeh/commit/ee2b41de96b1ab28b5cd51a8ab2562654cc5956f))

- **core, cli**: Introduce core utility modules and prepare for 'validate' command
  ([`7911465`](https://github.com/maltzsama/sumeh/commit/791146565bb0c6d78ea25479e653e4f97493b944))

- **core, config**: Standardize config/schema API and enforce required parameters
  ([`75614bc`](https://github.com/maltzsama/sumeh/commit/75614bc74c1a2697d3045eaea02aa0c9b036ac0b))


## v0.3.0 (2025-05-16)

### Bug Fixes

- **dask_engine**: Invert validation logic to flag non-compliant records
  ([`2a76fe7`](https://github.com/maltzsama/sumeh/commit/2a76fe7152270647fcdbdf9e2cbc4ebb09fcd810))

### Code Style

- Apply code formatting and cleanup across core and engine files
  ([`dd0a0ad`](https://github.com/maltzsama/sumeh/commit/dd0a0ad16761d76a5c6abddc45ef1d2bcf131353))

- Clean up whitespace and formatting in test files
  ([`aa47a97`](https://github.com/maltzsama/sumeh/commit/aa47a973a101fd3befaa66419e94d86bbf9d798a))

### Documentation

- Complete Pandas engine docstrings and enhance core module documentation
  ([`65d5110`](https://github.com/maltzsama/sumeh/commit/65d511065f37b22ddd6d61a50422152d57935af4))

- Enhance documentation and reorganize validation rules
  ([`0873ca3`](https://github.com/maltzsama/sumeh/commit/0873ca3412dd0d0a2bb0d13c11edbddcceee5fc8))

- **polars_engine**: Add comprehensive docstrings for data quality functions
  ([`dcc93c5`](https://github.com/maltzsama/sumeh/commit/dcc93c532ba1e418fb8b534646138792b0bb3bc5))

### Features

- Add 'is_in' and 'not_in' rule aliases to engines
  ([`b522cb0`](https://github.com/maltzsama/sumeh/commit/b522cb08fb6259fb1af45a086818e651c80a3dcc))

- Add comprehensive date and numeric validation functions to pandas engine
  ([`c23d513`](https://github.com/maltzsama/sumeh/commit/c23d5133c80992c300a610ebb77083957bb805a4))

- Add date and numeric validation functions to Polars engine
  ([`2675e84`](https://github.com/maltzsama/sumeh/commit/2675e840a86c5dafc3b78b133c7471cbd312c001))

- Improve date and numeric validation rules in DuckDB engine
  ([`6de088c`](https://github.com/maltzsama/sumeh/commit/6de088c728cf5eba92cf66f664e5002628fccb0c))

- **dask**: Implement numeric threshold and detailed date/weekday validation rules
  ([`522d332`](https://github.com/maltzsama/sumeh/commit/522d33210f40e769c6fd59a1985f8e8e0e0dfd21))

- **duckdb**: Implement numeric threshold and detailed date/weekday validation rules
  ([`8112e96`](https://github.com/maltzsama/sumeh/commit/8112e96e37c603566cd470e05c1b1888178eaced))

- **pandas**: Add new engine for Pandas DataFrames with comprehensive rule support
  ([`d31234b`](https://github.com/maltzsama/sumeh/commit/d31234b6df94f7240fd25bb4aed000d9ff5ff47a))

- **pyspark**: Implement numeric threshold and detailed date validation rules
  ([`073c0ad`](https://github.com/maltzsama/sumeh/commit/073c0ad73e65494a7cf189d9759b94afca6ff24e))


## v0.2.6 (2025-05-16)

### Documentation

- Add docstrings for date validation rules in Dask and DuckDB engines
  ([`42cb80a`](https://github.com/maltzsama/sumeh/commit/42cb80a2ce0e183b5bbb9db5225c562f2d954f23))

### Features

- **dask**: Implement date validation rules and add dedicated tests
  ([`0a719d4`](https://github.com/maltzsama/sumeh/commit/0a719d440c9ffb63f1de42344690f1f2a74b9d2a))

- **duckdb**: Implement date and additional validation rules
  ([`d45afc8`](https://github.com/maltzsama/sumeh/commit/d45afc874303f982d8e819365685265ea7935382))

- **polars**: Implement multiple validation rules and enhance documentation
  ([`fc83ae6`](https://github.com/maltzsama/sumeh/commit/fc83ae6c927f8a7fb2573d6f1c39aa9042b7f1b9))


## v0.2.5 (2025-05-16)

### Documentation

- Update README with logo path and completed tasks
  ([`85fcc94`](https://github.com/maltzsama/sumeh/commit/85fcc940e918f190df99da0bd085a937455714e7))


## v0.2.4 (2025-05-16)

### Chores

- Version
  ([`92fa3c5`](https://github.com/maltzsama/sumeh/commit/92fa3c5ee63d70233cec60fee72e7458c96952e4))

### Features

- Add quickstart guide and list supported validation rules
  ([`d307c85`](https://github.com/maltzsama/sumeh/commit/d307c85be7310dabc69b1ca2e723df36885f6810))


## v0.2.0 (2025-04-29)

- Initial Release
