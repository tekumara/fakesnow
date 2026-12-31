# fakesnow ❄️

[![ci](https://github.com/tekumara/fakesnow/actions/workflows/ci.yml/badge.svg)](https://github.com/tekumara/fakesnow/actions/workflows/ci.yml)
[![release](https://github.com/tekumara/fakesnow/actions/workflows/release.yml/badge.svg)](https://github.com/tekumara/fakesnow/actions/workflows/release.yml)
[![PyPI](https://img.shields.io/pypi/v/fakesnow?color=violet)](https://pypi.org/project/fakesnow/)
[![PyPI - Downloads](https://img.shields.io/pypi/dm/fakesnow?color=violet)](https://pypi.org/project/fakesnow/)

A Snowflake emulator to run, mock and test Snowflake databases locally.

## Usage

fakesnow offers two approaches for faking Snowflake: [in-process patching](#in-process-patching-python) of the Snowflake Connector for Python or a [standalone HTTP server](#run-fakesnow-as-a-server) for use with connectors from any language.

### In-process patching (Python)

Install:

```
pip install fakesnow
```

To run script.py with patching:

```shell
fakesnow script.py
```

Or a module, eg: pytest

```shell
fakesnow -m pytest
```

`fakesnow` executes `fakesnow.patch` before running the script or module.

#### Use fakesnow.patch in your code

Alternatively, use fakesnow.patch in your code:

```python
import fakesnow
import snowflake.connector

with fakesnow.patch():
    conn = snowflake.connector.connect()

    print(conn.cursor().execute("SELECT 'Hello fake world!'").fetchone())
```

#### What gets patched

The following standard imports are automatically patched:

- `import snowflake.connector.connect`
- `import snowflake.connector.pandas_tools.write_pandas`

Patching only applies to the current Python process. If a subprocess is spawned it won't be patched. For subprocesses, or for non-Python clients, use the server instead.

#### Handling "from ... import" Statements

To patch modules that use the `from ... import` syntax, you need to manually specify them, eg: if _mymodule.py_ contains:

```python
from snowflake.connector.pandas_tools import write_pandas
```

Then patch it using:

```python
with fakesnow.patch("mymodule.write_pandas"):
    ...
```

#### Database Persistence

By default, databases are in-memory and will be lost when the process ends. To persist databases between processes, specify a databases path:

```python
with fakesnow.patch(db_path="databases/"):
    ...
```

### Run fakesnow as a server

For scenarios where patching won't work (like subprocesses or non-Python clients), you can run fakesnow as an HTTP server.

#### From the command line

Using [uv](https://docs.astral.sh/uv/):

```
uvx 'fakesnow[server]' -s
```

Or from within a virtualenv that has `fakesnow[server]` installed:

```
fakesnow -s
```

By default the server listens on a random available port. Use `-p` to specify a port.

Using docker, fakesnow server is configured to run on port 64616:

```shell
docker run -p 64616:64616 ghcr.io/tekumara/fakesnow:latest
```

#### Within your python program

```python
import fakesnow
import snowflake.connector

# Start the fakesnow server in a context manager
# This yields connection kwargs (host, port, etc.)
with fakesnow.server() as conn_kwargs:
    # Connect to the fakesnow server using the yielded kwargs
    with snowflake.connector.connect(**conn_kwargs) as conn:
        print(conn.cursor().execute("SELECT 'Hello fake server!'").fetchone())

    # The server is automatically stopped when exiting the context manager
```

This starts an HTTP server in its own thread listening for requests on a random available port.

##### Server Configuration Options

To specify a port for the server:

```python
with fakesnow.server(port=12345) as conn_kwargs:
    ...
```

By default, the server uses a single in-memory database for its lifetime. To configure database persistence or isolation:

```python
# Databases will be saved to the "databases/" directory
with fakesnow.server(session_parameters={"FAKESNOW_DB_PATH": "databases/"}):
    ...

# Each connection gets its own isolated in-memory database
with fakesnow.server(session_parameters={"FAKESNOW_DB_PATH": ":isolated:"}):
    ...
```

#### Connecting from non-Python clients

The server is available via HTTP and accepts any username/password/account combination, eg:

```
user: fake
password: snow
account: fakesnow
host: 127.0.0.1
port: <port number from server startup>
protocol: http
```

Additional parameters that may be helpful:

- Session parameter `CLIENT_OUT_OF_BAND_TELEMETRY_ENABLED` set to `false`
- Network timeout set to 1 second (since retries aren't needed in testing)

#### Key-pair authentication

Unlike password logins, [key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth)
is checked: the client's JWT must be signed by the private key paired with a public key registered
for that user, so a test can assert that an invalid key pair is rejected. Register a key the same
way as on Snowflake, with the PEM delimiters removed and the lines joined:

```sql
CREATE USER my_user;
ALTER USER my_user ADD KEY PAIR my_key PUBLIC_KEY='MIIBIjANBgkqh...';
```

`ROLE_RESTRICTION`, `DAYS_TO_EXPIRY` and `COMMENT` are accepted, and an expired key pair can't
authenticate. `SHOW USER KEY PAIRS FOR USER my_user` lists a user's key pairs with their
fingerprints, and `ALTER USER my_user REMOVE KEY PAIR my_key` unregisters one. A user's key pairs
go with it when it is dropped or replaced.

The legacy properties work too:

```sql
ALTER USER my_user SET RSA_PUBLIC_KEY='MIIBIjANBgkqh...';
```

`RSA_PUBLIC_KEY_2` is supported as well, so both keys authenticate during a rotation, and
`DESC USER my_user` reports `RSA_PUBLIC_KEY_FP` to verify a key was registered. A user with no
registered public key cannot log in with a key pair. Note that users live in the server's
database, so a client registering a key must not be using an isolated database
(`FAKESNOW_DB_PATH` set to `:isolated:`).

Not supported: `MODIFY KEY PAIR` and `ROTATE KEY PAIR` (both raise), the 10 key pairs per user
limit, and `ROLE_RESTRICTION` is recorded but not enforced, because fakesnow has no privilege
model. fakesnow has no session user either, so the user must be named: `SHOW USER KEY PAIRS`
needs its `FOR USER` clause, and the key pair commands need the user name they allow to be
omitted.

#### Snowflake SQL API v2

The server also supports the Snowflake SQL API v2 for single statements. Requests require a `Bearer` header, but Fakesnow does not validate the token. Example:

```sh
curl -X POST http://127.0.0.1:64616/api/v2/statements \
  -H 'Authorization: Bearer fake' \
  -H 'Content-Type: application/json' \
  -d '{"statement":"select 1 as value"}'
```

Each newly submitted statement uses a fresh session against the server's
shared in-memory database. Connector sessions configured with `FAKESNOW_DB_PATH` are not shared with the v2 API.

#### Connecting from the Snowflake CLI

Update Snowflake's [config.toml](https://docs.snowflake.com/en/developer-guide/snowflake-cli/connecting/configure-cli):

```toml
[connections.fakesnow]
host = "localhost"
port = <port number from server startup>
account = "fakesnow"
user = "fake"
password = "snow"
protocol = "http"
```

> [!WARNING]
> Make sure to add the `protocol = http` for Fakesnow compatibility.

Use the `-c` flag to specify the above connection: `snow sql -c fakesnow -q "SELECT 'Hello World' as greeting"`.

Or set the default value using `set-default`:

```sql
$ snow connection set-default fakesnow
Default connection set to: fakesnow
$ snow sql -q "SELECT 'Hello World' as greeting"
SELECT 'Hello World' as greeting
+-------------+
| GREETING    |
|-------------|
| Hello World |
+-------------+
```

#### Connecting from Java

The official [snowflake-jdbc](https://github.com/snowflakedb/snowflake-jdbc) driver connects to the server unmodified:

```
jdbc:snowflake://<host>:<port>/?ssl=off&account=fakesnow&db=<database>&schema=<schema>
```

Two things to watch out for:

- Keep `account` in the URL. Without it the driver derives the account from the host, which fails for hosts that have no account part, eg: `localhost`.
- Run the JVM with `--add-opens=java.base/java.nio=ALL-UNNAMED`, otherwise the Arrow bundled in snowflake-jdbc can't initialise and queries fail with `ExceptionInInitializerError`.

Using [Testcontainers](https://testcontainers.com):

```java
@Container
static final GenericContainer<?> fakesnow =
    new GenericContainer<>("ghcr.io/tekumara/fakesnow:latest").withExposedPorts(64616);

String url = "jdbc:snowflake://" + fakesnow.getHost() + ":" + fakesnow.getMappedPort(64616)
    + "/?ssl=off&account=fakesnow&db=db1&schema=schema1";
```

### pytest fixtures

fakesnow provides [fixtures](fakesnow/fixtures.py) for easier test integration. Add them in _conftest.py_:

```python
pytest_plugins = "fakesnow.fixtures"
```

To autouse the fixture you can wrap it like this in _conftest.py_:

```python
from typing import Iterator

import pytest

pytest_plugins = "fakesnow.fixtures"


@pytest.fixture(scope="session", autouse=True)
def setup(_fakesnow_session: None) -> Iterator[None]:
    # the standard imports are now patched
    # Add any additional setup here
    yield
    # Add any teardown here
```

For code that uses `from ... import` statements:

```python
from typing import Iterator

import fakesnow
import pytest

pytest_plugins = "fakesnow.fixtures"


@pytest.fixture(scope="session", autouse=True)
def _fakesnow_session() -> Iterator[None]:
    with fakesnow.patch("mymodule.write_pandas"):
        yield
```

#### server fixture

To start a fakesnow server instance, enable the plugin in _conftest.py_:

```python
pytest_plugins = "fakesnow.fixtures"
```

And then use the `fakesnow_server` session fixture like this:

```python
import snowflake.connector


def test_with_server(fakesnow_server: dict):
    # fakesnow_server contains connection kwargs (host, port, etc.)
    with snowflake.connector.connect(**fakesnow_server) as conn:
        conn.cursor().execute("SELECT 1")
        assert conn.cursor().fetchone() == (1,)
```

## Implementation coverage

Fully supported:

- Standard SQL operations and cursors
- Information schema queries
- Multiple databases
- [Parameter binding](https://docs.snowflake.com/en/user-guide/python-connector-example#binding-data) in queries
- Table comments
- Pandas integration including [write_pandas(..)](https://docs.snowflake.com/en/user-guide/python-connector-api#write_pandas)
- Result batch retrieval via [get_result_batches()](https://docs.snowflake.com/en/user-guide/python-connector-api#get_result_batches)
- HTTP server for non-Python connectors
- [Key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth) against the HTTP server

Partially supported:

- Date functions
- Regular expression functions
- Semi-structured data operations
- Tags
- User management
- Stages and PUT
- Named file formats
- `COPY INTO` from S3 sources and stages, see [COPY INTO](#copy-into)

Not yet implemented:

- [Access control](https://docs.snowflake.com/en/user-guide/security-access-control-overview)
- [Stored procedures](https://docs.snowflake.com/en/sql-reference/stored-procedures)

For more detail see the [test suite](tests/).

## Caveats

- Row ordering is non-deterministic and may differ from Snowflake unless you fully specify the ORDER BY clause.
- fakesnow supports a more liberal SQL dialect than actual Snowflake. This means some queries that work with fakesnow might not work with a real Snowflake instance.
- The Go driver cannot safely upload wildcard paths to the HTTP server: its presigned URL
  requests can identify different files as the same file. fakesnow rejects Go `PUT` source
  paths containing `*`, `?` or `[` to prevent misrouting or overwriting files. Upload one
  file at a time using paths without these characters. Other clients are unaffected.

## COPY INTO

`COPY INTO` can be used from S3 sources and stages. By default the standard AWS credential chain will be used. If you are getting an HTTP 403 or need to provide alternative S3 credentials you can use the duckdb [CREATE SECRET](https://duckdb.org/docs/stable/extensions/httpfs/s3api) statement. For an example of creating a secret to use a moto S3 endpoint see `s3_client` in [conftest.py](tests/conftest.py#L80)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for instructions on getting started with development and contributing to this project.
