# Iceberg integration tests

All Iceberg integration tests live in this directory. The local workflow is:

1. start MinIO and the Iceberg REST catalog with Docker Compose;
2. start the locally compiled Proton binary from `build/`;
3. run all suites, one suite, or individual tests with `pytest` on the host.

`pytest` and Spark run on the host; they talk to MinIO/REST on localhost and
to the locally compiled Proton binary over HTTP (`127.0.0.1:3218`).

Files in this directory:

- `test_read.py` — reading Spark-written Iceberg tables (v2/v3 layouts,
  deletes, updates, deletion vectors).
- `test_sink.py` — writing to Iceberg from external streams and inspecting
  the catalog/object storage metadata produced by commits.
- `helpers/iceberg.py` — shared helpers (in `tests/integration/helpers/`) for
  catalog access, Avro/manifest decoding, and the external local environment.
- `docker-compose.yml` — MinIO and Iceberg REST catalog services used in local
  mode.
- `local-proton.sh` — starts/stops the locally compiled Proton binary with a
  generated config for the tests.

> **Pending fixes:** The regression tests for
> [#1270](https://github.com/timeplus-io/proton/issues/1270) and
> [#1271](https://github.com/timeplus-io/proton/issues/1271) are currently
> marked with `@pytest.mark.skip`. Remove those skip markers when implementing
> the fixes. The v2/v3 append baseline tests remain active.

## Prerequisites (one-time setup)

- Docker Desktop running (for MinIO and the Iceberg REST catalog).
- A compiled Proton server binary from this worktree:
  `build/programs/stripped/bin/proton` (preferred) or
  `build/programs/proton`. Build it with the usual `build.sh` / `ninja`
  workflow before running the tests.
- Python 3.9+ and Java 17 (`java -version`; Spark 4 requires Java 17).
- Local Python packages for pytest, MinIO, Avro, and PySpark.

From the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install --upgrade pip
python3 -m pip install \
  pytest \
  pytest-timeout \
  pyspark \
  requests \
  minio \
  avro \
  docker \
  dict2xml \
  kazoo \
  urllib3
```

The read tests use `pyspark` 4.x and the Iceberg Spark runtime. On a fresh
machine, the first Spark run downloads the Iceberg runtime jars
(`iceberg-spark-runtime-4.0_2.13:1.11.0` and `iceberg-aws-bundle:1.11.0`) from
Maven Central, so network access is required once. The jars are then cached
under the Ivy directory for the installed PySpark version.

If Apache Spark cannot find Java automatically, set `JAVA_HOME` to a Java 17
installation, for example (adjust to your JDK 17 path):

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@17   # Homebrew on Apple Silicon
```

## Step 1 — Start MinIO and Iceberg REST with Docker Compose

From the repository root:

```bash
cd tests/integration/test_iceberg
docker compose up -d
docker compose ps
```

This starts only the storage/catalog services:

| Service | Host endpoint | Purpose |
|---|---|---|
| `minio1` | `http://127.0.0.1:9001` | S3-compatible object storage (`minio` / `minio123`) |
| `iceberg_rest` | `http://127.0.0.1:8181` | Iceberg REST catalog (`warehouse = s3://root/iceberg`) |
| `minio-init` | — | One-shot init container that creates the `root` and `root2` buckets |

Expected: `minio1` and `iceberg_rest` are Up, and `minio-init` has exited
with code 0. The `minio-init` exit is expected; it only creates the buckets.

To reset MinIO and the REST catalog state:

```bash
docker compose down -v
docker compose up -d
```

## Step 2 — Start the locally compiled Proton binary

Make sure the Proton binary from this worktree is built, then start it from
`tests/integration/test_iceberg`:

```bash
./local-proton.sh start
./local-proton.sh status
```

The script:

- uses `build/programs/stripped/bin/proton` by default, falling back to
  `build/programs/proton`; override with `PROTON_BIN=/path/to/proton`;
- generates a local config from `programs/server/embedded.xml` under
  `<repo>/tmp/iceberg-proton/` with:
  - HTTP interface `http://127.0.0.1:3218` used by pytest,
  - native TCP port `127.0.0.1:8463`,
  - `url_scheme_mappers` mapping `s3://` to `http://127.0.0.1:9001/{bucket}`,
  - DDL permissions for the `default` test user;
- starts the binary in daemon mode, writes its PID under
  `<repo>/tmp/iceberg-proton/proton.pid`, and waits for HTTP readiness;
- writes logs to `<repo>/tmp/iceberg-proton/data/var/log/proton-server/`.

The `url_scheme_mappers` entry is still required: Iceberg metadata and manifest
files contain `s3://root/...` paths, and Proton's default `s3://` mapping
targets AWS S3. `storage_endpoint` alone does not rewrite those manifest/data
URIs to MinIO. Removing the mapper makes reads attempt
`https://root.s3.<region>.amazonaws.com/...` and fail with `S3_ERROR`.

After rebuilding Proton, restart the server to load the new binary:

```bash
./local-proton.sh restart
```

Other helper commands:

```bash
./local-proton.sh stop    # stop the local Proton binary
./local-proton.sh clean   # stop and remove tmp/iceberg-proton/
```

## Step 3 — Run the tests with pytest

From `tests/integration`:

```bash
cd tests/integration
export ICEBERG_TEST_EXTERNAL=1
```

`ICEBERG_TEST_EXTERNAL=1` tells the fixtures to use the running MinIO/REST
services and the local Proton binary on localhost instead of starting their own
`ClickHouseCluster` containers.

### Run all Iceberg test suites

```bash
pytest -s --timeout=900 test_iceberg
```

This runs `test_read.py` and `test_sink.py`.

### Run one suite

```bash
pytest -s --timeout=900 test_iceberg/test_read.py
pytest -s --timeout=900 test_iceberg/test_sink.py
```

### Run one specific test

```bash
pytest -s --timeout=900 \
  -k test_v2_copy_on_write_delete \
  test_iceberg/test_read.py

pytest -s --timeout=900 \
  -k test_iceberg_sink_manifest_length_matches_manifest_object \
  test_iceberg/test_sink.py
```

The same commands work without `export`:

```bash
ICEBERG_TEST_EXTERNAL=1 pytest -s --timeout=900 test_iceberg
```

## Adding new tests

- Add tests to the file matching the area (reading or writing/sink). If a new
  area is large enough to deserve its own module, create `test_<area>.py` in
  this directory. Every `test_*` function is collected.
- Reuse the module-scoped `started_cluster` fixture pattern from `test_read.py`
  or `test_sink.py`. It must support both modes:
  - **External local mode** (`ICEBERG_TEST_EXTERNAL=1`): instantiate
    `ExternalIcebergCluster` from `helpers/iceberg.py`, call
    `wait_until_ready()`, and yield it (call `shutdown()` in a `finally`).
  - **Cluster mode** (default): start a `ClickHouseCluster(__file__)` with
    `with_minio=True`, `with_iceberg_rest=True`, and the needed
    `configs/config.d/*.xml` files.
- For tests that create Iceberg tables with Spark, reuse the `spark` fixture
  pattern in `test_read.py` (REST catalog plus MinIO/S3 settings) and depend on
  `started_cluster`.
- Use a namespace/table name unique to the test or module so parallel or
  repeated runs do not collide, and drop/recreate what the test owns.
- Query Proton through `node.query(...)`; read catalog metadata with
  `get_table_info`, and inspect manifests/Avro files with the helpers in
  `helpers/iceberg.py` (`current_snapshot`, `manifest_list_entries`,
  `table_manifest_entries`, `header_int`, `read_avro`, ...). Add reusable
  helpers there rather than duplicating them in test modules.
- Derive values that vary between runs (manifest sizes, snapshot IDs, file
  paths, ports) from the catalog or MinIO instead of hard-coding them.
- Guard tests that need a newer Spark/Iceberg runtime with
  `pytest.skip(...)` when the capability is unavailable.
- If a new test needs a new environment variable, read it in
  `helpers/iceberg.py` (or the test fixture) with an appropriate default and
  document it in the environment table below.
- Run the new test in external mode and, if applicable, verify it still works
  with the default `ClickHouseCluster` path.

## Maintaining the existing test suites

- Keep both fixture paths working. Changes to fixtures, `helpers/iceberg.py`,
  `docker-compose.yml`, or `local-proton.sh` must preserve external local
  mode (`ICEBERG_TEST_EXTERNAL=1`) and the default cluster mode.
- Keep the environment defaults in `helpers/iceberg.py`, `local-proton.sh`,
  and `docker-compose.yml` in sync with each other and with the table below.
  Ports, bucket names, and endpoints live in those files, not in tests.
- Keep test data isolated: each test should create/populate its own table and
  not depend on state left by another test. Reset catalog state with
  `docker compose down -v` when in doubt.
- Do not hard-code runtime-dependent values (manifest sizes, snapshot IDs,
  counts of files) in assertions; compute them from the catalog/MinIO response.
  Keep assertions on semantic outcomes (returned rows, manifest entry
  status/content, header metadata).
- Preserve the skip guards for optional runtime features (v3 tables,
  deletion vectors, equality-delete writer). Remove the `#1270` / `#1271`
  pending-fix skip markers in `test_sink.py` and `test_read.py` when those
  issues are fixed.
- Keep temporary runtime files under the repo's `tmp/` directory (for example
  `tmp/iceberg-proton/`, `tmp/spark-warehouse-iceberg-read/`), never `/tmp`.
- Update this README when you change services, ports, config generation,
  environment variables, or run commands.

## Environment overrides

Defaults match this directory's `docker-compose.yml` and `local-proton.sh`.
Override them if you change ports or service locations:

| Variable | Default | Meaning |
|---|---|---|
| `ICEBERG_TEST_EXTERNAL` | unset | Set to `1` to use the running MinIO/REST services and local Proton binary |
| `ICEBERG_TEST_CATALOG_URL` | `http://127.0.0.1:8181` | REST catalog URL seen by host pytest/Spark |
| `ICEBERG_TEST_PROTON_HTTP_URL` | `http://127.0.0.1:3218` | Local Proton HTTP URL seen by host pytest |
| `ICEBERG_TEST_PROTON_CATALOG_URL` | same as `ICEBERG_TEST_CATALOG_URL` | Optional override for the catalog URL used in Proton SQL |
| `ICEBERG_TEST_MINIO_ENDPOINT` | `127.0.0.1:9001` | MinIO endpoint seen by host pytest/Spark (and by `local-proton.sh` URL mapping) |
| `ICEBERG_TEST_HOST_ALIAS` | `127.0.0.1` | Host alias used by the conflict-retry proxy test |
| `PROTON_BIN` | auto-detected under `build/programs/` | Compiled Proton binary started by `local-proton.sh` |
| `ICEBERG_PROTON_HTTP_PORT` | `3218` | HTTP port set by `local-proton.sh`; update `ICEBERG_TEST_PROTON_HTTP_URL` to match |
| `ICEBERG_PROTON_TCP_PORT` | `8463` | Native TCP port set by `local-proton.sh` |
| `ICEBERG_PROTON_RUNTIME_DIR` | `<repo>/tmp/iceberg-proton` | Config/data/log directory used by `local-proton.sh` |

## Troubleshooting

- **`Cannot find compiled Proton binary`**
  Build Proton in this worktree so `build/programs/stripped/bin/proton` (or
  `build/programs/proton`) exists, or run with
  `PROTON_BIN=/path/to/compiled/proton ./local-proton.sh start`.

- **`docker compose up` reports `minio-init` exited**
  Check the exit code. `Exited (0)` is expected after it creates the `root` and
  `root2` buckets.

- **`Not enough privileges` / `CREATE DATABASE` denied**
  `local-proton.sh` generates a config that grants the `default` user access
  management. If you changed the config/binary, restart from a clean runtime:
  ```bash
  ./local-proton.sh clean
  ./local-proton.sh start
  ```

- **`Namespace ... does not exist in the catalog`**
  Make sure the Compose REST catalog is running on `127.0.0.1:8181` and that
  `ICEBERG_TEST_CATALOG_URL` / `ICEBERG_TEST_PROTON_CATALOG_URL` match the
  catalog address reachable by the local Proton binary.

- **Tests try to start Docker containers instead of using the running environment**
  `ICEBERG_TEST_EXTERNAL=1` is not set. Export it before running `pytest`.

- **Port already in use on 9001 / 8181 / 3218 / 8463**
  Stop the conflicting service or change the port:
  - Compose ports: edit `docker-compose.yml`; update `ICEBERG_TEST_CATALOG_URL`
    or `ICEBERG_TEST_MINIO_ENDPOINT`.
  - Local Proton ports: set `ICEBERG_PROTON_HTTP_PORT` / `ICEBERG_PROTON_TCP_PORT`
    for `local-proton.sh`, and set matching `ICEBERG_TEST_PROTON_HTTP_URL`
    (and `ICEBERG_TEST_PROTON_CATALOG_URL` if needed).

- **Spark fails to resolve Iceberg jars / `NoClassDefFoundError`**
  The first run needs network access to Maven Central to download the Iceberg
  Spark runtime, or pre-populate the local Ivy cache. Confirm Java 17 is on
  `PATH` or set `JAVA_HOME`.

- **v3 / equality-delete tests are skipped**
  Check the skip reason printed by pytest. Use a recent PySpark/Spark 4 setup
  with Iceberg >= 1.11 for complete coverage. Confirm Java 17 is available.

- **`Docker containters(...) are running before tests run` warning**
  This warning comes from the shared integration-test `conftest.py` because
  the MinIO/REST Compose services are intentionally already running. It is
  harmless in local mode.

- **Proton exited before becoming ready**
  Inspect the logs printed by `local-proton.sh`, or check:
  ```bash
  tail -n 100 ../../../tmp/iceberg-proton/startup.log
  tail -n 100 ../../../tmp/iceberg-proton/data/var/log/proton-server/proton-server.err.log
  ```

- **Stale state after changing Proton builds**
  Restart Proton to load the rebuilt binary and reset Docker-backed catalog
  state if needed:
  ```bash
  ./local-proton.sh restart
  docker compose down -v
  docker compose up -d
  ```

## Cleanup

From `tests/integration/test_iceberg`:

```bash
./local-proton.sh clean     # stops Proton and removes tmp/iceberg-proton
docker compose down -v      # removes MinIO and REST catalog state
```

Remove the Spark warehouse directory created by the read tests if desired:

```bash
rm -rf ../../../tmp/spark-warehouse-iceberg-read
```