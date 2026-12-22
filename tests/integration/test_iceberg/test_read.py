"""
Regression tests for reading Iceberg tables written by Spark into a REST catalog.

Covers GitHub issue #1271: Iceberg reads must apply delete files and skip
DELETED manifest entries, or reject unsupported layouts with a clear error
instead of silently returning deleted rows.

The tests create real tables with Spark/Iceberg and then query them through a
Proton external-stream Iceberg database:

  * v2 append baseline
  * v2 copy-on-write delete and update
  * v2 merge-on-read position delete
  * v2 merge-on-read equality delete
  * v3 append-only and v3 deletion vector (deletion vectors require Iceberg >= 1.11)

Each delete layout must either return the correct rows or fail with a clear
NOT_IMPLEMENTED/unsupported error.
"""

import glob
import logging
import os
import re

import pytest
from pyspark.sql import SparkSession

from helpers.client import QueryRuntimeException
from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_access_key, minio_secret_key
from helpers.iceberg import (
    ICEBERG_WAREHOUSE,
    ExternalIcebergCluster,
    catalog_url,
    create_namespace,
    current_snapshot,
    get_table_info,
    is_external_iceberg_env,
    proton_catalog_url,
    table_manifest_entries,
    wait_for_http,
)

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
REPO_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "../../.."))

ICEBERG_NAMESPACE = "iceberg_read"
MINIO_REGION = "us-east-1"

# Remove these skips when implementing the #1271 fix.
_SKIP_1271_DELETES = (
    "Skipped until #1271 is fixed: Iceberg row-level deletes / DELETED "
    "manifest entries are not handled yet"
)
_SKIP_1271_V3 = (
    "Skipped until #1271 is fixed: Iceberg format-version 3 / deletion "
    "vectors are not handled yet"
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def started_cluster():
    if is_external_iceberg_env():
        cluster = ExternalIcebergCluster()
        try:
            cluster.wait_until_ready()
            url = catalog_url(cluster)
            create_namespace(url, ICEBERG_NAMESPACE)
            _create_iceberg_database(
                cluster.instances["node1"], url, ICEBERG_NAMESPACE
            )
            yield cluster
        finally:
            cluster.shutdown()
        return

    cluster = ClickHouseCluster(__file__)
    cluster.add_instance(
        "node1",
        main_configs=["configs/config.d/s3_url_mapper.xml"],
        with_minio=True,
        with_iceberg_rest=True,
        config_root_name="proton",
    )
    try:
        logging.info("Starting cluster...")
        cluster.start()

        url = catalog_url(cluster)
        wait_for_http(f"{url}/v1/config")
        create_namespace(url, ICEBERG_NAMESPACE)
        _create_iceberg_database(cluster.instances["node1"], url, ICEBERG_NAMESPACE)
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(scope="module")
def spark(started_cluster):
    jars, packages, _ = _spark_iceberg_config()

    warehouse_dir = os.path.join(
        REPO_ROOT, "tmp", "spark-warehouse-iceberg-read"
    )
    os.makedirs(warehouse_dir, exist_ok=True)

    url = catalog_url(started_cluster)
    minio_endpoint = f"http://{started_cluster.minio_ip}:{started_cluster.minio_port}"

    builder = (
        SparkSession.builder.appName("test_iceberg_read")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.rest.type", "rest")
        .config("spark.sql.catalog.rest.uri", url)
        .config("spark.sql.catalog.rest.warehouse", ICEBERG_WAREHOUSE)
        .config(
            "spark.sql.catalog.rest.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.sql.catalog.rest.s3.endpoint", minio_endpoint)
        .config("spark.sql.catalog.rest.s3.path-style-access", "true")
        .config("spark.sql.catalog.rest.s3.access-key-id", minio_access_key)
        .config("spark.sql.catalog.rest.s3.secret-access-key", minio_secret_key)
        .config("spark.sql.catalog.rest.s3.region", MINIO_REGION)
        .config("spark.sql.catalog.rest.client.region", MINIO_REGION)
        .config("spark.sql.defaultCatalog", "rest")
    )
    if jars:
        builder = builder.config("spark.jars", ",".join(jars))
    if packages:
        builder = builder.config("spark.jars.packages", packages)

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


# ---------------------------------------------------------------------------
# Spark / Iceberg helpers
# ---------------------------------------------------------------------------


def _spark_iceberg_config():
    """Return (jars, packages, runtime_version) needed to run Iceberg in Spark.

    Newer integration runners already contain the Iceberg Spark runtime on
    Spark's classpath. Older images have it in the Ivy cache, and as a last
    resort we let Ivy resolve the matching runtime.
    """
    import pyspark

    spark_home = os.environ.get("SPARK_HOME")
    pyspark_version = pyspark.__version__
    major, minor = (int(part) for part in pyspark_version.split(".")[:2])
    major_minor = f"{major}.{minor}"
    scala = "2.13" if major >= 4 else "2.12"
    fallback_version = "1.11.0" if major >= 4 else "1.5.2"

    classpath_dirs = {
        os.path.realpath(os.path.join(os.path.dirname(pyspark.__file__), "jars"))
    }
    if spark_home:
        classpath_dirs.add(os.path.realpath(os.path.join(spark_home, "jars")))

    def _runtime_version(name):
        match = re.search(
            r"iceberg-spark-runtime-[^-]+-(\d+\.\d+\.\d+)\.jar$", name
        )
        if not match:
            return None
        return tuple(int(part) for part in match.group(1).split("."))

    def _is_v2_aws_bundle(name):
        lowered = name.lower()
        return "iceberg-aws-bundle" in lowered or (
            "awssdk" in lowered and "bundle" in lowered
        )

    classpath_entries = []
    for directory in classpath_dirs:
        if os.path.isdir(directory):
            classpath_entries.extend(
                (entry, directory) for entry in os.listdir(directory)
            )

    has_v2_aws_bundle = any(
        _is_v2_aws_bundle(entry) for entry, _ in classpath_entries
    )
    for entry, _ in classpath_entries:
        if entry.endswith(".jar") and "iceberg-spark-runtime-" in entry:
            runtime_version = _runtime_version(entry)
            if (
                has_v2_aws_bundle
                or runtime_version is None
                or runtime_version < (1, 4)
            ):
                return [], None, runtime_version
            version = ".".join(str(part) for part in runtime_version)
            return (
                [],
                f"org.apache.iceberg:iceberg-aws-bundle:{version}",
                runtime_version,
            )

    search_dirs = [
        "/root/.ivy2/jars",
        os.path.expanduser("~/.ivy2/jars"),
    ]
    iceberg_runtime = None
    auxiliary_jars = []
    for directory in search_dirs:
        if not os.path.isdir(directory):
            continue
        if iceberg_runtime is None:
            matches = sorted(
                glob.glob(
                    os.path.join(
                        directory, f"*iceberg-spark-runtime-{major_minor}_*.jar"
                    )
                )
            )
            if matches:
                iceberg_runtime = matches[0]
        for pattern in (
            "*iceberg-aws-bundle*.jar",
            "*awssdk*bundle*.jar",
        ):
            auxiliary_jars.extend(glob.glob(os.path.join(directory, pattern)))

    if iceberg_runtime is not None:
        runtime_version = _runtime_version(os.path.basename(iceberg_runtime))
        jars = [iceberg_runtime] + sorted(set(auxiliary_jars))
        packages = None
        if (
            runtime_version is not None
            and runtime_version >= (1, 4)
            and not any(
                _is_v2_aws_bundle(os.path.basename(path))
                for path in auxiliary_jars
            )
        ):
            version = ".".join(str(part) for part in runtime_version)
            packages = f"org.apache.iceberg:iceberg-aws-bundle:{version}"
        return jars, packages, runtime_version

    packages = (
        f"org.apache.iceberg:iceberg-spark-runtime-{major_minor}_{scala}:{fallback_version},"
        f"org.apache.iceberg:iceberg-aws-bundle:{fallback_version}"
    )
    return (
        [],
        packages,
        tuple(int(part) for part in fallback_version.split(".")),
    )


def _create_iceberg_database(node, url, namespace):
    node.query(f"DROP DATABASE IF EXISTS {namespace} SYNC")
    node.query(
        f"""
        CREATE DATABASE {namespace}
        ENGINE = Iceberg('{proton_catalog_url(url)}')
        SETTINGS
            warehouse = '{ICEBERG_WAREHOUSE}',
            use_environment_credentials = 0,
            credential = '{minio_access_key}:{minio_secret_key}',
            storage_endpoint = '{ICEBERG_WAREHOUSE}'
        """
    )


def _full_table(table):
    return f"rest.{ICEBERG_NAMESPACE}.{table}"


def _create_table(spark, table, columns, properties):
    full = _full_table(table)
    spark.sql(f"DROP TABLE IF EXISTS {full}")
    spark.sql(
        f"CREATE TABLE {full} ({columns}) USING iceberg "
        f"TBLPROPERTIES ({properties})"
    )


def _table_layout(cluster, table):
    info = get_table_info(catalog_url(cluster), ICEBERG_NAMESPACE, table)
    manifests = table_manifest_entries(cluster.minio_client, info)
    entries = [
        entry for _, _, manifest_entries in manifests for entry in manifest_entries
    ]
    return info, manifests, entries


def _supports_equality_delete_writer(spark):
    try:
        spark._jvm.org.apache.iceberg.data.GenericFileWriterFactory.Builder
        return True
    except Exception:
        return False


def _write_equality_delete(
    spark, cluster, table, field_name, value
):
    """Write a real equality-delete file and commit it to the Spark table.

    Spark SQL does not expose equality-delete writes, so use Iceberg's Java
    writer API through Py4J.
    """
    jvm = spark._jvm
    minio_endpoint = f"http://{cluster.minio_ip}:{cluster.minio_port}"

    props = jvm.java.util.HashMap()
    for key, val in {
        "uri": catalog_url(cluster),
        "warehouse": ICEBERG_WAREHOUSE,
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "s3.endpoint": minio_endpoint,
        "s3.path-style-access": "true",
        "s3.access-key-id": minio_access_key,
        "s3.secret-access-key": minio_secret_key,
        "s3.region": MINIO_REGION,
        "client.region": MINIO_REGION,
        "client.endpoint": minio_endpoint,
    }.items():
        props.put(key, val)

    iceberg_catalog = jvm.org.apache.iceberg.CatalogUtil.loadCatalog(
        "org.apache.iceberg.rest.RESTCatalog",
        "rest",
        props,
        spark._jsc.hadoopConfiguration(),
    )
    iceberg_table = iceberg_catalog.loadTable(
        jvm.org.apache.iceberg.catalog.TableIdentifier.parse(
            f"{ICEBERG_NAMESPACE}.{table}"
        )
    )

    delete_schema = iceberg_table.schema().select(
        jvm.java.util.Collections.singletonList(field_name)
    )
    field_id = delete_schema.findField(field_name).fieldId()
    equality_ids = jvm.java.lang.reflect.Array.newInstance(
        jvm.java.lang.Integer.TYPE, 1
    )
    jvm.java.lang.reflect.Array.setInt(equality_ids, 0, field_id)

    writer_factory = (
        jvm.org.apache.iceberg.data.GenericFileWriterFactory.Builder(iceberg_table)
        .deleteFileFormat(jvm.org.apache.iceberg.FileFormat.PARQUET)
        .equalityFieldIds(equality_ids)
        .equalityDeleteRowSchema(delete_schema)
        .build()
    )
    output_factory = (
        jvm.org.apache.iceberg.io.OutputFileFactory.builderFor(
            iceberg_table, 0, 1
        )
        .format(jvm.org.apache.iceberg.FileFormat.PARQUET)
        .operationId("equality-delete")
        .build()
    )
    writer = writer_factory.newEqualityDeleteWriter(
        output_factory.newOutputFile(), iceberg_table.spec(), None
    )
    record = jvm.org.apache.iceberg.data.GenericRecord.create(delete_schema)
    record.setField(field_name, value)
    writer.write(record)
    writer.close()

    delete_file = writer.toDeleteFile()
    iceberg_table.newRowDelta().addDeletes(delete_file).commit()
    return delete_file.path()


# ---------------------------------------------------------------------------
# Proton query helpers
# ---------------------------------------------------------------------------


def _query_rows(node, table):
    result = node.query(
        f"SELECT id, value FROM {ICEBERG_NAMESPACE}.{table} ORDER BY id"
    )
    return result.strip().splitlines()


def _assert_clear_unsupported_error(exc):
    text = str(exc)
    lowered = text.lower()
    markers = (
        "not_implemented",
        "not implemented",
        "not supported",
        "unsupported",
    )
    assert any(marker in lowered for marker in markers), (
        "Expected either the correct rows or a clear NOT_IMPLEMENTED/unsupported "
        f"error, got: {text}"
    )


def _assert_rows_or_clear_unsupported(node, table, expected_rows):
    try:
        rows = _query_rows(node, table)
    except QueryRuntimeException as exc:
        _assert_clear_unsupported_error(exc)
    else:
        assert rows == expected_rows, (
            f"Expected rows {expected_rows} or a clear unsupported error, got {rows}"
        )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_v2_append_baseline(started_cluster, spark):
    """Sanity check: a Spark-written v2 append table is readable with all rows."""
    table = "v2_append"
    _create_table(
        spark,
        table,
        "id bigint, value string",
        "'format-version'='2'",
    )
    spark.sql(
        f"INSERT INTO {_full_table(table)} VALUES (1, 'a'), (2, 'b')"
    )

    info, _, entries = _table_layout(started_cluster, table)
    assert info["metadata"]["format-version"] == 2
    assert entries and all(entry["status"] == 1 for entry in entries)

    node = started_cluster.instances["node1"]
    assert _query_rows(node, table) == ["1\ta", "2\tb"]


@pytest.mark.skip(reason=_SKIP_1271_DELETES)
def test_v2_copy_on_write_delete(started_cluster, spark):
    """A copy-on-write delete must not scan the DELETED old data file (#1271)."""
    table = "v2_cow_delete"
    _create_table(
        spark,
        table,
        "id bigint, value string",
        "'format-version'='2'",
    )
    spark.sql(f"INSERT INTO {_full_table(table)} VALUES (1, 'a'), (2, 'b')")
    spark.sql(f"DELETE FROM {_full_table(table)} WHERE id = 1")

    info, manifests, entries = _table_layout(started_cluster, table)
    assert info["metadata"]["format-version"] == 2
    assert any(
        entry["status"] == 2 and entry["data_file"]["content"] == 0
        for entry in entries
    ), "Expected a DELETED data-file manifest entry after copy-on-write delete"
    assert any(manifest["deleted_files_count"] > 0 for manifest, _, _ in manifests)
    assert not any(entry["data_file"]["content"] != 0 for entry in entries)

    node = started_cluster.instances["node1"]
    _assert_rows_or_clear_unsupported(node, table, ["2\tb"])


@pytest.mark.skip(reason=_SKIP_1271_DELETES)
def test_v2_copy_on_write_update(started_cluster, spark):
    """A copy-on-write update must not scan both versions of the rewritten file."""
    table = "v2_cow_update"
    _create_table(
        spark,
        table,
        "id bigint, value string",
        "'format-version'='2'",
    )
    spark.sql(f"INSERT INTO {_full_table(table)} VALUES (1, 'a'), (2, 'b')")
    spark.sql(
        f"UPDATE {_full_table(table)} SET value = 'updated' WHERE id = 1"
    )

    info, _, entries = _table_layout(started_cluster, table)
    assert info["metadata"]["format-version"] == 2
    assert any(
        entry["status"] == 2 and entry["data_file"]["content"] == 0
        for entry in entries
    ), "Expected a DELETED data-file manifest entry after copy-on-write update"
    assert not any(entry["data_file"]["content"] != 0 for entry in entries)

    node = started_cluster.instances["node1"]
    _assert_rows_or_clear_unsupported(node, table, ["1\tupdated", "2\tb"])


@pytest.mark.skip(reason=_SKIP_1271_DELETES)
def test_v2_merge_on_read_position_delete(started_cluster, spark):
    """Position delete files must be applied or explicitly rejected (#1271)."""
    table = "v2_mor_position_delete"
    _create_table(
        spark,
        table,
        "id bigint, value string",
        "'format-version'='2', 'write.delete.mode'='merge-on-read'",
    )
    spark.sql(f"INSERT INTO {_full_table(table)} VALUES (1, 'a'), (2, 'b')")
    spark.sql(f"DELETE FROM {_full_table(table)} WHERE id = 1")

    info, _, entries = _table_layout(started_cluster, table)
    assert info["metadata"]["format-version"] == 2
    delete_entries = [
        entry for entry in entries if entry["data_file"]["content"] == 1
    ]
    assert delete_entries, "Expected a position-delete manifest entry"
    assert delete_entries[0]["data_file"]["file_format"].upper() == "PARQUET"
    summary = current_snapshot(info)["summary"]
    assert int(summary.get("total-position-deletes", "0")) >= 1

    node = started_cluster.instances["node1"]
    _assert_rows_or_clear_unsupported(node, table, ["2\tb"])


@pytest.mark.skip(reason=_SKIP_1271_DELETES)
def test_v2_merge_on_read_equality_delete(started_cluster, spark):
    """Equality delete files must be applied or explicitly rejected (#1271)."""
    if not _supports_equality_delete_writer(spark):
        pytest.skip(
            "Installed Iceberg Spark runtime does not expose an equality-delete writer"
        )
    table = "v2_mor_equality_delete"
    # Spark does not write equality deletes, so use int for Py4J record values.
    _create_table(
        spark,
        table,
        "id int, value string",
        "'format-version'='2'",
    )
    spark.sql(f"INSERT INTO {_full_table(table)} VALUES (1, 'a'), (2, 'b')")
    _write_equality_delete(spark, started_cluster, table, "id", 1)

    info, _, entries = _table_layout(started_cluster, table)
    assert info["metadata"]["format-version"] == 2
    equality_entries = [
        entry for entry in entries if entry["data_file"]["content"] == 2
    ]
    assert equality_entries, "Expected an equality-delete manifest entry"
    assert list(equality_entries[0]["data_file"]["equality_ids"]) == [1]
    summary = current_snapshot(info)["summary"]
    assert int(summary.get("total-equality-deletes", "0")) >= 1

    node = started_cluster.instances["node1"]
    _assert_rows_or_clear_unsupported(node, table, ["2\tb"])


def test_v3_append_only(started_cluster, spark):
    """A v3 table without deletion vectors must be readable or clearly rejected (#1271)."""
    _, _, runtime_version = _spark_iceberg_config()
    if runtime_version is not None and runtime_version < (1, 8):
        pytest.skip(
            f"Iceberg Spark runtime {runtime_version} does not write format-version 3 tables"
        )

    table = "v3_append"
    try:
        _create_table(
            spark,
            table,
            "id bigint, value string",
            "'format-version'='3'",
        )
    except Exception as exc:  # pragma: no cover - depends on runtime version
        message = str(exc).lower()
        if (
            "version 3" in message
            or "format version" in message
            or "unsupported" in message
        ):
            pytest.skip(
                f"Installed Spark/Iceberg runtime cannot create v3 tables: {exc}"
            )
        raise

    spark.sql(f"INSERT INTO {_full_table(table)} VALUES (1, 'a'), (2, 'b')")
    info, _, entries = _table_layout(started_cluster, table)
    assert info["metadata"]["format-version"] == 3
    assert entries and all(entry["data_file"]["content"] == 0 for entry in entries)

    node = started_cluster.instances["node1"]
    _assert_rows_or_clear_unsupported(node, table, ["1\ta", "2\tb"])


@pytest.mark.skip(reason=_SKIP_1271_V3)
def test_v3_deletion_vector(started_cluster, spark):
    """v3 deletion vectors must be applied or rejected with a clear error (#1271)."""
    _, _, runtime_version = _spark_iceberg_config()
    if runtime_version is not None and runtime_version < (1, 11):
        pytest.skip(
            f"Iceberg Spark runtime {runtime_version} does not write v3 deletion "
            "vectors (requires Iceberg >= 1.11)"
        )

    table = "v3_deletion_vector"
    try:
        _create_table(
            spark,
            table,
            "id bigint, value string",
            "'format-version'='3', 'write.delete.mode'='merge-on-read'",
        )
    except Exception as exc:  # pragma: no cover - depends on runtime version
        message = str(exc).lower()
        if (
            "version 3" in message
            or "format version" in message
            or "unsupported" in message
        ):
            pytest.skip(
                f"Installed Spark/Iceberg runtime cannot create v3 tables: {exc}"
            )
        raise

    spark.sql(f"INSERT INTO {_full_table(table)} VALUES (1, 'a'), (2, 'b')")
    spark.sql(f"DELETE FROM {_full_table(table)} WHERE id = 1")

    info, _, entries = _table_layout(started_cluster, table)
    assert info["metadata"]["format-version"] == 3
    deletion_vectors = [
        entry
        for entry in entries
        if entry["data_file"].get("referenced_data_file")
    ]
    assert deletion_vectors, "Expected a v3 deletion-vector manifest entry"
    vector_file = deletion_vectors[0]["data_file"]
    assert vector_file["content"] == 1
    assert vector_file["file_format"].upper() == "PUFFIN"
    assert vector_file.get("content_offset") is not None
    assert vector_file.get("content_size_in_bytes", 0) > 0
    summary = current_snapshot(info)["summary"]
    assert int(summary.get("total-delete-files", "0")) >= 1

    node = started_cluster.instances["node1"]
    _assert_rows_or_clear_unsupported(node, table, ["2\tb"])