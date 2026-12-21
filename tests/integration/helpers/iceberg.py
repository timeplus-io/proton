"""Helpers for Iceberg integration tests backed by a REST catalog and MinIO."""

import io
import json
import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import warnings

import avro.datafile
import avro.io
import requests
from minio import Minio

from helpers.client import QueryRuntimeException
from helpers.config_cluster import minio_access_key, minio_secret_key

# Shared MinIO warehouse settings; keep in sync with docker-compose.yml,
# local-proton.sh, and the test_iceberg config files.
MINIO_BUCKET = "root"
ICEBERG_WAREHOUSE = f"s3://{MINIO_BUCKET}/iceberg"


def wait_for_http(url, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                response.read()
            return
        except Exception:
            time.sleep(1)
    raise RuntimeError(f"Service at {url} did not become ready within {timeout}s")


def catalog_url(cluster):
    return f"http://{cluster.iceberg_rest_ip}:{cluster.iceberg_rest_port}"


def create_namespace(catalog_url, namespace):
    req = urllib.request.Request(
        f"{catalog_url.rstrip('/')}/v1/namespaces",
        data=json.dumps({"namespace": [namespace]}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            response.read()
    except urllib.error.HTTPError as exc:
        if exc.code != 409:  # 409 = namespace already exists
            raise


def get_table_info(catalog_url, namespace, table):
    url = f"{catalog_url.rstrip('/')}/v1/namespaces/{namespace}/tables/{table}"
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.loads(response.read().decode())


def current_snapshot(table_info):
    metadata = table_info["metadata"]
    current_snapshot_id = metadata.get("current-snapshot-id")
    if current_snapshot_id is None:
        raise AssertionError(f"Table has no current snapshot: {metadata.get('location')}")
    for snapshot in metadata.get("snapshots", []):
        if snapshot["snapshot-id"] == current_snapshot_id:
            return snapshot
    raise AssertionError(f"Current snapshot {current_snapshot_id} not found in metadata")


def split_s3_uri(uri):
    if not uri.startswith("s3://"):
        raise ValueError(f"Unsupported URI, expected s3://: {uri}")
    bucket, sep, key = uri[len("s3://") :].partition("/")
    if not sep or not bucket or not key:
        raise ValueError(f"Malformed s3:// URI: {uri}")
    return bucket, key


def read_s3_bytes(minio_client, uri):
    bucket, key = split_s3_uri(uri)
    response = minio_client.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def read_avro(minio_client, uri):
    """Decode an Iceberg Avro metadata file stored on S3.

    Returns (records, header_metadata) where header_metadata has the Iceberg
    file-level metadata keys (for example snapshot-id, sequence-number) decoded
    to strings. Avro-internal keys such as avro.schema are omitted.
    """
    data = read_s3_bytes(minio_client, uri)
    with warnings.catch_warnings():
        # Iceberg encodes maps with a logical type unknown to python-avro.
        warnings.simplefilter("ignore")
        reader = avro.datafile.DataFileReader(io.BytesIO(data), avro.io.DatumReader())
        try:
            records = list(reader)
            metadata = {}
            for key, value in reader.meta.items():
                if isinstance(key, bytes):
                    key = key.decode()
                if key.startswith("avro.") or key == "iceberg.schema":
                    continue
                if isinstance(value, bytes):
                    value = value.decode()
                metadata[key] = value
        finally:
            reader.close()
    return records, metadata


def manifest_list_entries(minio_client, table_info):
    """Return (manifest_list_entries, header_metadata, current_snapshot)."""
    snapshot = current_snapshot(table_info)
    entries, header = read_avro(minio_client, snapshot["manifest-list"])
    return entries, header, snapshot


def read_manifest(minio_client, manifest_uri):
    return read_avro(minio_client, manifest_uri)


def table_manifest_entries(minio_client, table_info):
    """Return [(manifest_list_entry, manifest_header, manifest_entries)]."""
    manifest_list, _, _ = manifest_list_entries(minio_client, table_info)
    result = []
    for manifest_list_entry in manifest_list:
        entries, header = read_manifest(minio_client, manifest_list_entry["manifest_path"])
        result.append((manifest_list_entry, header, entries))
    return result


def header_int(header, key):
    value = header.get(key)
    logging.debug("Avro header %s=%r", key, value)
    if value is None or value == "null":
        return None
    return int(value)


# ---------------------------------------------------------------------------
# Running against a manually started local environment (for example the
# docker-compose.yml in test_iceberg/)
# ---------------------------------------------------------------------------


def is_external_iceberg_env():
    return os.environ.get("ICEBERG_TEST_EXTERNAL", "").lower() in (
        "1",
        "true",
        "yes",
    )


def proton_catalog_url(host_catalog_url):
    """Return the catalog URL as used in SQL executed by Proton.

    Normally Proton runs as a local host binary and can use the same localhost
    catalog URL as pytest. An explicit ICEBERG_TEST_PROTON_CATALOG_URL override
    can be used when Proton runs in a separate network namespace.
    """
    if not is_external_iceberg_env():
        return host_catalog_url
    override = os.environ.get("ICEBERG_TEST_PROTON_CATALOG_URL")
    if not override:
        return host_catalog_url
    parsed = urllib.parse.urlparse(host_catalog_url)
    if parsed.hostname in ("127.0.0.1", "localhost", "::1"):
        return override
    return host_catalog_url


class ExternalProtonInstance:
    """Minimal instance facade that executes SQL over Proton's HTTP port."""

    external_host_alias = os.environ.get(
        "ICEBERG_TEST_HOST_ALIAS", "127.0.0.1"
    )

    def __init__(self, http_url):
        self.http_url = http_url.rstrip("/")
        # Reuse one HTTP session so `SET ...` queries affect later queries,
        # matching sequential queries sent through the native client.
        self.session_id = f"iceberg-tests-{uuid.uuid4().hex}"

    def _query_params(self, settings=None, database=None, query_id=None):
        params = {
            "session_id": self.session_id,
            "session_timeout": "3600",
        }
        if database:
            params["database"] = database
        if query_id:
            params["query_id"] = query_id
        if settings:
            for key, value in settings.items():
                params[key] = str(value)
        return params or None

    def query(
        self,
        sql,
        stdin=None,
        timeout=None,
        settings=None,
        user=None,
        password=None,
        database=None,
        host=None,
        ignore_error=False,
        query_id=None,
    ):
        try:
            response = requests.post(
                f"{self.http_url}/",
                data=sql.encode("utf-8"),
                params=self._query_params(settings, database, query_id),
                timeout=timeout or 600,
            )
        except requests.RequestException as exc:
            if ignore_error:
                return ""
            raise QueryRuntimeException(
                f"Failed to connect to Proton at {self.http_url}: {exc}",
                1,
                str(exc),
            ) from exc

        if response.status_code >= 400:
            if ignore_error:
                return response.text
            raise QueryRuntimeException(
                f"Query failed with HTTP {response.status_code}: {response.text}",
                response.status_code,
                response.text,
            )
        return response.text

    def query_and_get_error(self, sql, **kwargs):
        try:
            self.query(sql, **kwargs)
        except QueryRuntimeException as exc:
            return str(exc)
        raise QueryRuntimeException("Expected query to fail but it succeeded", 0, "")

    def wait_until_ready(self, timeout=120):
        deadline = time.time() + timeout
        last_error = None
        while time.time() < deadline:
            try:
                result = self.query("SELECT 1", timeout=5)
                if result.strip().startswith("1"):
                    return
            except Exception as exc:
                last_error = exc
                time.sleep(1)
        raise RuntimeError(
            f"Proton at {self.http_url} did not become ready: {last_error}"
        )


class ExternalIcebergCluster:
    """Cluster-like facade for Compose services plus a local Proton binary.

    Environment overrides (all optional):
      ICEBERG_TEST_CATALOG_URL          host REST catalog URL
                                        (default http://127.0.0.1:8181)
      ICEBERG_TEST_PROTON_HTTP_URL      host Proton HTTP URL
                                        (default http://127.0.0.1:3218)
      ICEBERG_TEST_PROTON_CATALOG_URL   REST catalog URL used by Proton when
                                        it runs outside the host namespace
                                        (default: host catalog URL)
      ICEBERG_TEST_MINIO_ENDPOINT       host MinIO host:port
                                        (default 127.0.0.1:9001)
      ICEBERG_TEST_HOST_ALIAS           host alias reachable from Proton
                                        (default 127.0.0.1)
    """

    def __init__(self):
        self.external_mode = True

        catalog = os.environ.get(
            "ICEBERG_TEST_CATALOG_URL", "http://127.0.0.1:8181"
        )
        parsed_catalog = urllib.parse.urlparse(catalog)
        self.iceberg_rest_ip = parsed_catalog.hostname or "127.0.0.1"
        self.iceberg_rest_port = parsed_catalog.port or 8181

        minio_endpoint = os.environ.get(
            "ICEBERG_TEST_MINIO_ENDPOINT", "127.0.0.1:9001"
        )
        if "://" in minio_endpoint:
            parsed_minio = urllib.parse.urlparse(minio_endpoint)
            self.minio_ip = parsed_minio.hostname or "127.0.0.1"
            self.minio_port = parsed_minio.port or 9001
        else:
            host, _, port = minio_endpoint.partition(":")
            self.minio_ip = host or "127.0.0.1"
            self.minio_port = int(port or 9001)
        self.minio_bucket = MINIO_BUCKET

        self.minio_client = Minio(
            f"{self.minio_ip}:{self.minio_port}",
            access_key=minio_access_key,
            secret_key=minio_secret_key,
            secure=False,
        )

        proton_http_url = os.environ.get(
            "ICEBERG_TEST_PROTON_HTTP_URL", "http://127.0.0.1:3218"
        )
        self.instances = {
            "node1": ExternalProtonInstance(proton_http_url),
        }

    def wait_until_ready(self, timeout=120):
        deadline = time.time() + timeout
        last_error = None
        while time.time() < deadline:
            try:
                self.minio_client.list_buckets()
                if not self.minio_client.bucket_exists(self.minio_bucket):
                    self.minio_client.make_bucket(self.minio_bucket)
                break
            except Exception as exc:
                last_error = exc
                time.sleep(1)
        else:
            raise RuntimeError(
                f"MinIO at {self.minio_ip}:{self.minio_port} did not become "
                f"ready: {last_error}"
            )

        remaining = max(1.0, deadline - time.time())
        wait_for_http(f"{catalog_url(self)}/v1/config", timeout=remaining)

        remaining = max(1.0, deadline - time.time())
        self.instances["node1"].wait_until_ready(timeout=remaining)

    def shutdown(self, *args, **kwargs):
        pass