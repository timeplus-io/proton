[◀ SQL Grammar Reference index](index.md) · **Storage engines**

> Companion to [ddl.md](ddl.md) §6.1.1 (the `ENGINE` / `<storage>` grammar). `🟢` = Proton-specific.
> Settings are harvested from `src/Storages/`; per-connection semantics: <https://docs.timeplus.com>.
> Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## Storage engines

Every stream and table in Timeplus is backed by an **engine**, declared with the `ENGINE = <Name>` clause of the `CREATE` statement (grammar in `ddl.md` §6.1.1). When no engine is given, `CREATE STREAM` defaults to `Stream` (an append stream). The engine name is resolved by `StorageFactory` (registration in `src/Storages/registerStorages.cpp`); external-stream and external-table sub-types are resolved by their own factories (`src/Storages/ExternalStream/StorageExternalStream.cpp`, `src/Storages/ExternalTable/ExternalTableFactory.cpp`).

> 🟢 marks Proton-specific engines / types (not present in upstream ClickHouse). Behavior that is not derivable from source is linked to <https://docs.timeplus.com>.

---

### Proton engines 🟢

Registered in `src/Storages/registerStorages.cpp` between the `/// proton: starts.` / `/// proton: ends.` fences (lines 64–71).

#### `Stream` — append / changelog / kv stream (default) 🟢

```sql
CREATE STREAM s (...) [ENGINE = Stream(shards, sharding_expr)] [SETTINGS ...]
```

Source: `src/Storages/Stream/registerStorageStream.cpp` (`registerStorageStream`), `src/Storages/Stream/StorageStream.*`. Settings macro: `STREAM_SETTINGS` / `CONFIGURABLE_STREAM_SETTINGS` in `src/Storages/MergeTree/MergeTreeSettings.h` (lines 192–241).

The default engine for `CREATE STREAM`. Combines a streaming write-ahead log (**NativeLog**, or an external logstore) with a MergeTree-based **historical store** (`table(stream)` reads). All streams auto-add `_tp_time datetime64(3,'UTC')`.

Positional engine args (all mandatory when written explicitly, else defaulted): `shards`, `sharding_expr` (`registerStorageStream.cpp` lines 90–92).

Four operating **modes** (`mode` setting; see the header comment in `registerStorageStream.cpp` lines 16–40):

| `mode` | Purpose |
|--------|---------|
| `append` (default) | Append-only stream. |
| `changelog` | Append with update/delete (retraction) semantics; adds `_tp_delta`. No compaction (no primary key). |
| `changelog_kv` (alias `versioned_collapsing`) | Changelog + `PRIMARY KEY`; historical store compacts to latest snapshot per key via `_tp_delta`. Models CDC. |
| `versioned_kv` (alias `replacing`) | `PRIMARY KEY` + `version` column; keeps `keep_versions` versions per key. |

Key settings (from `STREAM_SETTINGS` / `CONFIGURABLE_STREAM_SETTINGS`):

- **Sharding:** `shards`, `sharding_expr`, `default_shards`, `default_sharding_expr`, `local`.
- **Mode / versioning:** `mode`, `version_column` (default `_tp_time`), `keep_versions`, `event_time_column` (default `now64(3,'UTC')`), `subtype`.
- **Storage tiers:** `storage_type` (`hybrid` | `streaming` | `memory`), `storage_policy` (tiered storage; also global `default_tier_storage_policy_historical`).
- **Logstore (WAL):** `logstore`, `logstore_cluster_id`, `logstore_codec`, `logstore_auto_offset_reset` (default `earliest`), `logstore_subscription_mode` (`dedicated` | `shared`), `logstore_request_required_acks`, `logstore_request_timeout_ms`, `logstore_flush_messages`, `logstore_flush_ms`, `logstore_retention_bytes`, `logstore_retention_ms`.
- **Flush / ingest:** `flush_threshold_ms`, `flush_threshold_count`, `flush_threshold_bytes`, `ingest_mode`, `inline_historical_commit`.

Supports skipping indices, projections, sort order, TTL, replication, deduplication, parallel insert, schema inference (`StorageFeatures`, `registerStorageStream.cpp` lines 44–53).

#### `Random` — random data generator 🟢

```sql
CREATE RANDOM STREAM r (...) [ENGINE = Random(random_seed[, max_string_length[, max_array_length]])]
                            SETTINGS eps=..., interval_time=..., shards=...
```

Source: `src/Storages/Random/StorageRandom.cpp` (`registerStorageRandom`), settings macro `RANDOM_STREAM_SETTINGS` in `src/Storages/Random/StorageRandom.h` (lines 16–18).

Generates synthetic rows on the fly for testing/simulation. Positional args (≤3): `random_seed`, `max_string_length`, `max_array_length` (lines 800–802). Settings:

- `eps` (Float, default `1000.`) — events per second per thread; `0` = no limit.
- `interval_time` (default `5` ms) — data-generation interval (must be `>0` and `≤1000`).
- `shards` (default `1`).

#### `MaterializedView` 🟢

```sql
CREATE MATERIALIZED VIEW mv [INTO target_stream] AS SELECT ...
```

Source: `src/Storages/MatView/StorageMaterializedView.cpp` (`registerStorageMaterializedView`, line 868). A continuously-running background query. With `INTO target_stream` it writes results to an existing (possibly external) stream; without a target it creates an inner stream (default order-by `to_start_of_hour(_tp_time)`, partition `to_YYYYMM(_tp_time)`). Requires a `SELECT`. Semantics: <https://docs.timeplus.com>.

#### `ExternalTable` — remote OLTP/OLAP/object-store tables 🟢

```sql
CREATE EXTERNAL TABLE t [(columns)] SETTINGS type='<type>', ...
```

Source: `src/Storages/ExternalTable/ExternalTableFactory.cpp` (types registered in the constructor, lines 101–108). Settings: `src/Storages/ExternalTable/ExternalTableSettings.h`. `SETTINGS` is mandatory; the `type` value selects the backend.

**Types** (registered strings): `clickhouse`, `mysql`, `postgresql`, `mongodb`, `s3` (S3 gated on `USE_AWS_S3`).

Common settings: `type`, `data_format` (not honored by all types), `config_file`, `named_collection` (requires the `NAMED_COLLECTION` grant), plus any `FORMAT_FACTORY_SETTINGS` and `s3_*` context settings.

RDBMS-family settings (`DBMS_EXTERNAL_TABLE_SETTINGS`, used by clickhouse/mysql/postgresql/mongodb): `address`, `user` (default `default`), `password`, `secure`, `compression`, `database` (default `default`), `table`, `pooled_connections`, `ssl_verify_mode`, `ssl_ca_cert_file`, `ssl_cert_file`, `ssl_key_file`.
- **PostgreSQL** also: `schema`, `on_conflict`.
- **MongoDB** also: `uri`, `collection`, `connection_options`, `oid_columns` (default `_id`).
- **MySQL** also: `replace_query`, `on_duplicate_clause`.

**S3** settings (`S3_EXTERNAL_TABLE_SETTINGS`): `endpoint`, `region`, `bucket`, `read_from` (object key / wildcard for SELECT), `write_to` (object key for INSERT), `access_key_id`, `secret_access_key`, `use_environment_credentials`, `compression_method` (default `auto`), and GCP-style auth (`http_client`, `service_account`, `metadata_service`, `request_token_path`).

---

### External Stream 🟢 (in depth)

```sql
CREATE EXTERNAL STREAM name [(columns)] SETTINGS type='<type>' [, ...]
-- for Python:
CREATE EXTERNAL STREAM name (...) AS $$ ...python... $$ SETTINGS type='python' [, ...]
```

`ENGINE` is forced to `ExternalStream`; the **`SETTINGS` clause is mandatory** and must include `type`. Dispatch happens in `createExternalStream` (`src/Storages/ExternalStream/StorageExternalStream.cpp` lines 107–298). Types enum: `src/Storages/ExternalStream/ExternalStreamTypes.h`. Settings: `src/Storages/ExternalStream/ExternalStreamSettings.h` (`ALL_EXTERNAL_STREAM_SETTINGS`, which unions all per-type macros + `FORMAT_FACTORY_SETTINGS`).
For the Python inline script form, `AS <string-literal>` is parsed immediately after the column
list and before the mandatory `SETTINGS` storage clause.

For some server/ingestion types the column list may be omitted and is inferred (Timeplus, splunk-hec, splunk-s2s, syslog, netflow, otel, elastic, datadog return empty columns; kafka/redpanda/pulsar/nats infer from the format's external schema — `initColumnsDescription`, lines 369–403).

#### All 18 `type` values

| `type` | Purpose | Direction | Build gate |
|--------|---------|-----------|-----------|
| `kafka` 🟢 | Apache Kafka topic. | both | — |
| `redpanda` 🟢 | Redpanda (Kafka-protocol) topic; same impl as Kafka. | both | — |
| `pulsar` 🟢 | Apache Pulsar topic. | both | `USE_PULSAR` |
| `timeplus` 🟢 | Remote Timeplus/Proton stream (native protocol). | both | — |
| `log` 🟢 | Tail local log files as a stream (`FileLog`). | source | requires `_tp_enable_log_stream_expr` |
| `iceberg` 🟢 | Apache Iceberg table (S3-backed). | both | `USE_AWS_S3 && USE_AVRO && USE_PARQUET` |
| `http` 🟢 | Generic HTTP endpoint (read and/or write URL). | both | — |
| `splunk-s2s` 🟢 | Splunk-to-Splunk (S2S) TCP receiver from forwarders. | source | — |
| `splunk-hec` 🟢 | Splunk HTTP Event Collector receiver. | source | — |
| `splunk-hec-output` 🟢 | Send events to a Splunk HEC endpoint. | sink | — |
| `syslog` 🟢 | Syslog receiver (RFC 3164 / 5424) over UDP/TCP. | source | — |
| `netflow` 🟢 | NetFlow v5 / v9 / IPFIX receiver. | source | — |
| `otel` 🟢 | OpenTelemetry (logs/metrics/traces) receiver. | source | `USE_GRPC` |
| `microsoft-sentinel` 🟢 | Send events to Microsoft Sentinel (Azure DCE/DCR). | sink | — |
| `elastic` 🟢 | Elasticsearch Bulk-API HTTP receiver. | source | — |
| `datadog` 🟢 | Datadog agent metrics/process receiver. | source | — |
| `python` 🟢 | User Python source/sink functions (embedded `$$...$$`). | both | `USE_PYTHON_UDF` |
| `nats_jetstream` 🟢 | NATS JetStream subject. | both | `USE_NATSIO` |

Direction derived from the implementation classes (e.g. server/`IServer`-based types are sources; `SplunkHECOutput`/`MicrosoftSentinel` are sinks; Kafka/Pulsar/Timeplus/NATS/Iceberg/HTTP expose both `read` and `write`).

#### Common settings (`ALL_EXTERNAL_STREAM_SETTINGS`, apply across types)

- `type` (required), `config_file`, `named_collection`, `local` (node-local, not cluster-visible).
- **Format:** `data_format` (any FormatFactory format; e.g. `JSONEachRow`), `one_message_per_row`, plus the whole `FORMAT_FACTORY_SETTINGS` set (row/field delimiters, JSON/CSV/Avro/Protobuf options, etc.).
- **Schema registry (Avro/Protobuf via Kafka):** `schema_subject_name`, `subject_name_strategy` (`TopicNameStrategy` default | `RecordNameStrategy` | `TopicRecordNameStrategy` | custom — see `getFormatSettings`, lines 308–332), and the `kafka_schema_registry_*` format settings (below).
- **Batch output** (types that batch, from `Core/Settings.h`): `output_batch_max_messages`, `output_batch_max_size_bytes`, `output_batch_max_delay_ms`.
- **Shared TLS server settings** (`SHARED_SSL_SERVER_SETTINGS`, used by syslog / splunk-hec / otel / elastic / datadog server types): `ssl_cert_file`, `ssl_key_file`, `ssl_key_passphrase`, `ssl_use_system_ca`, `ssl_require_client_auth`, `ssl_validate_client_cert`, `ssl_client_common_name_regex`, `ssl_handshake_timeout_ms`, `ssl_min_tls_version`, `ssl_max_tls_version`.

#### Per-type settings

**Kafka / Redpanda** (`KAFKA_EXTERNAL_STREAM_SETTINGS`, lines 16–40)
`brokers`, `topic`, `security_protocol` (default `plaintext`; `SASL_*`/`*SSL` toggle SASL/TLS), `username`, `password`, `sasl_mechanism` (`PLAIN`|`SCRAM-SHA-256`|`SCRAM-SHA-512`), `ssl_ca_cert_file`, `ssl_ca_pem`, `skip_ssl_cert_check`, `schema_subject_name`, `subject_name_strategy`, `properties` (semicolon-separated librdkafka `key=value` pairs, e.g. `group.id`, `client.id`), `poll_waittime_ms`, `sharding_expr`, `message_key` (deprecated — use a `_tp_message_key` column), `one_message_per_row`, `log_stats`, `consumer_stall_timeout_ms`, `connection_timeout_ms`, and AWS-MSK IAM auth (`region`, `access_key_id`, `secret_access_key`, `session_token`, `use_environment_credentials`).

**Pulsar** (`PULSAR_EXTERNAL_STREAM_SETTINGS`, lines 59–71)
`service_url`, `topic`, `jwt` (JWT auth), `ca_cert`, `client_cert`, `client_key` (mTLS), `skip_server_cert_check`, `validate_hostname`, `connections_per_broker`, `memory_limit`, `io_threads`, `client_operation_timeout_sec`, `send_timeout_sec`. Also `pulsar_max_pending_messages` (from `Core/Settings.h`).

**Timeplus** (`TIMEPLUS_EXTERNAL_STREAM_SETTINGS`, lines 52–57)
`hosts` (`host` or `host:port`), `db` (default `default`), `stream`, `user`, `secure`. (Password is supplied via credentials/named collection.)

**Log / FileLog** (`LOG_FILE_EXTERNAL_STREAM_SETTINGS`, lines 42–50)
`log_files` (comma-separated), `log_dir`, `timestamp_regex`, `hash_bytes` (dedupe same-file detection), `data_format`, `row_delimiter` (default `\n`), `max_row_length` (default 4096).

**HTTP** (`HTTP_EXTERNAL_STREAM_SETTINGS`, lines 89–96)
`url`, `read_url`, `write_url`, `read_method` (default `GET`), `write_method` (default `POST`), `compression_method` (default `none`), `use_chunked_encoding`. Also reuses `ssl_ca_cert_file`, `ssl_ca_pem`, `skip_ssl_cert_check`, `client_key` (noted lines 84–88).

**NATS JetStream** (`NATS_JETSTREAM_EXTERNAL_STREAM_SETTINGS`, lines 207–213)
`subject` (supports wildcards `orders.>`, `orders.*`), and auth: `nats_nkey`, `nats_nkey_seed`, `nats_nkey_seed_file`, `nats_jwt`, `nats_creds_file`. Also reuses `stream_name`, `consumer_stall_timeout_ms`, `username`, `password`, `token`, `ssl_ca_cert_file`, `secure`, `ssl_cert_file`, `ssl_key_file` (noted lines 197–206).

**Splunk S2S** (`SPLUNK_S2S_EXTERNAL_STREAM_SETTINGS`, lines 98–118)
`tcp_port` (default 9997), `listen_host` (default `0.0.0.0`), `version` (S2S, default `v4`), `target_stream`, `tokens` (`;`-separated), `event_breaker`, `event_breaker_buffer_timeout_ms`, `force_break_event_size`, `batch_size`, `batch_timeout_ms`, `drop_control_fields`, `extract_metrics`, `use_forwarder_timezone`, `max_channels`, `channel_idle_timeout_ms`, `max_tcp_connections`, `send_timeout`, `receive_timeout`, `idle_connection_timeout`, `receive_buffer_size`.

**Splunk HEC** (`SPLUNK_HEC_EXTERNAL_STREAM_SETTINGS`, lines 134–136)
`token_type` (`Splunk` | `Bearer`), `token` (input: defaults to the external-stream UUID). `splunk-hec-output` writes back to Splunk HEC (default output columns `event`, `time`, `host`, `source`, `sourcetype`, `index`, `fields` — lines 405–417). Plus shared TLS server settings.

**Syslog** (`SYSLOG_EXTERNAL_STREAM_SETTINGS`, lines 140–158)
`udp_port` (0 = disabled), `default_timezone` (default `Local`), `single_msg_per_udp`, `allow_nonstandard_appname`, `fields_to_keep`, `fields_to_drop`, `stats_interval_ms`, `max_connections_per_ip`, `tcp_max_lifespan`, `udp_buffer_size`, `buffer_size_limit`, `max_buffer_retries`, `buffer_backoff_ms`, `buffer_backoff_max_ms`, `max_message_size`, `max_batch_pending`, `ip_allowlist_regex`, `ip_denylist_regex`. Plus shared TLS server settings.

**Netflow** (`NETFLOW_EXTERNAL_STREAM_SETTINGS`, lines 186–191)
`enable_v5`, `enable_v9`, `enable_ipfix`, `template_cache_minutes` (v9/IPFIX), `template_cache_max_entries` (total cap, evicts least recently refreshed), `template_cache_max_entries_per_exporter` (per source IP cap), `emit_raw` (`__netflowRaw` passthrough).

**OpenTelemetry** (`OPEN_TELEMETRY_INPUT_EXTERNAL_STREAM_SETTINGS`, lines 167–175)
`protocol` (`grpc` default | `http`), and per-signal target streams: `logs_target_stream`, `metrics_gauge_target_stream`, `metrics_sum_target_stream`, `metrics_histogram_target_stream`, `metrics_exponential_histogram_target_stream`, `metrics_summary_target_stream`, `traces_target_stream`. Also reuses `tcp_port`, `listen_host`, `ssl_cert_file`, `ssl_key_file`, `ssl_require_client_auth`, `ssl_ca_cert_file` (noted lines 160–166).

**Datadog** (`DATADOG_AGENT_EXTERNAL_STREAM_SETTINGS`, lines 193–195)
`metrics_target_stream`, `processes_target_stream`. Plus shared TLS server settings.

**Elastic** — Elasticsearch Bulk-API HTTP server (`ElasticHTTP`). Uses the shared TLS server settings; column list optional (inferred).

**Microsoft Sentinel** (`MICROSOFT_SENTINEL_EXTERNAL_STREAM_SETTINGS`, lines 177–184)
`data_collection_endpoint`, `data_collection_rule_id`, `stream_name` (Sentinel table), and OAuth: `login_url`, `oauth_secret`, `client_id`, `scope` (default `https://monitor.azure.com/.default`). Impl in `Azure/Sentinel.*`.

**Iceberg** (`ICEBERG_EXTERNAL_STREAM_SETTINGS`, lines 73–82)
`iceberg_storage_endpoint`, and GCP auth: `http_client` (`gcp_oauth`), `service_account`, `metadata_service`, `request_token_path`. Read via `IcebergSource`, write via `IcebergSink`.

**Python** (from `ALL_EXTERNAL_STREAM_SETTINGS`, lines 220–226; dispatch lines 235–291)
The Python body is provided as `AS $$...$$`. Settings: `read_function_name` (entrypoint; defaults to stream name), `write_function_name` (sink; defaults to read fn), `init_function_name`, `init_function_parameters`, `deinit_function_name`, `flush_function_name` (sink flush on checkpoint), `mode` (`auto` | `streaming` | `batch`).

---

### Data format & schema

The `data_format` setting accepts any format registered in `FormatFactory` (`src/Formats/FormatFactory.cpp`; input/output registrations under `src/Processors/Formats/`). Commonly used values:

`JSONEachRow`, `JSONColumns`, `JSONCompactEachRow`, `CSV`, `CSVWithNames`, `TSV`/`TabSeparated`, `Avro`, `AvroConfluent`, `Protobuf`, `ProtobufSingle`, `RawBLOB`, `LineAsString`, `Native`, `Parquet`, `ORC`, `Arrow`, `MsgPack`, `Regexp`. (This is a subset — any of the 70+ FormatFactory formats is accepted.)

**Schema for Avro / Protobuf.** Two ways to supply the schema:

1. **`CREATE FORMAT SCHEMA`** — register a named schema object (grammar in [admin-objects.md](admin-objects.md) §7.8.5), then reference it via the format-schema format settings.
2. **Kafka Schema Registry** — for Confluent-style Avro/Protobuf, the schema is fetched from a registry. Format settings (in `Core/Settings.h` lines 1130–1136, wired in `FormatFactory.cpp` lines 171–177): `kafka_schema_registry_url`, `kafka_schema_registry_credentials` (`user:password`), `kafka_schema_registry_private_key_file`, `kafka_schema_registry_cert_file`, `kafka_schema_registry_ca_location`, `kafka_schema_registry_skip_cert_check`, `force_refresh_schema`. On a Kafka external stream, the **subject name** is derived from `schema_subject_name` + `subject_name_strategy` (default `<topic>-value` under `TopicNameStrategy`; see `ExternalStreamSettings::getFormatSettings`, lines 308–332).

---

### Inherited ClickHouse engines

Registered unconditionally in `registerStorages.cpp` (lines 53–73) unless noted. Semantics per ClickHouse docs (<https://clickhouse.com/docs/en/engines/table-engines>).

| Engine | Purpose |
|--------|---------|
| `MergeTree` | Primary on-disk columnar engine (family: `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`, `CollapsingMergeTree`, `VersionedCollapsingMergeTree`, `Replicated*`, etc.). |
| `Memory` | In-RAM table; not persisted. |
| `Null` | Discards all writes; reads return empty. |
| `Buffer` | RAM buffer that periodically flushes to a target table. |
| `Distributed` | Query fan-out across a cluster; no local data. |
| `File` | Table backed by a file on disk in a given format. |
| `URL` | Table backed by a remote HTTP(S) URL. |
| `Dictionary` | Exposes a configured dictionary as a table. |
| `Set` | In-memory set for the right side of `IN`. |
| `Join` | Prepared join data structure. |
| `View` | Non-materialized (logical) view. |
| `Executable` | Rows produced by an external script/program. |
| `GenerateRandom` | ClickHouse random-data generator (distinct from Proton `Random`). |
| `MongoDB` | Remote MongoDB collection (gated on `USE_MONGODB`). |
| `S3` | Amazon S3 object storage (gated on `USE_AWS_S3`). |

**Disabled / compiled-out** engines (commented out in `registerStorages.cpp`): `COS` (Tencent COS, line 77), `Hudi` (line 78), `DeltaLake` (line 79), `Iceberg` **storage** engine (line 80 — distinct from the Iceberg *external stream* above), and `FileLog` (lines 87–91, wrapped in disabled `USE_FILELOG` guard). S3 and MongoDB are **enabled** when their `USE_*` build flags are set.
