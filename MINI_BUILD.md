# Mini Build

This is the canonical map of every cmake gate the mini build profile touches.
The mini profile produces a smaller `proton` binary and docker image by
disabling embedded runtimes, opt-out function families, columnar file I/O,
external-system tables, cloud blob storage, and gRPC.

Every option here can be flipped via `-D<NAME>=ON|OFF` at configure time, via
`build.sh`'s env vars, or via `docker/packager/packager --mini-build`
(which presets the mini values). Typically paired with `--build-type
minsizerel` for `-Os`.

The default column shows the value in a normal `build.sh Debug` build.
The "mini" column shows the value the `--mini-build` profile sets.

## Build profile flag

| Option | Default | Mini | Drops |
|---|---|---|---|
| `MINI_BUILD` | OFF | ON | Umbrella switch for the size-optimized profile. When ON, `CMakeLists.txt` adds `-Wl,--no-export-dynamic` instead of `-rdynamic`, saving ~86 MiB of `.dynsym`/`.dynstr` at the cost of self-symbolicating backtraces from V8's `base::debug::StackTrace`, glibc `backtrace_symbols`, and `dladdr` consumers (profilers, jemalloc heap-profile labeling). Proton's `<Fatal> BaseDaemon` traces still resolve via `.symtab` when the binary keeps it. Set automatically by `--mini-build`; pass `-DMINI_BUILD=ON` directly for non-packager builds. |

## Runtimes

| Option | Default | Mini | Drops |
|---|---|---|---|
| `ENABLE_V8` | ON | OFF | V8 JavaScript engine + JS UDF runtime |
| `ENABLE_PYTHON_UDF` | ON | OFF | Python UDF runtime support |
| `ENABLE_PROTON_PYTHON` | ON | OFF | Embedded CPython bundle (~80 MiB) |
| `ENABLE_EMBEDDED_COMPILER` | ON | OFF | LLVM JIT for query compilation |

## Function families

| Option | Default | Mini | Drops |
|---|---|---|---|
| `ENABLE_AGGREGATES_EXTENDED` | ON | OFF | `xirr`, `delta_sum_timestamp`, `spark_bar`, `simple_linear_regression`, `covar_*`, `corr`, `group_array_moving*` (`avg_weighted` and `sum_map*` stay registered: `avg_weighted` is the lowering target of the `_time_weighted` combinator, and `sum_map_with_overflow` backs `SummingMergeTree` map merges) |
| `ENABLE_GEO_FUNCS` | ON | OFF | `point_in_polygon`, `great_circle_distance`, `geohash_*`, `wkt`/`svg`, polygon ops |
| `ENABLE_VECTOR_DISTANCE_FUNCS` | ON | OFF | `cosine_distance`, `l1_distance`/`l2_distance`/`linf_distance`/`lp_distance`, `*_norm`, `*_normalize` (tuple+array variants); `dot_product` stays registered to preserve `(tuple) * (tuple)` arithmetic |

> Note: these gates work by filtering source files out of the cmake build, so
> the dropped functions are never registered in the factory. Calling them in a
> mini build raises `UNKNOWN_FUNCTION` (not `SUPPORT_IS_DISABLED`), and
> `system.functions` has no row for them. That is intentional — the
> mini-image smoke harness asserts those families are absent from
> `system.functions`, so introducing stub resolvers would invert the contract.
> If you need a softer "compiled out of this build" signal, gate at the
> caller, not by re-registering a stub.

## Columnar file I/O

| Option | Default | Mini | Drops |
|---|---|---|---|
| `ENABLE_PARQUET` | ON | OFF | Parquet, Arrow, **and ORC** formats (ORC has no separate gate — it is built inside arrow-cmake) |
| `ENABLE_THRIFT` | ON | OFF | Thrift contrib (consumed by Parquet) |

> Note: `ENABLE_PARQUET=OFF` also drops the Iceberg external-stream backend
> because its `#if` guard requires `USE_PARQUET`. The Iceberg REST catalog
> and Apache Iceberg database engine are additionally guarded on `USE_AWS_S3`.

## External-system tables

| Option | Default | Mini | Drops |
|---|---|---|---|
| `ENABLE_LIBPQXX` | ON | OFF | PostgreSQL external table + table function |
| `USE_MONGODB` | ON | OFF | MongoDB external table (uses `mongoc` + `mongocxx`) |
| `ENABLE_MYSQL` | ON | OFF | MySQL/MariaDB external table |
| `ENABLE_PULSAR` | ON | OFF | Apache Pulsar external stream |
| `ENABLE_NATS` | ON (forced by `docker/packager/packager`'s non-mini path; `build.sh` leaves it OFF via `ENABLE_LIBRARIES=OFF`) | OFF | NATS JetStream external stream + `nats-io` contrib |

## Cloud blob storage

| Option | Default | Mini | Drops |
|---|---|---|---|
| `ENABLE_AWS_S3` | ON (Linux/Darwin) | OFF | S3 storage, S3 table function, S3-backed disk, Iceberg catalogs that need SigV4 |
| `ENABLE_AWS_MSK_IAM` | ON (Linux/Darwin) | OFF | MSK IAM auth path for Kafka |
| `ENABLE_AZURE_BLOB_STORAGE` | ON (upstream); OFF (`build.sh`) | OFF | Azure blob storage backend + backups |

> Note: the repo's `build.sh` already sets `-DENABLE_AZURE_BLOB_STORAGE=OFF`.
> The mini profile mirrors that explicitly so the lean artifact is consistent
> with local default-Debug builds.

## Network / RPC

| Option | Default | Mini | Drops |
|---|---|---|---|
| `ENABLE_GRPC` | ON | OFF | gRPC server endpoint (`GRPCServer`, `OpenTelemetryGRPCServer`, `ProtocolServerAdapter`, `DatadogAgentCollectorHandler`) |
| `ENABLE_PROTOBUF` | ON | **ON** | Protobuf row format, schema registry, CPython binding (cannot be disabled without major source changes — see "Out of scope" below) |

## Auth

| Option | Default | Mini | Drops |
|---|---|---|---|
| `ENABLE_KRB5` | ON (forced by `build.sh`) | OFF | `krb5` contrib (Kerberos protocol). |
| `ENABLE_CYRUS_SASL` | ON (forced by `build.sh`) | OFF | `cyrus-sasl` SASL plugin. **Must turn off in lockstep with `ENABLE_KRB5`** — `cyrus-sasl-cmake/CMakeLists.txt:79` unconditionally links `ch_contrib::krb5`, so leaving SASL on with KRB5 off fails configure. **Wider impact than just GSSAPI**: librdkafka gates SASL/SCRAM and SASL/OAUTHBEARER on `WITH_SASL_CYRUS` (`contrib/librdkafka-cmake/CMakeLists.txt:126`), so disabling cyrus-sasl drops Kafka SCRAM and OAUTHBEARER too. Only **SASL/PLAIN** survives. If you need SCRAM/OAUTHBEARER, set `ENABLE_CYRUS_SASL=ON` (which re-requires `ENABLE_KRB5=ON`). |

## Misc

| Option | Default | Mini | Drops |
|---|---|---|---|
| `ENABLE_PROTON_LOCAL` | ON | OFF | `proton-local` standalone binary mode |
| `ENABLE_TESTS` | ON | OFF | Unit test target (`unit_tests_dbms`) |

## Out of scope (not yet gated)

These were considered for the lean build but excluded — listed here so the
matrix stays complete and follow-up work has a clear starting point.

| Area | Why not gated yet |
|---|---|
| Heavy streaming aggregates (`arg_max`, `arg_min`, `top_k`, quantile variants, `largest_triangle_three_buckets`) | Audit pending — see PR #11954 comment 4285518563. Likely a new `ENABLE_AGGREGATES_HEAVY` flag or extension of `ENABLE_AGGREGATES_EXTENDED`. |
| `ENABLE_PROTOBUF` | 20+ direct use sites in `src/Formats/Protobuf*`, `src/Processors/Formats/Impl/Protobuf*`, format-schema metadata (`src/Interpreters/Apply/MetadataUpdater_FormatSchema.cpp`), and the CPython binding (`src/CPython/PythonPackage.cpp`). Disabling requires per-site `#if USE_PROTOBUF` work. |
| `ENABLE_AVRO` | Not yet evaluated. Several `src/Storages/Iceberg/*` TUs depend on Avro for manifest parsing, and the Iceberg backends already cross-gate `USE_AVRO && USE_AWS_S3`. Disabling Avro independently would need additional guard work. |
| `curl-cmake` | Currently added unconditionally in `contrib/CMakeLists.txt` (commented `# pulsar requires curl`), so it stays compiled even when `ENABLE_PULSAR=OFF`. Small follow-up: gate behind `ENABLE_PULSAR` plus any other consumers. |

## Debug symbols

Linux mini release artifacts ship a stripped binary plus a companion
`proton-mini-<tag>-Linux-<arch>-debug-symbols.tar.gz` archive. The stripped
binary keeps `.note.gnu.build-id` and `.gnu_debuglink`; the CI strip-contract
check verifies both sections, verifies that `.symtab` / `.debug_*` sections are
absent from the stripped binary, and verifies the BuildID matches the `.debug`
file before publishing.

To symbolicate Linux mini addresses, unpack the debug archive next to the
binary and run:

```bash
llvm-symbolizer --obj=./proton-mini-<tag>-Linux-<arch> <addr>
```

macOS mini release artifacts ship a stripped binary plus a companion
`proton-mini-<tag>-Darwin-<arch>.dSYM.tar.gz` archive. The release workflow
extracts the dSYM before stripping, verifies that the binary and dSYM
`LC_UUID` values match with `llvm-dwarfdump --uuid`, and verifies the dSYM has
real compile units with `llvm-dwarfdump --debug-info`.

To symbolicate macOS mini addresses, unpack the dSYM archive and run one of:

```bash
atos -arch <x86_64|arm64> \
  -o ./proton-mini-<tag>-Darwin-<arch>.dSYM/Contents/Resources/DWARF/proton-mini-<tag>-Darwin-<arch> \
  -l <load_addr> <addr>...

llvm-symbolizer \
  --obj=./proton-mini-<tag>-Darwin-<arch>.dSYM/Contents/Resources/DWARF/proton-mini-<tag>-Darwin-<arch> \
  <addr>
```

The regular non-mini macOS release jobs do not currently publish dSYM bundles.
Extending dSYM coverage to those artifacts is a separate follow-up.

## Drift watch

The mini profile is defined in exactly one place for OSS: the
`docker/packager/packager` `--mini-build` block. The OSS release workflows do
not yet ship a native mini job, so this document is the reference matrix.

Long-term, move the shared profile into CMake so packager and any future
native workflow path consume one source of truth.

## Reproducing the size numbers

Local mini build (no Docker, approximates `--mini-build` — see `build.sh`'s
header comment for known divergences):

```bash
./build.sh build_mini
ls -lh build_mini/programs/stripped/bin/proton
```

Override individual gates via env (e.g. keep Parquet support):

```bash
ENABLE_PARQUET=ON ENABLE_THRIFT=ON ./build.sh build_mini_with_parquet
```

Docker / CI artifact (matches the `Build_Linux_X86_64_Mini` job):

```bash
./docker/packager/packager --package-type binary --docker-image-version clang-21 \
    --build-type minsizerel --proton-build --mini-build \
    --output-dir output
```
