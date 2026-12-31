[◀ SQL Grammar Reference index](index.md) · [Functions overview](functions.md) · **Table functions**

> Complete source-accurate index of names, aliases, and kinds. Per-function **semantics**:
> <https://docs.timeplus.com>. `🟢` = Proton-specific. Generated from **v3.3.1-rc.16** by the
> `sql-grammar-doc` skill.

---

## Table functions

Table functions produce a table-like result that can appear in the `FROM` clause. They register in `src/TableFunctions/registerTableFunctions.cpp`. Proton adds a family of **streaming table functions** (tagged 🟢) that wrap a stream and reshape it into windows, changelogs, deduplicated rows, or a bounded historical scan. These are Proton's core differentiator and are documented inline below; the inherited ClickHouse table functions get a one-line entry.

> A key Proton concept (§3.5, "two modes"): a bare `SELECT ... FROM stream` runs **streaming** (unbounded, tails new events), while wrapping the stream in a table function such as `table(stream)`, `tumble(...)`, `hop(...)`, etc. changes the read semantics. Whether a streaming table function itself runs in streaming or historical mode is inherited from its source: if the source (a stream, subquery, or nested table function) is streaming, the window/changelog/dedup runs streaming; if the source is bounded, it runs historical. The exception is `table(...)`, which always forces historical.

### Proton streaming table functions (detailed)

#### `table(stream)` 🟢
`table(stream | subquery | view)`
- Forces a **bounded / historical** read of a stream: it turns off streaming (`streaming = false`) so the query scans only the data already stored, then completes. This is the counterpart to the default streaming `SELECT`. Registered under the name `table` (source class `TableFunctionHist`).
- Arguments:
  - `stream` (required) — exactly one argument: a stream name, a non-aggregating subquery, a view, or a materialized view. Aggregating subqueries/views are rejected.
- Notes: only 1 parameter allowed. Cannot be applied to storages that don't support streaming query. For a materialized view it reads the target table's metadata. Purely historical — no watermark/EMIT involvement.
*(src/TableFunctions/TableFunctionHist.cpp — registers name `table`)*

#### `tumble(...)` 🟢
`tumble(stream [, time_col], window_size [, timezone])`
- Assigns each event to a **fixed, non-overlapping** window of length `window_size`, adding `window_start` / `window_end` columns. Requires 2–4 parameters.
- Arguments:
  - `stream` (required) — the source stream / subquery / nested table function.
  - `time_col` (optional) — event-time column expression to window on; defaults to the stream's `_tp_time` when omitted.
  - `window_size` (required) — an `INTERVAL` literal (e.g. `INTERVAL 5 SECOND` / `5s`) giving the fixed window length.
  - `timezone` (optional) — timezone string literal for window-boundary alignment; pruned if not supplied.
- Accepted forms (from `checkAndExtractTumbleArguments`): `tumble(stream, win)`, `tumble(stream, win, tz)`, `tumble(stream, time_col, win)`, `tumble(stream, time_col, win, tz)`.
- Notes: streaming vs historical follows the source. In streaming mode windows close and EMIT on watermark advancement past `window_end`.
*(src/TableFunctions/TableFunctionTumble.cpp; arg parsing in src/Interpreters/Streaming/WindowCommon.cpp `checkAndExtractTumbleArguments`)*

#### `hop(...)` 🟢
`hop(stream [, time_col], hop_size, window_size [, timezone])`
- Assigns each event to **sliding / overlapping** windows: a new window starts every `hop_size` and each spans `window_size` (so an event can belong to multiple windows). Requires 3–5 parameters.
- Arguments:
  - `stream` (required) — source stream / subquery / nested table function.
  - `time_col` (optional) — event-time column expression; defaults to `_tp_time`.
  - `hop_size` (required) — `INTERVAL` literal for the slide/step between window starts.
  - `window_size` (required) — `INTERVAL` literal for each window's length.
  - `timezone` (optional) — timezone string literal; pruned if omitted.
- Accepted forms (from `checkAndExtractHopArguments`): `hop(stream, hop, win)`, `hop(stream, hop, win, tz)`, `hop(stream, time_col, hop, win)`, `hop(stream, time_col, hop, win, tz)`. `hop_size` and `window_size` are normalized to the same interval scale in `postArgs`.
- Notes: streaming vs historical follows the source; watermark advancement drives per-window EMIT.
*(src/TableFunctions/TableFunctionHop.cpp; arg parsing in src/Interpreters/Streaming/WindowCommon.cpp `checkAndExtractHopArguments`)*

#### `session(...)` 🟢
`session(stream [, time_col], timeout [, max_session_size] [, range_comparison | start_cond, end_cond])`
- Builds **session windows**: groups consecutive events per key, closing a window after a gap of `timeout` with no new event (or when `max_session_size` is exceeded, or when explicit start/end predicates fire). Adds `window_start`/`window_end` plus `session_start`/`session_end` columns. Requires 2–6 parameters.
- Arguments (from `checkAndExtractSessionArguments`):
  - `stream` (required) — source stream / subquery.
  - `time_col` (optional) — event-time column expression; defaults to `_tp_time`.
  - `timeout` (required) — `INTERVAL` literal; inactivity gap that closes a session.
  - `max_session_size` (optional) — `INTERVAL` literal capping a session's total span; **defaults to `timeout * SESSION_SIZE_MULTIPLIER`** when omitted (filled in `postArgs`).
  - Session boundary (optional), one of:
    - `range_comparison` — an `ASTSessionBoundary` (a comparison expression) yielding start and end conditions with inclusion flags; or
    - `start_cond, end_cond` — two predicate functions; **both must be supplied together** (start-only or end-only throws `MISSING_SESSION_KEY`). Inclusion flags default to `true`.
  - When no boundary is given, the internal start predicate defaults to `true` / end predicate to `false` (any event opens a session; only timeout / max size close it).
- Notes: streaming vs historical follows the source. `timeout` and `max_session_size` are normalized to the same interval scale.
*(src/TableFunctions/TableFunctionSession.cpp; arg parsing in src/Interpreters/Streaming/WindowCommon.cpp `checkAndExtractSessionArguments`)*

#### `dedup(...)` 🟢
`dedup(stream, column1 [, column2, ...] [, timeout] [, limit])`
- Emits only the **first row per distinct key** (the key being the listed columns), suppressing later duplicates. Requires at least 2 parameters (stream + ≥1 key column). Key columns must be non-constant (identifiers or expressions, not literals).
- Arguments:
  - `stream` (required) — source stream.
  - `column1 ...` (required, ≥1) — deduplication key columns/expressions.
  - `timeout` (optional) — a constant `INTERVAL` seconds literal (e.g. `1s`); how long a key is remembered. Recognized only when there are ≥3 args and the arg parses as `to_interval_second`.
  - `limit` (optional) — an integer literal capping the number of distinct keys tracked. Recognized only when there are ≥4 args and the last arg is an Int64/UInt64 literal.
- Notes: `timeout` / `limit` are "limit args" — pruned before building the streaming function description (they don't flow downstream). Example from source: `dedup(test, id, 1s, 1000)`.
*(src/TableFunctions/TableFunctionDedup.cpp)*

#### `changelog(...)` 🟢
`changelog(stream [, key_col1, [key_col2, ...], version_col] [, drop_late_rows])`
- Converts an append (or key-value) stream into a **changelog / retract stream** — emitting `+1` / `-1` delta rows (adds a reserved `_tp_delta` Int8 column) so downstream aggregations can retract superseded values. Requires at least 1 parameter.
- Arguments:
  - `stream` (required) — source stream / subquery.
  - `key_col1 ...` (optional) — primary-key column identifiers (must be identifiers, not expressions). The **last** of the key/version identifiers is treated as the version column.
  - `drop_late_rows` (optional) — trailing `Bool` literal (`true`/`false`); when `true`, keys/version are either implicitly deduced (for a versioned-kv stream) or must be explicitly specified.
- Constraints: streaming only — throws `UNSUPPORTED` on a historical source, and on an already-changelog-kv storage. For a plain kv / versioned-kv stream you may pass only the optional `drop_late_rows` (keys/version come from storage). For other streams with `drop_late_rows = true` you must supply at least one key column and a version column.
- Examples from source: `changelog(versioned_kv, true)` or `changelog(append, key_col1, key_col2, version_column, true)`.
*(src/TableFunctions/TableFunctionChangelog.cpp)*

#### `rowify(stream)` 🟢
`rowify(stream)`
- Splits **batch (block) input into per-row output** — i.e. forces one logical row per emitted row so that row-wise semantics (e.g. `EMIT ON UPDATE` on every input row) apply. Requires exactly 1 parameter.
- Arguments:
  - `stream` (required) — the source stream / table.
- Notes: streaming vs historical follows the source. Example from source: `SELECT sum(x) FROM rowify(stream) EMIT ON UPDATE;`.
*(src/TableFunctions/TableFunctionRowify.cpp)*

#### `call(...)` 🟢
`call(python_udf, args...)`
- Invokes a registered **Python UDF as a table function**, streaming the argument columns through the UDF. Registered name `call` (source `TableFunctionPythonCall`).
- Notes: Proton-specific; not read-only. Backed by a `PythonUDF` storage.
*(src/TableFunctions/TableFunctionPythonCall.cpp)*

#### `python(...)` 🟢
`python(...)` (alias `python_query`)
- Runs an inline **Python query** as a table function (source `TableFunctionPythonQuery`); read-only.
*(src/TableFunctions/TableFunctionPythonQuery.cpp)*

#### `python_table(...)` 🟢
`python_table(py_transform, source_stream, col1, col2, ...)` (alias `python_pipe`)
- Calls a **Python external stream** as a table function, piping input data (`source_stream` + its columns) through the Python transform. Supports subquery sources.
- Example from source: `SELECT * FROM python_table(py_transform, my_stream, col1, col2)`.
*(src/TableFunctions/TableFunctionPythonTable.cpp)*

### Inherited ClickHouse table functions

| Function | Purpose | Docs |
|----------|---------|------|
| `numbers(N)` / `numbers(start, N)` | generate a single `UInt64` column of `N` sequential integers | https://docs.timeplus.com |
| `numbers_mt(N)` | multithreaded variant of `numbers` | https://docs.timeplus.com |
| `zeros(N)` | generate `N` rows of a single zero-valued column | https://docs.timeplus.com |
| `zeros_mt(N)` | multithreaded variant of `zeros` | https://docs.timeplus.com |
| `values(...)` | build an in-line table from literal rows (case-insensitive) | https://docs.timeplus.com |
| `file(path, format, structure)` | read a local file as a table | https://docs.timeplus.com |
| `url(url, format, structure)` | read data from an HTTP(S)/URL source | https://docs.timeplus.com |
| `input(structure)` | placeholder table for `INSERT ... SELECT` data conversion | https://docs.timeplus.com |
| `null(structure)` | a table that discards all rows (schema-only) | https://docs.timeplus.com |
| `generate_random(structure [, seed, ...])` | generate random rows matching a structure | https://docs.timeplus.com |
| `remote(addr, db, table, ...)` | query a table on a remote Proton/ClickHouse server | https://docs.timeplus.com |
| `remote_secure(addr, db, table, ...)` | `remote` over a TLS/secure connection | https://docs.timeplus.com |
| `view(subquery)` | wrap a `SELECT` as a table function | https://docs.timeplus.com |
| `dictionary(dict_name)` | expose a dictionary as a table | https://docs.timeplus.com |
| `viewExplain(...)` | expose an `EXPLAIN` result as a table (backs `viewExplain`/EXPLAIN-as-subquery) | https://docs.timeplus.com |
| `executable(script, format, structure, input)` | stream rows through an external executable/script | https://docs.timeplus.com |

**Registered-but-disabled in Proton (no-op stubs, superseded by external streams):** `s3`, `s3Cluster`, `cosn`/`cos`, `gcs`, `oss`, and `iceberg` have their `registerTableFunction*` functions present but the actual `factory.registerFunction` call is commented out (see `TableFunctionS3.cpp`, `TableFunctionS3Cluster.cpp`, `TableFunctionIceberg.cpp`). `hudi` and `deltaLake` registrations are commented out entirely in `registerTableFunctions.cpp`. Use S3/Iceberg **external streams** instead.
