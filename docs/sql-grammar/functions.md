[◀ SQL Grammar Reference index](index.md) · **Functions**

> Notation & conventions: [index.md](index.md). Generated from **v3.3.1-rc.16** by the
> `sql-grammar-doc` skill. `🟢` marks Proton-specific (non-ClickHouse) functions.

---

## Functions

Proton exposes three kinds of callable, each from its own registry. This page is the overview
and the entry point; the exhaustive catalogs are in the linked part files. Because there are
well over a thousand functions, per-function **semantics live in the official docs**
(<https://docs.timeplus.com>) — these pages are a complete, source-accurate **index** of names,
aliases, and kinds so you can see *what exists* and how it is spelled.

| Kind | Registry | Count | Catalog |
|------|----------|------:|---------|
| **Scalar (regular)** functions | `FunctionFactory` (`src/Functions/`) | 1062 names | [functions-scalar.md](functions-scalar.md) |
| **Aggregate** functions | `AggregateFunctionFactory` (`src/AggregateFunctions/`) | 156 names + 16 combinators | [functions-aggregate.md](functions-aggregate.md) |
| **Table** functions | `TableFunctionFactory` (`src/TableFunctions/`) | ~26 active | [functions-table.md](functions-table.md) |

### Naming & aliases

- Proton's **canonical** function names are lowercase `snake_case` (`array_join`, `to_int32`,
  `json_extract`). Many ClickHouse `camelCase` spellings and SQL-standard names are registered as
  **aliases** (via `registerAlias`); lookups are commonly case-insensitive.
- Each catalog lists every canonical name with its registered aliases in an *Aliases* column.

### Aggregate combinators

Any aggregate can be suffixed with a **combinator** that transforms its behavior — e.g.
`sum_if(x, cond)`, `count_array(arr)`, `avg_merge(state)`. The full list (including the Proton
streaming combinators `_time_weighted`, `_distinct_streaming`, `_distinct_retract`, `_null_retract`
🟢) is in [functions-aggregate.md](functions-aggregate.md#combinators).

### User-defined functions

`CREATE FUNCTION` registers SQL, JavaScript, Python, and Remote UDFs — see
[admin-objects.md](admin-objects.md) §7.8.6 for the DDL grammar.

### Proton streaming functions 🟢

The functions that make streaming work are called out in each catalog:

- **Table functions** — `table()` (historical mode), the windowing functions `tumble`, `hop`,
  `session`, and `dedup` / `changelog`, plus `rowify`, `call`, `python`, `python_table`. These are
  **detailed inline** (signatures + arguments) in [functions-table.md](functions-table.md).
- **Scalar** — `lag`, `lags`, `lag_behind`, `neighbor`, `emit_version`, `earliest_timestamp`,
  and the internal `__streaming_*` helpers (see [functions-scalar.md](functions-scalar.md)).
- **Aggregate** — `earliest`, `latest`, `xirr`, `max_k`, `min_k`, and the streaming `__*_retract`
  helpers (see [functions-aggregate.md](functions-aggregate.md)).

---
