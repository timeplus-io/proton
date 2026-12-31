[◀ SQL Grammar Reference index](index.md) · **Data types**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 8. Data types

Types are registered in `src/DataTypes/` and resolved by `DataTypeFactory`
*(src/DataTypes/DataTypeFactory.cpp)*. Proton's **canonical** type names are lowercase
`snake_case` (`uint8`, `fixed_string`, `low_cardinality`). ClickHouse `PascalCase` names
(`UInt8`, `FixedString`, `LowCardinality`) and the active SQL-standard / MySQL compatibility
names registered by `registerAlias` are accepted as **aliases** (see §8.4).

### 8.1 Grammar

*(src/Parsers/ParserDataType.cpp)*

```
<data-type> ::= <type-name> [ '(' <type-arg>, ... ')' ]

<type-name> ::= <identifier> [ <sql-standard-suffix> ]

<type-arg> ::=
      <data-type>                                  -- nested type, e.g. array(int32)
    | <literal>                                    -- e.g. fixed_string(16), decimal(10, 2)
    | <name> <data-type>                           -- named element (nested / tuple)
    | <string-literal> '=' <number>                -- enum element 'a' = 1
    | <identifier> '=' <number>                    -- e.g. dynamic(max_types=8)
    | SKIP [ REGEXP <string-literal> | <path> ]    -- json(...) skip argument
```

- Standard aliases registered with `registerAlias` are **case-insensitive**. Trailing commas
  in an argument list are tolerated (`tuple(int32, string,)`).
- Special argument parsers exist for `dynamic(...)` (`key=N`), `json(...)` (paths, `SKIP`,
  `SKIP REGEXP`), `nested(...)`, `tuple(...)`, `enum*(...)`, and
  `aggregate_function` / `simple_aggregate_function` (optional version number, then function
  name, then element types).
- 🟢 `ParserFunctionArgument` *(src/Parsers/Streaming/ParserFunctionArgument.cpp)* parses a
  `<name> <data-type>` pair, used for typed streaming function / table-function arguments.

### 8.2 How names and aliases resolve

Two alias families exist (both in `src/DataTypes/*.cpp`):

- **Standard aliases** — registered with active `registerAlias` calls, always available and
  **case-insensitive** (SQL-standard + MySQL/Postgres compatibility, e.g. `VARCHAR`, `BIGINT`,
  `NUMERIC`). Aliases that are only present in commented-out source lines are not accepted and
  are not listed below.
- **ClickHouse aliases** 🟢-compat — registered with `registerClickHouseAlias`, the ClickHouse
  spellings (`UInt8`, `Datetime64`). These resolve when the type is parsed in
  ClickHouse-compatible mode: the factory applies `getAliasToOrName(getClickHouseAliasToOrName(name))`,
  so a two-hop alias such as `BIGINT → bigint → int64` resolves correctly.
- **`<type>_with_dictionary`** (or ClickHouse `<Type>WithDictionary`) is rewritten to
  `low_cardinality(<type>)`.

### 8.3 Type catalog

Every active canonical type (56 total). "Params" shows the accepted argument form; "Aliases" lists the
non-canonical spellings that resolve to it (case-insensitive standard aliases in lowercase,
ClickHouse aliases as written).

#### Signed integers

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `int8` | — | `Int8`, `byte` (`BYTE`) |
| `int16` | — | `Int16`, `smallint` (`SMALLINT`) |
| `int32` | — | `Int32`, `int` (`INT`), `integer` (`INTEGER`) |
| `int64` | — | `Int64`, `bigint` (`BIGINT`) |
| `int128` | — | `Int128` |
| `int256` | — | `Int256` |

#### Unsigned integers

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `uint8` | — | `UInt8` |
| `uint16` | — | `UInt16` |
| `uint32` | — | `UInt32`, `uint` (`UINT`) |
| `uint64` | — | `UInt64` |
| `uint128` | — | `UInt128` |
| `uint256` | — | `UInt256` |

#### Floating point & decimal

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `float32` | — | `Float32`, `float` (`FLOAT`) |
| `float64` | — | `Float64`, `double` (`DOUBLE`) |
| `decimal` | `(P, S)` — precision, scale | `Decimal`, `numeric` (`NUMERIC`) |
| `decimal32` | `(S)` | `Decimal32` |
| `decimal64` | `(S)` | `Decimal64` |
| `decimal128` | `(S)` | `Decimal128` |
| `decimal256` | `(S)` | `Decimal256` |

#### Boolean

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `bool` | — | `Bool`, `boolean` |

#### String

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `string` | — | `String`, `varchar` (`VARCHAR`) |
| `fixed_string` | `(N)` — byte length | `FixedString` |

#### Date & time

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `date` | — | `Date` |
| `date32` | — | `Date32` |
| `datetime` | `([tz])` | `Datetime` |
| `datetime32` | `([tz])` | `Datetime32` (synonym of `datetime`, second resolution) |
| `datetime64` | `([precision [, tz]])` — default precision 3 | `Datetime64` |

#### UUID & network

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `uuid` | — | `UUID` |
| `ipv4` | — | `IPv4`, `inet4` (`INET4`) |
| `ipv6` | — | `IPv6`, `inet6` (`INET6`) |

#### Enumerations

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `enum8` | `('a' = 1, ...)` — Int8 values | `Enum8` |
| `enum16` | `('a' = 1, ...)` — Int16 values | `Enum16` |
| `enum` | `('a' = 1, ...)` — resolves to `enum8`/`enum16` by value range | `Enum` |

#### Composite / nested

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `array` | `(T)` | `Array` |
| `tuple` | `([name] T, ...)` — named or positional | `Tuple` |
| `map` | `(K, V)` | `Map` |
| `nested` | `(name T, ...)` | `Nested` |
| `nullable` | `(T)` | `Nullable` |
| `low_cardinality` | `(T)` | `LowCardinality`; also `T_with_dictionary` / `<Type>WithDictionary` |

#### Disabled geo domain types

`point`, `ring`, `polygon`, and `multi_polygon` exist in `DataTypeCustomGeo.cpp`, but
`registerDataTypeDomainGeo(*this)` is commented out in `DataTypeFactory`, so these names and
their ClickHouse aliases are not active data types in this checkout.

#### Semi-structured

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `json` | `([SKIP path], ...)` — also backs the `Object('json')` type | `JSON` |
| `dynamic` | `([max_types = N])` | — |
| `variant` | `(T1, T2, ...)` | — |

#### Aggregation state

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `aggregate_function` | `([version,] func, T, ...)` | `AggregateFunction` |
| `simple_aggregate_function` | `(func, T, ...)` | `SimpleAggregateFunction` |

#### Interval (used by `INTERVAL` expressions; not typically a column type)

`interval_nanosecond`, `interval_microsecond`, `interval_millisecond`, `interval_second`,
`interval_minute`, `interval_hour`, `interval_day`, `interval_week`, `interval_month`,
`interval_quarter`, `interval_year`.
ClickHouse aliases: `IntervalNanosecond` … `IntervalYear` (PascalCase per unit).

#### Special

| Canonical | Params | Aliases |
|-----------|--------|---------|
| `nothing` | — | `Nothing` (the element type of an empty `array()` / `NULL`) |

### 8.4 Complete alias reference

**Standard aliases** (`registerAlias`, case-insensitive, always available):

| Alias | Resolves to |
|-------|-------------|
| `byte` | `int8` |
| `smallint` | `int16` |
| `int`, `integer` | `int32` |
| `bigint` | `int64` |
| `uint` | `uint32` |
| `float` | `float32` |
| `double` | `float64` |
| `numeric` | `decimal` |
| `boolean` | `bool` |
| `varchar` | `string` |
| `inet4` | `ipv4` |
| `inet6` | `ipv6` |

**ClickHouse aliases** 🟢-compat (`registerClickHouseAlias`, resolve in ClickHouse-compatible mode):

Registered ClickHouse aliases cover the inherited type spellings — e.g. `Int8`…`Int256`,
`UInt8`…`UInt256`, `Float32`/`Float64`, `Decimal`/`Decimal32`…`Decimal256`, `String`,
`FixedString`, `Date`, `Date32`, `Datetime`/`Datetime32`/`Datetime64`, `UUID`, `IPv4`/`IPv6`,
`Enum`/`Enum8`/`Enum16`, `Array`, `Tuple`, `Map`, `Nested`, `Nullable`, `LowCardinality`,
`JSON`, `AggregateFunction`, `SimpleAggregateFunction`, `Interval*`, `Nothing`, `Bool`.
The uppercase SQL keywords `INT`, `INTEGER`, `SMALLINT`, `BIGINT`,
`UINT`, `BYTE`, `FLOAT`, `DOUBLE`, `INET4`, `INET6` are ClickHouse aliases that chain through a
standard alias to the canonical type (e.g. `BIGINT → bigint → int64`).

---
