[◀ SQL Grammar Reference index](index.md) · **Proton administrative objects**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 7.8 Proton administrative objects  🟢

All statements in this section are **Proton-specific** (parsers directly under `src/Parsers/`,
not inherited from ClickHouse) and are therefore 🟢-tagged. As in §7.7, every `ON CLUSTER` clause
is commented out (`/// proton:` fenced) and not accepted.

### 7.8.1 ALERT  🟢

*(src/Parsers/ParserCreateAlertQuery.cpp, ParserDropAlertQuery.cpp,
ParserShowAlertsQuery.cpp, ParserShowCreateAlertQuery.cpp)*

An alert runs a streaming `SELECT` and calls a handler function on the results, with optional
batching and rate-limiting.

```
<create-alert> ::=                                                              🟢
    CREATE ALERT [ IF NOT EXISTS ] [ <db> '.' ] <name>
    [ BATCH <number> ( EVENT | EVENTS ) WITH TIMEOUT <interval> ]
    [ LIMIT <number> ( ALERT | ALERTS ) PER <interval> ]
    CALL <function-name>
    AS <select>

<drop-alert>        ::= DROP ALERT [ IF EXISTS ] [ <db> '.' ] <name>            🟢
<show-alerts>       ::= SHOW ALERTS [ FROM <db> ]                               🟢
<show-create-alert> ::= SHOW CREATE ALERT [ <db> '.' ] <name>                   🟢
```

- `<interval>` accepts `to_interval_xxx(...)` functions, the `INTERVAL n unit` operator, or the
  Proton interval-alias shorthand (`1m`, `2s`, …) — see §4.3.
- `<select>` is a single `ParserSelectQuery` (streaming query), not a `UNION`.

### 7.8.2 TASK  🟢

*(src/Parsers/ParserCreateTaskQuery.cpp, ParserDropTaskQuery.cpp,
ParserShowTasksQuery.cpp, ParserShowCreateTaskQuery.cpp)*

A task periodically executes a SQL template on a schedule.

```
<create-task> ::=                                                               🟢
    ( CREATE OR REPLACE TASK
    | CREATE TASK [ IF NOT EXISTS ] )
    [ <db> '.' ] <name>
    SCHEDULE ( <string-literal> | <interval> )              -- cron string (NOT yet implemented) or interval
    [ TIMEOUT <interval> ]
    [ CHECKPOINT <string-literal> ]                         -- JSON object mapping checkpoint columns
    [ INTO [ <db> '.' ] <table> ]
    AS <sql-text>                                           -- raw text up to the terminating ';'

<drop-task>        ::= DROP TASK [ IF EXISTS ] [ <db> '.' ] <name>              🟢
<show-tasks>       ::= SHOW TASKS [ ( FROM | IN ) <db> ]                        🟢
<show-create-task> ::= SHOW CREATE TASK [ <db> '.' ] <name>                     🟢
```

- `IF NOT EXISTS` is mutually exclusive with `OR REPLACE`.
- The body after `AS` is captured **verbatim** as a SQL template string (the parser copies raw
  tokens until `;`), so it is not itself parsed here.
- `CHECKPOINT` must be a JSON object literal; its keys become the checkpoint column names.

### 7.8.3 DISK  🟢

*(src/Parsers/ParserCreateDiskQuery.cpp, ParserDropDiskQuery.cpp,
ParserShowCreateDiskQuery.cpp; `SHOW DISKS` is handled by the shared `ParserShowTablesQuery`)*

```
<create-disk> ::=                                                               🟢
    CREATE ( OR REPLACE DISK | DISK [ IF NOT EXISTS ] ) <name>
    <disk-function>                                         -- must be a disk(...) function call

<drop-disk>        ::= DROP DISK [ IF EXISTS ] <name>                           🟢
<show-create-disk> ::= SHOW CREATE DISK <name>                                  🟢
```

`<disk-function>` is an ordinary `<function-call>` whose name must be exactly `disk`
(e.g. `disk(type='s3', endpoint=..., ...)`).

### 7.8.4 STORAGE POLICY  🟢

*(src/Parsers/ParserCreateStoragePolicyQuery.cpp, ParserDropStoragePolicyQuery.cpp;
`SHOW STORAGE POLICIES` is handled by the shared `ParserShowTablesQuery`)*

```
<create-storage-policy> ::=                                                     🟢
    CREATE ( OR REPLACE STORAGE POLICY | STORAGE POLICY [ IF NOT EXISTS ] ) <name>
    AS <string-literal>                                    -- YAML config as a string literal

<drop-storage-policy> ::= DROP STORAGE POLICY [ IF EXISTS ] <name>              🟢
```

### 7.8.5 FORMAT SCHEMA  🟢

*(src/Parsers/ParserCreateFormatSchemaQuery.cpp, ParserDropFormatSchemaQuery.cpp,
ParserShowFormatSchemasQuery.cpp, ParserShowCreateFormatSchemaQuery.cpp)*

```
<create-format-schema> ::=                                                      🟢
    CREATE ( OR REPLACE FORMAT SCHEMA | FORMAT SCHEMA [ IF NOT EXISTS ] ) <name>
    AS <string-literal>                                    -- schema body
    TYPE <schema-type>                                     -- e.g. Protobuf, CapnProto

<drop-format-schema>        ::= DROP FORMAT SCHEMA [ IF EXISTS ] <name> [ TYPE <schema-type> ]   🟢
<show-format-schemas>       ::= SHOW FORMAT SCHEMAS [ TYPE <schema-type> ]                       🟢
<show-create-format-schema> ::= SHOW CREATE FORMAT SCHEMA <name> [ TYPE <schema-type> ]          🟢
```

### 7.8.6 FUNCTION (UDF)  🟢

*(src/Parsers/ParserCreateFunctionQuery.cpp, ParserDropFunctionQuery.cpp,
ParserShowFunctionsQuery.cpp, ParserShowCreateFunctionQuery.cpp)*

`CREATE FUNCTION` covers four UDF languages plus an aggregation flag. The parser distinguishes
them by a combination of the **leading keyword**, whether a **typed argument list** follows the
name, the presence of a `RETURNS` clause, and an explicit `LANGUAGE` keyword:

```
<create-function> ::=                                                           🟢
    ( CREATE OR REPLACE <function-kind>
    | CREATE <function-kind> [ IF NOT EXISTS ] )
    <name>
    ( <sql-udf> | <typed-udf> )

<function-kind> ::= FUNCTION | AGGREGATE FUNCTION | REMOTE FUNCTION

<sql-udf> ::=                                              -- taken when no '(' arg-list follows the name
    AS <lambda-expression>                                 -- e.g. AS x -> x + 1

<typed-udf> ::=                                            -- taken when a typed argument list follows
    '(' <arg-decls> ')' RETURNS <data-type>
    ( LANGUAGE JAVASCRIPT AS <string-literal> [ SETTINGS <settings> ]     -- JavaScript UDF
    | LANGUAGE PYTHON     AS <string-literal> [ SETTINGS <settings> ]     -- Python UDF (build-gated)
    | <remote-kv-pairs> )                                                 -- REMOTE UDF: no AS, no LANGUAGE

<remote-kv-pairs> ::= <remote-kv-pair> { <remote-kv-pair> }
<remote-kv-pair> ::=
    ( URL | AUTH_METHOD | AUTH_HEADER | AUTH_KEY | EXECUTION_TIMEOUT ) <literal>
                                                          -- URL is required; AUTH_METHOD is 'none' or 'auth_header'
```

**How the language is distinguished** (verified against `parseImpl`), producing
`ASTCreateFunctionQuery::Language`:

- Leading keyword sets the initial shape: `AGGREGATE FUNCTION` sets the aggregation flag;
  `REMOTE FUNCTION` forces language **Remote**; plain `FUNCTION` is still undetermined.
- After the name, `ParserArguments` tries to parse a `(...)` typed argument list. If it does **not**
  match, the statement is a **SQL** UDF: `AS <lambda>` (default `Language::SQL`).
- If the argument list matches and `RETURNS <type>` follows, the parser then looks for a
  `LANGUAGE` keyword: `LANGUAGE JAVASCRIPT` → **JavaScript**, `LANGUAGE PYTHON` → **Python**
  (only compiled in when `USE_PYTHON_UDF`). For JavaScript/Python the body is a
  `AS '<source>'` string literal, with an optional `SETTINGS` block.
- A **REMOTE** function (from the `REMOTE FUNCTION` keyword) takes the `RETURNS` type but **no**
  `LANGUAGE` and **no** `AS`; instead it is followed by a key/value pair set. `url` is mandatory;
  `auth_method` must be `'none'` or `'auth_header'` (and `auth_header`+`auth_key` are required iff
  `auth_header`). Remote functions may not be aggregates.
- Remote UDF key/value pairs are whitespace-separated. The parser does not consume `=` tokens or
  comma separators in this production.
- So the four languages resolve as: **SQL** (no arg-list, lambda body), **JavaScript**
  (`LANGUAGE JAVASCRIPT`), **Python** (`LANGUAGE PYTHON`), **Remote** (`REMOTE FUNCTION` +
  key/value config) — with aggregation an orthogonal flag on SQL/JS/Python.

```
<drop-function> ::= DROP FUNCTION [ IF EXISTS ] <name> [ SETTINGS <settings> ]  🟢
<show-functions> ::= SHOW FUNCTIONS [ WHERE <expr> ]                            🟢
<show-create-function> ::= SHOW CREATE FUNCTION <name>                          🟢
```

Note: `SHOW FUNCTIONS` supports only a `WHERE <expr>` filter here (no `LIKE`), and `<arg-decls>`
(typed `<name> <data-type>` pairs) is parsed by `ParserArguments` — **summarized**, not expanded.

### 7.8.7 NAMED COLLECTION  🟢

*(ParserCreateQuery.cpp — `ParserCreateNamedCollectionQuery`; ParserAlterNamedCollectionQuery.cpp,
ParserDropNamedCollectionQuery.cpp)*

```
<create-named-collection> ::=                                                   🟢
    CREATE NAMED COLLECTION [ IF NOT EXISTS ] <name>
    AS <kv-with-override>, ...

<alter-named-collection> ::=                                                    🟢
    ALTER NAMED COLLECTION [ IF EXISTS ] <name>
    [ SET <kv-with-override>, ... ]
    [ DELETE <key>, ... ]

<drop-named-collection> ::= DROP NAMED COLLECTION [ IF EXISTS ] <name>          🟢

<kv-with-override> ::= <key> '=' <value> [ OVERRIDABLE | NOT OVERRIDABLE ]
```

`<key> '=' <value>` pairs are parsed by `ParserSetQuery::parseNameValuePair`; the per-key
`OVERRIDABLE` / `NOT OVERRIDABLE` flag records overridability.

---
