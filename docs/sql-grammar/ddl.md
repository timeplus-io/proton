[◀ SQL Grammar Reference index](index.md) · **Data definition (DDL)**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 6. Data definition

Data-definition statements are dispatched from `ParserCreateQuery::parseImpl`
*(src/Parsers/ParserCreateQuery.cpp)*, which tries, in order, `CREATE STREAM` /
`CREATE EXTERNAL TABLE` / `CREATE DATABASE` / `CREATE VIEW` / `CREATE DICTIONARY` /
`CREATE MATERIALIZED VIEW`. `ALTER`, `DROP` / `DETACH` / `TRUNCATE`, `RENAME`, `OPTIMIZE`,
`CHECK`, and `EXISTS` are separate top-level parsers (§2). Proton renames ClickHouse's
`TABLE` object to `STREAM` throughout — 🟢 marks productions that are Proton-specific in
form (`STREAM` and its stream-type prefixes); the alter/drop/
partition *machinery* is inherited from ClickHouse and left untagged.

Leaf placeholders (`<expr>`, `<identifier>`, `<compound-identifier>`, `<data-type>`,
`<string-literal>`, `<select-with-union>`, `<setting>`, `<table-name>`, `<column>`, …) are as
declared in §0.

### 6.1 CREATE STREAM  🟢

*(src/Parsers/ParserCreateQuery.cpp — `ParserCreateTableQuery::parseImpl`,
`ParserStorage::parseImpl`, `ParserTablePropertiesDeclarationList`)*

Proton's `CREATE STREAM` reuses the ClickHouse `CREATE TABLE` control flow with the `STREAM`
keyword and a set of stream-type prefixes. Column, index, constraint and primary-key
declarations share the grammar in §6.2.

```
<create-stream> ::=                                                                🟢
    ( CREATE | ATTACH ) [ TEMPORARY ]
    [ EXTERNAL | RANDOM | NULL | INPUT ]                -- stream type; default = append stream
    STREAM [ IF NOT EXISTS ] <table-name>
    [ FROM <string-literal> ]                           -- ATTACH … FROM 'path' only
    (   '(' <table-element>, ... ')'
            [ AS <string-literal> ]                     -- 🟢 EXTERNAL STREAM inline script
            [ <storage> ]                               -- ENGINE / ORDER BY / … / SETTINGS  (§6.1.1)
            [ AS <select-with-union> ]                  -- CREATE … AS SELECT (populated)
      | [ <storage> ] AS <select-with-union>
      | [ <storage> ] AS <table-function>               -- schema inferred from a table function
      | <storage>                                       -- columnless: ENGINE only
    )
    [ COMMENT <string-literal> ]
```

- **Stream-type prefixes** map to `ASTCreateQuery::Type`: bare `STREAM` = append stream;
  `EXTERNAL STREAM` 🟢; `RANDOM STREAM` 🟢; `NULL STREAM` 🟢; `INPUT` / `INPUT STREAM` 🟢
  (an external input, internally an external stream with `is_input`). The type is also
  back-patched from the resolved `ENGINE` name (`ExternalStream`).
- **ATTACH shortcut**: `ATTACH STREAM name;` with nothing after the name re-attaches a
  previously detached stream (no column list, no storage).
- **EXTERNAL STREAM** requires a `SETTINGS` clause; the inline `AS '<script>'` form (a string
  literal defining an exec/script source) still requires `SETTINGS`. `ENGINE` is set to
  `ExternalStream` implicitly.
- **Data format & schema** (external streams / external tables): the payload format is chosen
  with `SETTINGS data_format = '…'`; for Avro / Protobuf the message **schema** is supplied
  either by `CREATE FORMAT SCHEMA` (see [admin-objects.md](admin-objects.md) §7.8.5) or a Kafka
  schema registry. The engine `type` values and every connection/format setting are catalogued
  in [engines.md](engines.md).
- A `PRIMARY KEY` may be given either as a `<table-element>` or inside `<storage>`, but **not
  both** (raises "Multiple primary keys are not allowed").
- 🟢 `PROJECTION` declarations are compiled out at the AST level (parser branch disabled), so
  projections cannot be declared in a stream.
- Every stream implicitly carries `_tp_time datetime64(3, 'UTC')` — added downstream of the
  parser, not a syntax element.

`CREATE EXTERNAL TABLE` is a distinct, narrower statement (not a stream):
*(src/Parsers/ParserCreateExternalTableQuery.cpp)*

```
<create-external-table> ::=                                                          🟢
    ( CREATE OR REPLACE EXTERNAL TABLE
    | CREATE EXTERNAL TABLE [ IF NOT EXISTS ]
    | ATTACH EXTERNAL TABLE [ IF NOT EXISTS ] )
    <table-name>
    [ '(' <table-element>, ... ')' ]
    [ AS <string-literal> ]                             -- inline script table function
    <storage>                                           -- SETTINGS required; ENGINE forbidden
    [ COMMENT <string-literal> ]
```

`SETTINGS` is mandatory and `ENGINE` is rejected; the engine is forced to `ExternalTable`.

#### 6.1.1 Storage clause

*(src/Parsers/ParserCreateQuery.cpp — `ParserStorage::parseImpl`)*

Shared by `CREATE STREAM`, `CREATE EXTERNAL TABLE`, `CREATE DATABASE`, and view/MV targets.
After `ENGINE`, the remaining clauses are parsed in a loop (each at most once, any order):

```
<storage> ::=
    [ ENGINE [ '=' ] <engine> ]                         -- <engine> = <identifier> [ '(' <expr>, ... ')' ]
    { PARTITION BY   <expr>
    | PRIMARY KEY    <expr>
    | ORDER BY       <expr>
    | SAMPLE BY      <expr>
    | TTL            <ttl-expr-list>                     -- §6.2.5
    | SETTINGS       <setting>, ...
    }
```

In database context (`parse_database_engine`) only `ENGINE` and `SETTINGS` are accepted, and at
least one of the two must be present.

> `<engine>` names a **storage engine**. The default for `CREATE STREAM` is the append `Stream`
> engine; the full catalogue — Proton engines (`Stream`, `ExternalStream`,
> `ExternalTable`, `Random`, `MaterializedView`) and inherited ClickHouse engines — with the
> deep External Stream type/settings reference, is in **[engines.md](engines.md)**.

### 6.2 Declarations

#### 6.2.1 Table element

*(src/Parsers/ParserCreateQuery.cpp — `ParserTablePropertyDeclaration::parseImpl`)*

```
<table-element> ::=
      <column-decl>
    | INDEX      <index-decl>
    | CONSTRAINT <constraint-decl>
    | PRIMARY KEY <expr>
```

(`PROJECTION <projection-decl>` exists in the parser but is disabled in Proton, see §6.1.)

#### 6.2.2 Column declaration

*(src/Parsers/ParserCreateQuery.h — `IParserColumnDeclaration<>::parseImpl`)*

```
<column-decl> ::=
    <identifier> [ <data-type> ]
    [   DEFAULT       <expr>
      | MATERIALIZED  <expr>
      | ALIAS         <expr>
      | EPHEMERAL     [ <expr> ]                         -- default = defaultValueOfTypeName(type)
      | AUTO_INCREMENT [ <expr> ]                        -- type defaults to uint64
    ]
    [ NOT NULL | NULL ]                                  -- only when a type is present
    [ COMMENT <string-literal> ]
    [ CODEC '(' <codec>, ... ')' ]
    [ TTL <expr> ]
```

- The data type is required unless the column is immediately followed by
  `DEFAULT`/`MATERIALIZED`/`ALIAS` (or, for non-`require_type` contexts, `COMMENT`/`CODEC`),
  in which case the type is inferred from the expression.
- `NULL`/`NOT NULL` modifiers are only honored when `allow_null_modifiers` is set and a type is
  given. In the `ALTER … MODIFY COLUMN` path the parser also accepts a bare column name plus
  `REMOVE` (see §6.4) and, for `ALTER COLUMN`, a leading `TYPE` keyword before the type.

#### 6.2.3 Index declaration

*(src/Parsers/ParserCreateQuery.cpp — `ParserIndexDeclaration::parseImpl`)*

The standard skip-index:

```
<index-decl> ::=
    <identifier> <expr> TYPE <index-type> [ GRANULARITY <number> ]

<index-type> ::= <identifier> [ '(' <expr>, ... ')' ]     -- e.g. minmax, set(100), bloom_filter(0.01)
```

- Granularity defaults to `DEFAULT_INDEX_GRANULARITY`.

#### 6.2.4 Constraint declarations

*(src/Parsers/ParserCreateQuery.cpp — `ParserConstraintDeclaration::parseImpl`)*

```
<constraint-decl> ::= <identifier> ( CHECK | ASSUME ) <expr>
```

`CHECK` enforces the predicate on insert; `ASSUME` declares it as an optimizer hint without
enforcement.

#### 6.2.5 TTL element list

*(src/Parsers/ExpressionElementParsers.cpp — `ParserTTLElement::parseImpl`;
src/Parsers/ExpressionListParsers.cpp — `ParserTTLExpressionList`)*

```
<ttl-expr-list> ::= <ttl-element>, ...

<ttl-element> ::=
    <expr>
    [   TO DISK   [ IF EXISTS ] <string-literal>
      | TO VOLUME [ IF EXISTS ] <string-literal>
      | GROUP BY  <expr>, ... [ SET <assignment>, ... ]
      | RECOMPRESS CODEC '(' <codec>, ... ')'
      | DELETE [ WHERE <expr> ]                           -- DELETE is the default mode
    ]
```

The leading `<expr>` is the time-to-live expression (typically `<time-col> + INTERVAL …`); the
optional action defaults to `DELETE` when no `TO`/`GROUP BY`/`RECOMPRESS` keyword follows.

#### 6.2.6 Window definition (window-frame spec)

*(src/Parsers/ExpressionElementParsers.cpp — `ParserWindowDefinition::parseImpl`,
`parseWindowDefinitionParts`, `tryParseFrameDefinition`; AST in
src/Parsers/ASTWindowDefinition.h)*

Used by `OVER ( … )` on window functions (§4.2) and by the `WINDOW` clause of `SELECT` (§3.2).
Not a stream-processing window — this is the SQL analytic window frame.

```
<window-def> ::=
    '(' [ <parent-window-name> ]
        [ PARTITION BY <expr>, ... ]
        [ ORDER BY <order-expr>, ... ]
        [ <window-frame> ]
    ')'

<window-frame> ::=
    ( ROWS | GROUPS | RANGE )
    ( BETWEEN <frame-bound> AND <frame-bound>
    | <frame-bound> )                                     -- end defaults to CURRENT ROW

<frame-bound> ::=
      CURRENT ROW
    | UNBOUNDED ( PRECEDING | FOLLOWING )
    | <expr> ( PRECEDING | FOLLOWING )
```

- Omitting the frame keyword yields the default frame (`frame_is_default`).
- Frame-start `UNBOUNDED FOLLOWING` and frame-end `UNBOUNDED PRECEDING` are rejected at parse
  time. A `<parent-window-name>` (a named `WINDOW` this one inherits from) may precede the
  parts; the parser first tries without it, then retries assuming a leading identifier.

### 6.3 CREATE VIEW / DATABASE / DICTIONARY

#### 6.3.1 CREATE VIEW

*(src/Parsers/ParserCreateQuery.cpp — `ParserCreateViewQuery::parseImpl`)*

```
<create-view> ::=
    ( CREATE OR REPLACE VIEW
    | CREATE VIEW [ IF NOT EXISTS ]
    | ATTACH VIEW [ IF NOT EXISTS ] )
    <table-name>
    [ TO INNER UUID <string-literal> | TO <table-name> ]     -- target for a "TO" view
    [ '(' <table-element>, ... ')' ]                          -- explicit column list, must match SELECT
    AS <select-with-union>
    [ COMMENT <string-literal> ]
```

`CREATE MATERIALIZED VIEW` (`CREATE [SCHEDULED] MATERIALIZED VIEW … [INTO …] AS …`) is a
separate Proton parser — see **§5.4** for its full production; it is not repeated here.

#### 6.3.2 CREATE DATABASE

*(src/Parsers/ParserCreateQuery.cpp — `ParserCreateDatabaseQuery::parseImpl`)*

```
<create-database> ::=
    ( CREATE | ATTACH ) DATABASE [ IF NOT EXISTS ] <identifier>
    [ UUID <string-literal> ]
    [ <storage> ]                                        -- database mode: ENGINE and/or SETTINGS only (§6.1.1)
    [ COMMENT <string-literal> ]
    [ <table-override>, ... ]                            -- TABLE OVERRIDE name ( COLUMNS(...) PARTITION BY … )
```

`<table-override>` *(same file — `ParserTableOverrideDeclaration`)* lets a database engine
override per-table `COLUMNS(...)`, `PARTITION BY`, `PRIMARY KEY`, `ORDER BY`, `SAMPLE BY`, `TTL`.

#### 6.3.3 CREATE DICTIONARY

*(src/Parsers/ParserCreateQuery.cpp — `ParserCreateDictionaryQuery::parseImpl`;
src/Parsers/ParserDictionary.cpp — `ParserDictionary::parseImpl`)*

```
<create-dictionary> ::=
    ( CREATE | ATTACH ) DICTIONARY [ IF NOT EXISTS ] <table-name>
    '(' <dict-attr>, ... ')'                             -- attribute declarations (ATTACH omits the body)
    <dictionary-def>

<dictionary-def> ::=
    { PRIMARY KEY <expr>, ...
    | SOURCE   '(' <source-name> '(' <key-value>, ... ')' ')'
    | LIFETIME '(' ( <number> | { MIN <number> MAX <number> | <key-value>, ... } ) ')'
    | LAYOUT   '(' <layout-name> [ '(' <key-value>, ... ')' ] ')'
    | RANGE    '(' <key-value>, ... ')'
    | SETTINGS '(' <setting>, ... ')'
    }                                                    -- each clause at most once, any order
```

### 6.4 ALTER

*(src/Parsers/ParserAlterQuery.cpp — `ParserAlterQuery::parseImpl`,
`ParserAlterCommandList`, `ParserAlterCommand::parseImpl`)*

```
<alter> ::=
    ALTER ( STREAM | INPUT | VIEW | DATABASE ) <target> <alter-command>, ...

<target> ::=
      <compound-identifier>       -- for STREAM / INPUT / VIEW
    | <identifier>                -- for DATABASE
```

`ALTER INPUT` / `ALTER VIEW` reuse the `STREAM` command set (setting `is_input` / `is_view`);
`ALTER DATABASE` accepts only `MODIFY SETTING`. The command families below are all
ClickHouse-inherited machinery (untagged). Multiple commands are comma-separated.

```
<alter-command> ::=
  -- Column commands
      ADD COLUMN [ IF NOT EXISTS ] <column-decl>                  -- always appended last (no FIRST/AFTER in Proton)
    | DROP COLUMN [ IF EXISTS ] <column>
    | CLEAR COLUMN [ IF EXISTS ] <column> [ IN PARTITION <partition> ]
    | ( MODIFY | ALTER ) COLUMN [ IF EXISTS ] <column-decl>
          [ REMOVE ( DEFAULT | MATERIALIZED | ALIAS | COMMENT | CODEC | TTL ) ]
    | RENAME COLUMN [ IF EXISTS ] <column> TO <column>
    | COMMENT COLUMN [ IF EXISTS ] <column> <string-literal>
    | MATERIALIZE COLUMN <column> [ IN PARTITION <partition> ]

  -- Index / constraint commands
    | ADD INDEX [ IF NOT EXISTS ] <index-decl>                    -- appended last
    | DROP INDEX [ IF EXISTS ] <identifier>
    | CLEAR INDEX [ IF EXISTS ] <identifier> [ IN PARTITION <partition> ]
    | MATERIALIZE INDEX [ IF EXISTS ] <identifier> [ IN PARTITION <partition> ] [ WITH CLEAR ]   -- 🟢 WITH CLEAR
    | ADD CONSTRAINT [ IF NOT EXISTS ] <constraint-decl>
    | DROP CONSTRAINT [ IF EXISTS ] <identifier>

  -- Table-level property commands
    | MODIFY ORDER BY <expr>
    | MODIFY SAMPLE BY <expr>   | REMOVE SAMPLE BY
    | MODIFY TTL <ttl-expr-list> | REMOVE TTL | MATERIALIZE TTL [ IN PARTITION <partition> ]
    | MODIFY SETTING <setting>, ...        | RESET SETTING <identifier>, ...
    | MODIFY QUERY SETTING <setting>, ...  | RESET QUERY SETTING <identifier>, ...   -- 🟢 (materialized-view query settings)
    | MODIFY QUERY <select-with-union>                                              -- 🟢 (redefine MV query)
    | MODIFY COMMENT <string-literal>

  -- Mutations
    | UPDATE <assignment>, ... [ IN PARTITION <partition> ] WHERE <expr>
    | DELETE [ IN PARTITION <partition> ] WHERE <expr>

  -- Partition manipulation
    | ( DETACH | DROP ) PARTITION <partition>   | ( DETACH | DROP ) PART <string-literal>
    | DROP DETACHED ( PARTITION <partition> | PART <string-literal> )
    | ATTACH PARTITION <partition> [ FROM <db.table> ]    -- FROM form ⇒ REPLACE
    | ATTACH PART <string-literal>
    | REPLACE PARTITION <partition> FROM <db.table>
    | ( MOVE PARTITION <partition> | MOVE PART <string-literal> )
          ( TO DISK <string-literal> | TO VOLUME <string-literal> | TO TABLE <db.table> | TO SHARD <string-literal> )
    | FETCH ( PARTITION <partition> | PART <string-literal> ) FROM <string-literal>
    | FREEZE   [ PARTITION <partition> ] [ WITH NAME <string-literal> ]
    | UNFREEZE [ PARTITION <partition> ]   WITH NAME <string-literal>
```

Notes:
- 🟢 Proton disables `FIRST` / `AFTER <col>` positioning: `ADD`/`MODIFY COLUMN` and `ADD INDEX`
  always append last. `ADD PROJECTION` / `DROP PROJECTION` / `MATERIALIZE PROJECTION` are
  compiled out (projections unsupported).
- `<partition>` is parsed by `ParserPartition` (a partition-key expression, `ID '…'`, `ALL`, or
  a tuple); `<assignment>` is `<column> '=' <expr>`.

### 6.5 DROP / DETACH / TRUNCATE / RENAME / OPTIMIZE / CHECK / EXISTS

#### 6.5.1 DROP / DETACH / TRUNCATE

*(src/Parsers/ParserDropQuery.cpp — `ParserDropQuery::parseImpl`, `parseDropQuery`)*

One parser drives all three kinds (`Drop` / `Detach` / `Truncate`):

```
<drop> ::=
    ( DROP | DETACH | TRUNCATE )
    (   DATABASE [ IF EXISTS ] <identifier>
      | [ VIEW | DICTIONARY | INPUT | TEMPORARY ] [ STREAM ] [ IF EXISTS ] <table-name>
    )
    [ PERMANENTLY ]                    -- DETACH only
    [ NO DELAY | SYNC ]
    [ CASCADE ]                        -- 🟢
```

- 🟢 The object keyword is `STREAM` (ClickHouse `TABLE`); for `TRUNCATE` the `STREAM` keyword is
  optional. `VIEW` / `DICTIONARY` / `INPUT` select the corresponding object kind.
- 🟢 `CASCADE` is a Proton addition. `ATTACH STREAM …` (the counterpart of `DETACH`) is parsed
  by the `CREATE STREAM` path (§6.1), not here.

#### 6.5.2 RENAME / OPTIMIZE / CHECK / EXISTS

```
<rename>   ::= RENAME STREAM <db.table> TO <db.table> { ',' <db.table> TO <db.table> }
                                                        (src/Parsers/ParserRenameQuery.cpp)   🟢

<optimize> ::= OPTIMIZE STREAM <table-name> [ PARTITION <partition> ] [ FINAL ]
               [ DEDUPLICATE [ BY <column-spec>, ... ] ]
                                                        (src/Parsers/ParserOptimizeQuery.cpp) 🟢

<check>    ::= CHECK TABLE <table-name> [ PARTITION <partition> ]
                                                        (src/Parsers/ParserCheckQuery.cpp)

<exists>   ::= EXISTS ( DATABASE <identifier>
                      | VIEW <table-name>
                      | DICTIONARY <table-name>
                      | [ TEMPORARY ] [ STREAM | INPUT | TABLE ] <table-name> )
                                                        (src/Parsers/ParserTablePropertiesQuery.cpp)
```

- 🟢 Proton fixes the object keyword to `STREAM` for `RENAME` and `OPTIMIZE`; the ClickHouse
  `EXCHANGE TABLES` / `RENAME DATABASE` / `RENAME DICTIONARY` variants are disabled.
- `<column-spec>` in `OPTIMIZE … DEDUPLICATE BY` is a columns matcher / `*` / identifier, with
  only the `EXCEPT` transformer allowed.
- `ParserTablePropertiesQuery` also produces `SHOW CREATE …` / `DESCRIBE` forms (covered under
  §7); only the `EXISTS` family is shown here. `CHECK TABLE` keeps the literal `TABLE` keyword.

---
