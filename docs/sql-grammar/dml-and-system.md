[◀ SQL Grammar Reference index](index.md) · **DML & system statements**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 7. Other statements

Everything outside SELECT, expressions, streaming clauses and DDL: data insertion,
server administration, introspection, session/transaction control and backup. Productions
are reconstructed from each parser's `parseImpl`; 🟢 marks Proton-specific behavior.

### 7.1 INSERT

*(src/Parsers/ParserInsertQuery.cpp — `ParserInsertQuery::parseImpl`)*

```
<insert> ::=
    INSERT INTO [ TABLE ] <insert-target>
    [ '(' <insert-column>, ... ')' ]
    [ FROM INFILE <string-literal> [ COMPRESSION <string-literal> ] ]
    [ SETTINGS <setting>, ... ]
    <insert-source>
    [ SETTINGS <setting>, ... ]                 -- only if allow_settings_after_format_in_insert

<insert-target> ::=
      [ <database> '.' ] <table-name>
    | FUNCTION <table-function> [ PARTITION BY <expr> ]

<insert-source> ::=
      VALUES <inline-data>                       -- rows follow the keyword (raw, format = Values)
    | FORMAT <identifier> <inline-data>          -- rows follow in the named input format
    | ( SELECT … | WITH … ) [ FORMAT <identifier> ]   -- INSERT … SELECT / CTE
    | WATCH <watch>                              -- INSERT … WATCH (see §7.4)
    | ε                                          -- empty source only allowed with FROM INFILE

<insert-column> ::=                              -- (src/Parsers/ParserInsertQuery.cpp — ParserInsertElement)
      <columns-matcher>                          -- COLUMNS('regex') / COLUMNS(a, b)
    | <qualified> '.' '*'
    | '*'
    | <compound-identifier>
```

- The `TABLE` keyword is optional. `FUNCTION <table-function>` inserts through a table
  function (e.g. `s3(...)`, `file(...)`); only that form accepts a trailing `PARTITION BY`.
- After `VALUES` the parser stops tokenizing and treats the remainder of the query text as raw
  row data (`format = "Values"`); a `;` immediately after `VALUES` means an empty data block.
  After `FORMAT <name>` the data likewise starts just past the format name (a `;` glued to the
  format name is a syntax error).
- `FROM INFILE '<path>'` reads data from a file, optionally `COMPRESSION '<method>'`; with an
  infile the `VALUES` / `WATCH` / empty-source branches change (an infile INSERT may carry only
  `FORMAT` / `SELECT` / nothing).
- `SETTINGS` may appear before the source; it may **also** appear after `FORMAT`/data only when
  `allow_settings_after_format_in_insert` is enabled — having both raises a syntax error.
- For `INSERT … SELECT … SETTINGS …`, the settings are pushed down into the SELECT
  (`InsertQuerySettingsPushDownVisitor`).

### 7.2 SYSTEM

*(src/Parsers/ParserSystemQuery.cpp — `ParserSystemQuery::parseImpl`)*

```
<system> ::= SYSTEM <system-command>
```

The parser matches `SYSTEM` then scans every `ASTSystemQuery::Type` name (underscores render as
spaces, so `RECOVER_STREAM` ⇒ `RECOVER STREAM`) and **gates the match against an allow-list**
(`ENABLED_COMMANDS`): a command whose keyword parses but is not enabled is rejected. The
enabled set below is therefore the full accepted surface — most of stock ClickHouse's SYSTEM
verbs are intentionally disabled in Proton. `ON CLUSTER` parsing is disabled throughout
(commented out under `/// proton:` fences).

Inherited (ClickHouse) commands, no argument unless noted:

```
<system-command> ::=
      FLUSH LOGS
    | STOP MERGES [ ON VOLUME <policy> '.' <volume> | <db-table> ]
    | START MERGES [ ON VOLUME <policy> '.' <volume> | <db-table> ]
    | STOP TTL MERGES [ <db-table> ] | START TTL MERGES [ <db-table> ]
    | DROP MMAP CACHE
    | DROP COMPILED EXPRESSION CACHE
    | RELOAD DICTIONARY <db-table>                       -- accepts a string-literal name too
```

🟢 Proton-specific streaming / runtime admin verbs:

```
<system-command> ::=                                     -- 🟢 all productions in this block
      ( PAUSE | RESUME | RECOVER ) STREAM <db-table> <shard-id>
    | ( PAUSE | RESUME | ABORT | RECOVER ) MATERIALIZED VIEW <db-table> [ PERMANENT ]
    | ( PAUSE | RESUME | EXECUTE ) TASK <ns-task>
    | INSTALL PYTHON PACKAGE ( <string-literal> [ <string-literal> ]     -- name [ version ]
                             | REQUIREMENTS <string-literal> )
                             { INDEX_URL <string-literal> | EXTRA_INDEX_URL <string-literal> }
    | UNINSTALL PYTHON PACKAGE <string-literal>
    | LIST PYTHON PACKAGES
    | SET LOG LEVEL ( <string-literal> | <identifier> ) [ FOR <string-literal> ] [ SETTINGS <setting>, ... ]
    | SHOW LOGGERS [ LIKE <string-literal> ]
    | DROP FORMAT SCHEMA CACHE [ FOR Protobuf ]
    | JEMALLOC PURGE
    | JEMALLOC ( ENABLE | DISABLE | FLUSH ) PROFILE
```

- `PAUSE|RESUME|RECOVER STREAM` requires a numeric `<shard-id>` literal
  after the stream name; the MV variants take an optional `PERMANENT` flag instead.
- `SET LOG LEVEL` validates the level against the known set (`none`, `fatal`, `critical`,
  `error`, `warning`, `notice`, `information`, `debug`, `trace`, `test`) and lower-cases it;
  `FOR '<logger>'` scopes it and `SETTINGS` is parsed with `ParserSetQuery` (internals mode).
- `INSTALL PYTHON PACKAGE` takes either a package name (with optional version) or a
  `REQUIREMENTS '<text>'` block, followed by any number of `INDEX_URL` / `EXTRA_INDEX_URL`
  overrides.

### 7.3 SHOW and DESCRIBE

The `SHOW …` family is split across several parsers; access-related forms (`SHOW GRANTS`,
`SHOW PRIVILEGES`, `SHOW ACCESS`, `SHOW … ` for access entities) belong to §7.7 and are omitted
here.

#### SHOW TABLES / STREAMS / DATABASES / … *(src/Parsers/ParserShowTablesQuery.cpp)*

```
<show-tables> ::=
    SHOW
    (   DATABASES <name-filter> [ LIMIT <expr> ]
      | FILESYSTEM CACHES
      | CLUSTERS <name-filter> [ LIMIT <expr> ]
      | CLUSTER <identifier-or-string>
      | [ CHANGED ] SETTINGS ( LIKE | ILIKE ) <string-literal>
      | [ TEMPORARY ] ( TABLES | STREAMS | INPUTS | VIEWS | DICTIONARIES )     -- INPUTS/VIEWS 🟢
            [ ( FROM | IN ) <database> ] <name-filter> [ WHERE <expr> ] [ LIMIT <expr> ]
    )

<name-filter> ::= [ NOT ] ( LIKE | ILIKE ) <string-literal>          -- optional
```

- 🟢 `SHOW STREAMS` is an accepted synonym for `SHOW TABLES`; 🟢 `SHOW INPUTS` and 🟢 `SHOW VIEWS`
  restrict the listing to input streams / views.
- `ILIKE` sets case-insensitive matching; `NOT LIKE`/`NOT ILIKE` negate it; `WHERE <expr>` is an
  alternative to a like-pattern (not combinable with it).

#### SHOW PROCESSLIST / SHOW FUNCTIONS

```
<show-processlist> ::= SHOW PROCESSLIST          (src/Parsers/ParserShowProcesslistQuery.h)
<show-functions>   ::= SHOW FUNCTIONS [ WHERE <expr> ]   (src/Parsers/ParserShowFunctionsQuery.cpp)
```

> Other `SHOW` variants exist for Proton admin objects — `SHOW DISKS`, `SHOW STORAGE POLICIES`,
> `SHOW FORMAT SCHEMAS` 🟢, `SHOW ALERTS` 🟢, `SHOW TASKS` 🟢, and the `SHOW CREATE (ALERT | TASK |
> DISK | FUNCTION | FORMAT SCHEMA)` 🟢 forms — documented with those objects in §7.8.

#### SHOW CREATE / EXISTS *(src/Parsers/ParserTablePropertiesQuery.cpp)*

```
<table-properties> ::=
      EXISTS ( DATABASE <database>
             | VIEW <db-table>
             | [ TEMPORARY ] [ STREAM | INPUT | TABLE | DICTIONARY ] <db-table> )
    | SHOW CREATE ( DATABASE <database>
                  | DICTIONARY <db-table>
                  | VIEW <db-table>
                  | [ TEMPORARY ] [ STREAM | INPUT | TABLE | DICTIONARY ] <db-table> )
```

- 🟢 The object keyword accepts `STREAM` / `INPUT` alongside the inherited `TABLE` / `DICTIONARY`
  (all optional — a bare `<db-table>` defaults to the table/stream form).
- `<db-table>` is `[ <database> '.' ] <name>`.

#### DESCRIBE / DESC *(src/Parsers/ParserDescribeTableQuery.cpp)*

```
<describe> ::= ( DESCRIBE | DESC ) [ STREAM ] <table-expression>
```

- The optional keyword is spelled `STREAM` in Proton 🟢 (the ClickHouse `TABLE` slot). The target
  is a full `<table-expression>` (§3.4), so `DESCRIBE table(s)`, `DESCRIBE (SELECT …)` and
  `DESCRIBE tumble(s, 5s)` are all valid.

#### DESCRIBE FILESYSTEM CACHE *(src/Parsers/ParserDescribeCacheQuery.cpp)*

```
<describe-cache> ::= ( DESCRIBE | DESC ) FILESYSTEM CACHE <string-literal>
```

### 7.4 KILL / WATCH

#### KILL *(src/Parsers/ParserKillQueryQuery.cpp)*

```
<kill> ::=
    KILL ( QUERY | MUTATION | PART_MOVE_TO_SHARD | TRANSACTION )
    WHERE <expr>
    [ SYNC | ASYNC | TEST ]
```

- The `WHERE <expr>` predicate is **required** and selects the rows (from the corresponding
  system table) to kill. `ON CLUSTER` is disabled (Proton). `SYNC` waits, `ASYNC` returns
  immediately, `TEST` only reports what would be killed.

#### WATCH *(src/Parsers/ParserWatchQuery.cpp)*

```
<watch> ::= WATCH [ <database> '.' ] <table-name> [ EVENTS ] [ LIMIT <number> ]
```

- `EVENTS` requests the lightweight event/version stream rather than full rows; `LIMIT <number>`
  bounds the number of updates.

### 7.5 SET / USE / transaction control

#### SET *(src/Parsers/ParserSetQuery.cpp)*

```
<set> ::= SET <assignment>, ...

<assignment> ::=
      <compound-identifier> '=' ( <literal> | <map-literal> | disk '(' <setting>, ... ')' )
    | <compound-identifier> '=' DEFAULT                     -- reset to default
    | <param-name> '=' <param-value>                        -- query parameter (name starts with the
                                                            --   query-parameter prefix)

<map-literal> ::= '{' <string-literal> ':' <string-literal> { ',' <string-literal> ':' <string-literal> } '}'
```

- A standalone `SET` sets session settings; the same parser (in `parse_only_internals` mode)
  backs `SETTINGS` clauses elsewhere. `SET TRANSACTION …` is deliberately **not** matched here —
  the parser bails so transaction control (below) can handle it.
- `= DEFAULT` restores a setting's default; a `disk(type=…, path=…)` function value is accepted
  for storage-configuration settings; the special `<param-name>` form binds a query parameter.
- `SET ROLE` is an access-control statement (§7.7), parsed by a different rule.
- The full catalogue of settings a `SET` / `SETTINGS` assignment accepts (name, type, default,
  description; Proton streaming settings tagged 🟢) is in [query-settings.md](query-settings.md).

#### USE *(src/Parsers/ParserUseQuery.cpp)*

```
<use> ::= USE <database>
```

Switches the current database for the session.

#### Transaction control *(src/Parsers/ParserTransactionControl.cpp)*

```
<transaction-control> ::=
      BEGIN TRANSACTION
    | COMMIT
    | ROLLBACK
    | SET TRANSACTION SNAPSHOT <number>
```

### 7.6 BACKUP / RESTORE

*(src/Parsers/ParserBackupQuery.cpp — `ParserBackupQuery::parseImpl`)*

```
<backup> ::=
    ( BACKUP | RESTORE ) <backup-element>, ...
    ( TO | FROM ) <backup-name>                     -- TO with BACKUP, FROM with RESTORE
    [ SETTINGS <backup-setting>, ... ]

<backup-element> ::=
    ( TABLE <db-table> [ <partitions> ] [ ( AS | INTO ) <db-table> ] [ <partitions> ]
    | DICTIONARY <db-table>            [ ( AS | INTO ) <db-table> ]
    | DATABASE <database>              [ ( AS | INTO ) <database> ]
    | TEMPORARY TABLE <name>           [ ( AS | INTO ) <name> ]
    | ALL DATABASES
    | ALL TEMPORARY TABLES
    | EVERYTHING )

<partitions>     ::= ( PARTITION | PARTITIONS ) <partition>, ...
<backup-name>    ::= <identifier> [ '(' <argument>, ... ')' ]      -- e.g. Disk('bak', 'p'), File('…')
<backup-setting> ::=
      <setting>                                       -- key = value (ParserSetQuery, internals)
    | base_backup '=' <backup-name>                   -- incremental base
```

- `BACKUP` uses `TO`, `RESTORE` uses `FROM`; both take the same comma-separated element list.
- `AS`/`INTO` renames an element on backup/restore; `<partitions>` (only for `TABLE`) may appear
  before or after the rename clause.
- `<backup-name>` is an identifier-with-parameters naming the backup destination/source engine
  (e.g. `Disk(...)`, `File(...)`, `S3(...)`). `SETTINGS` entries may include a `base_backup=<name>`
  for incremental backups.

