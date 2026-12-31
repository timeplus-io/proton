[◀ SQL Grammar Reference index](index.md) · **Streaming extensions**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 5. 🟢 Streaming extensions

All productions in this section are Proton-specific.

### 5.1 EMIT clause  🟢

*(src/Parsers/Streaming/ParserEmitQuery.cpp)*

Controls **when** a streaming query produces output. As a `SELECT` sub-clause the leading
`EMIT` keyword is consumed by `ParserSelectQuery`; as a standalone parse it is included.
Verified against `parseImpl`: after the optional stream mode, the parser checks `LAST`, then
`AFTER SESSION CLOSE` / `AFTER KEY EXPIRE`, then the mutually-exclusive trigger chain
(`AFTER WINDOW CLOSE`/`AFTER WATERMARK` | `PERIODIC` | `ON UPDATE` | `PER EVENT` | bare `TIMEOUT`).
The trigger group is **optional**: none of the `if`/`else if` branches is required, so a
mode-only clause (bare `EMIT`, or `EMIT STREAM` / `EMIT CHANGELOG` / `EMIT DELTA`) parses and
applies the query's default emit semantics.

```
<emit> ::=
    EMIT [ STREAM | CHANGELOG | DELTA ]
         [ <emit-last>
         | <emit-session>
         | <emit-trigger> ]

<emit-last> ::=                                         -- (will be deprecated)
    LAST <interval> [ ON PROCTIME ]                     -- STREAM mode only

<emit-session> ::=
    ( AFTER SESSION CLOSE | AFTER KEY EXPIRE )
        [ IDENTIFIED BY ( <ts-col> | '(' <ts-col>, <start-col>, <end-col> ')' ) ]
        ( WITH MAXSPAN | WITH ONLY MAXSPAN ) <interval>
        [ AND TIMEOUT <interval> ]

<emit-trigger> ::=
      AFTER WINDOW CLOSE   <watermark-mods>             -- AFTER WATERMARK is the old alias
    | PERIODIC <interval> [ REPEAT | ON UPDATE ] <watermark-mods>
    | ON UPDATE [ WITH BATCH <interval> ] <watermark-mods>
    | PER EVENT <watermark-mods>
    | TIMEOUT <interval>                                -- backward-compat shorthand

<watermark-mods> ::= [ WITH DELAY <interval> ] [ AND TIMEOUT <interval> ]
```

Semantic equivalences noted in the parser:
- `AFTER WINDOW CLOSE` ⇔ old `AFTER WATERMARK`.
- `PERIODIC <interval> ON UPDATE` ⇔ `ON UPDATE WITH BATCH <interval>`.
- Bare `EMIT TIMEOUT 30s` implies `AFTER WINDOW CLOSE` / `PERIODIC` for aggregations
  (backward compatibility).
- `IDENTIFIED BY` accepts either a single timestamp column, or a 3-tuple
  `(ts_col, session_start, session_end)` where `start`/`end` may be `true`/`false` literals to
  denote inclusive/absent boundaries.

Examples:
```
EMIT STREAM                                            -- mode-only, default trigger
EMIT STREAM AFTER WINDOW CLOSE WITH DELAY 1s AND TIMEOUT 5s
EMIT STREAM PERIODIC 1s REPEAT WITH DELAY 1s AND TIMEOUT 5s
EMIT ON UPDATE WITH BATCH 1s WITH DELAY 1s AND TIMEOUT 5s
EMIT PER EVENT WITH DELAY 1s AND TIMEOUT 5s
EMIT AFTER SESSION CLOSE WITH ONLY MAXSPAN 1h AND TIMEOUT 5s
```

### 5.2 Streaming table functions  🟢

*(src/TableFunctions/ — parsed as ordinary `<function-call>` in the FROM clause; §3.4)*

These table functions appear as the table source in a `FROM` clause. They are registered
table functions (not dedicated parsers), so they follow `<function-call>` syntax but carry
streaming/windowing semantics.

```
<streaming-table-fn> ::=
      table '(' <stream> ')'                                    -- historical / bounded read
    | tumble '(' <stream> [ , <time-col> ] , <interval> [ , <timezone> ] ')'   -- fixed windows
    | hop '(' <stream> [ , <time-col> ] , <hop> , <window> [ , <timezone> ] ')' -- sliding windows
    | session '(' <stream> [ , <time-col> ] , <timeout> [ , <maxspan> ] [ , <boundary> ] ')'
    | dedup '(' <stream> , <column>, ... [ , <interval> ] ')'   -- de-duplication
    | changelog '(' <stream> [ , <key-col>, ... ] [ , <version-col> ] [ , <bool> ] ')'  -- append→changelog
```

- `table(stream)` switches the query into **historical mode** (see §3.5).
- `tumble` / `hop` / `session` produce windowed streams exposing `window_start` / `window_end`;
  they are the basis for windowed aggregations combined with `GROUP BY` and `EMIT`.
- `session(...)` window boundaries may be specified with `ParserSessionBoundaryExpression`
  (see §5.5).
- `changelog(...)` reinterprets an append stream as a changelog keyed by the given columns.

> The exact positional argument lists are validated at table-function binding time, not in the
> parser; treat the argument shapes above as the documented/expected forms.

### 5.3 SUBSCRIBE / UNSUBSCRIBE / RECOVER  🟢

*(src/Parsers/Streaming/ParserSubscribeQuery.cpp)*

```
<subscribe>   ::= SUBSCRIBE TO <select-with-union>     -- sets exec_mode = Subscribe
<unsubscribe> ::= UNSUBSCRIBE TO <string-literal>      -- <string-literal> is the query-id
<recover>     ::= RECOVER FROM <string-literal>        -- <string-literal> is the query-id
```

`SUBSCRIBE TO` wraps a full select-with-union and marks it as a durable subscription;
`UNSUBSCRIBE TO 'query-id'` / `RECOVER FROM 'query-id'` manage it by id.

### 5.4 Materialized view / INTO target  🟢

*(src/Parsers/Streaming/ParserCreateMaterializedViewQuery.cpp)*

```
<create-mv> ::=
    ( CREATE | ATTACH ) [ SCHEDULED ] MATERIALIZED VIEW [ IF NOT EXISTS ] <table-name>
    [ INTO INNER UUID <string-literal> | INTO <table-name> ]     -- optional target (see notes)
    [ '(' <table-properties> ')' ]                               -- explicit column list
    AS <select-with-union>
    [ STORAGE_SETTINGS <setting>, ... ]
    [ TTL <ttl-expr-list> ]
    [ COMMENT <string-literal> ]
```

- The target is **optional for a plain (non-`SCHEDULED`) view**: omit it (implicit inner storage),
  `INTO INNER UUID '<uuid>'` (implicit inner storage by UUID, chiefly used on `ATTACH`), or
  `INTO <table>` (a named stream/table).
- A `SCHEDULED` materialized view **requires** `INTO <table-name>`. `INTO INNER UUID` sets only the
  inner-UUID target (not a table), so the parser throws `UNSUPPORTED` for a scheduled view unless an
  `INTO <table-name>` target is given.
- `STORAGE_SETTINGS` (e.g. `shards=1`) configures the inner/target storage.

### 5.5 Session / window boundary expression  🟢

*(src/Parsers/Streaming/ParserSessionBoundaryExpression.cpp)*

Used inside `session(...)` windowing to define start/end predicates with inclusive/exclusive
bounds:

```
<session-boundary> ::=
      '[' <start-cond> ',' <end-cond> ']'      -- start inclusive, end inclusive
    | '[' <start-cond> ',' <end-cond> ')'      -- start inclusive, end exclusive
    | '(' <start-cond> ',' <end-cond> ']'      -- start exclusive, end inclusive
    | '(' <start-cond> ',' <end-cond> ')'      -- start exclusive, end exclusive
    | <expr>                                   -- falls back to a plain expression
```

Exactly two comma-separated predicates are required inside the brackets; otherwise the parser
falls back to parsing a single ordinary expression.

### 5.6 CREATE STREAM  🟢

`CREATE STREAM` and its stream-type variants (append / external / random / input) are
data-definition statements; their full grammar lives in **§6.1**. The streaming essentials: every
stream implicitly carries `_tp_time datetime64(3, 'UTC')` for event-time semantics, and
`SELECT … FROM <stream>` reads it in streaming mode while `SELECT … FROM table(<stream>)` reads the
historical store (see §3.5).

---

