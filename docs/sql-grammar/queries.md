[◀ SQL Grammar Reference index](index.md) · **Queries (SELECT)**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 3. SELECT queries

### 3.1 SELECT with UNION

*(src/Parsers/ParserSelectWithUnionQuery.cpp)*

```
<select-with-union> ::=
    <select-subquery> { ( UNION [ ALL | DISTINCT ] | EXCEPT [ ALL | DISTINCT ] | INTERSECT [ ALL | DISTINCT ] ) <select-subquery> }

<select-subquery> ::=
      <select>
    | '(' <select-with-union> ')'
```

Mixed union modes are preserved (not flattened) because flattening could change semantics.

### 3.2 SELECT clause order

*(src/Parsers/ParserSelectQuery.cpp — `parseImpl`)*

Clauses are parsed in exactly this order (each optional unless noted). This is the
authoritative ordering, verified against `parseImpl`:

```
<select> ::=
    [ WITH <cte-list> ]
    SELECT [ ALL | DISTINCT [ ON '(' <expr>, ... ')' ] ] [ TOP <number> [ WITH TIES ] ] <select-expr-list>
    [ FROM <tables> ]
    [ PREWHERE <expr> ]
    [ WHERE <expr> ]
    [ PARTITION BY <expr>, ... ]                🟢   -- mutually exclusive with SHUFFLE BY
    [ SHUFFLE BY <expr>, ... ]                  🟢
    [ GROUP BY [ ROLLUP | CUBE | GROUPING SETS ] <group-expr> ]
    [ WITH ( ROLLUP | CUBE | GROUPING SETS | TOTALS ) ]
    [ WITH TOTALS ]
    [ HAVING <expr> ]
    [ WINDOW <window-def>, ... ]
    [ ORDER BY <order-expr-list> [ INTERPOLATE [ '(' <interp-list> ')' ] ] ]
    [ <limit-clause> ]
    [ <emit> ]                                 🟢   -- EMIT clause, see §5.1
    [ SETTINGS <setting>, ... ]
```

Notes:
- 🟢 `PARTITION BY` / `SHUFFLE BY` sit between `WHERE` and `GROUP BY`; supplying both raises
  a syntax error.
- 🟢 The `EMIT` clause is placed **after `LIMIT` and before `SETTINGS`** (verified: `s_emit`
  is parsed at the position after the second `LIMIT` handling, immediately preceding
  `SETTINGS`). It is delegated to `ParserEmitQuery` in "only-internals" mode (no leading
  `EMIT` keyword re-consumed).
- `TOP n` is equivalent to `LIMIT n`; using both raises an error. `TOP` may take `WITH TIES`.
- `INTERPOLATE` is only parsed when some `ORDER BY` element uses `WITH FILL`.
- The trailing `SETTINGS <setting>, ...` clause accepts any session/query setting — the full
  catalogue (incl. Proton streaming settings like `query_mode`, `seek_to`, `checkpoint_interval`)
  is in [query-settings.md](query-settings.md).

```
<cte-list>    ::= <cte>, ...                                  (src/Parsers/ParserWithElement.cpp)
<cte>         ::= <expr> AS <identifier>
                | <identifier> AS '(' <select-with-union> ')'
```

### 3.3 LIMIT clause

```
<limit-clause> ::=
      LIMIT <expr> [ ',' <expr> ] [ WITH TIES ]
    | LIMIT <expr> OFFSET <expr>
    | LIMIT <expr> [ ',' <expr> ] BY <expr>, ...            -- LIMIT BY
    | OFFSET <expr> [ ROW | ROWS ]
        [ FETCH ( FIRST | NEXT ) <expr> ( ROW | ROWS ) ( ONLY | WITH TIES ) ]
```

- `LIMIT a, b` means offset `a`, length `b`. `LIMIT n BY expr` limits per group.
- `WITH TIES` requires `ORDER BY`; it is rejected alongside `LIMIT BY` / `DISTINCT ON`.
- `OFFSET … FETCH …` (SQL-standard form) requires `ORDER BY`.
- `DISTINCT ON (expr)` is rewritten internally to `LIMIT 1 BY expr`.

### 3.4 FROM, tables and JOINs

*(src/Parsers/ParserTablesInSelectQuery.cpp)*

```
<tables> ::= <table-primary> { <join> | <array-join> | ',' <table-primary> }

<table-primary> ::=
    ( <subquery> | <table-function> | <compound-identifier> ) [ [ AS ] <alias> ]
    [ FINAL ]
    [ SAMPLE <ratio> [ OFFSET <ratio> ] ]

<join> ::=
    [ GLOBAL | LOCAL ]
    [ <join-strictness> ]
    [ INNER | LEFT [ OUTER ] | RIGHT [ OUTER ] | FULL [ OUTER ] | CROSS ]
    [ <join-strictness> ]
    JOIN <table-primary>
    ( ON <expr> | USING [ '(' ] <expr>, ... [ ')' ] )

<join-strictness> ::= ANY | ALL | ASOF | SEMI | ANTI | ONLY | LATEST   -- LATEST is 🟢

<array-join> ::= [ LEFT | INNER ] ARRAY JOIN <expr>, ...
```

- 🟢 `LATEST` join: a stream "latest" join, treated internally like an `ANY` join
  (`is_latest_alias`). Proton extension.
- `SEMI`/`ANTI` require `LEFT` or `RIGHT`. `ANY`/`ALL` are illegal on `CROSS`.
- `ON` uses a full boolean expression; `USING` uses a column list, optionally parenthesized.
- Aliases may be written **without** `AS` (Proton relaxation for 3rd-party SQL tools).

### 3.5 The two query modes 🟢

This is central to Proton semantics *(src/Parsers/ParserTablesInSelectQuery.cpp;
src/TableFunctions/)*:

```
SELECT ... FROM my_stream            -- STREAMING (unbounded, runs continuously)
SELECT ... FROM table(my_stream)     -- HISTORICAL (bounded, one-shot over stored data)
```

`table(...)` is a table function (see §5.2) that reads the stream's historical/bounded data.
Under historical mode (`query_mode = 'table'`) the query terminates; under streaming mode it
emits results continuously governed by the `EMIT` clause (§5.1).

---

