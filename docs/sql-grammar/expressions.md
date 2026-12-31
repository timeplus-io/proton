[◀ SQL Grammar Reference index](index.md) · **Expressions & operators**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 4. Expressions

*(src/Parsers/ExpressionListParsers.cpp, src/Parsers/ExpressionElementParsers.cpp)*

Modern Proton uses a Pratt-style operator-precedence engine (`ParserExpressionImpl`) driven by
an operators table. The table below lists priorities from the `operators_table`
(higher priority binds **tighter**; loosest at top). Verified against
`ExpressionListParsers.cpp` `operators_table` / `unary_operators_table`.

### 4.1 Operator precedence ladder (loosest → tightest)

| Priority | Operators | Function |
|---------:|-----------|----------|
| 1  | `->` | lambda |
| 2–3 | `? :` | ternary `if` |
| 3  | `OR` | `or` |
| 4  | `AND` | `and` |
| 5  | `NOT` (unary prefix) | `not` |
| 6  | `IS NULL`, `IS NOT NULL`, `IS NOT DISTINCT FROM` | null / identity tests |
| 7  | `BETWEEN`, `NOT BETWEEN` | range (paired with `AND`) |
| 9  | `=` `==` `!=` `<>` `<=>` `<` `>` `<=` `>=`, `LIKE`, `ILIKE`, `NOT LIKE`, `NOT ILIKE`, `REGEXP`, `IN`, `NOT IN`, `GLOBAL IN`, `GLOBAL NOT IN` | comparison / membership |
| 10 | `\|\|` | `concat` |
| 11 | `+` `-` (binary) | `plus` / `minus` |
| 12 | `*` `/` `%`, `MOD`, `DIV` | multiplicative |
| 13 | `-` (unary prefix) | `negate` |
| 14 | `.` (tuple element), `[ ]` (array element), `::` (cast), `:` (JSON value 🟢) | member / index / cast access |

> Priority numbers are the raw values from `operators_table` / `unary_operators_table` in
> `ExpressionListParsers.cpp`; they are intentionally **non-contiguous** (there is no level 8, and
> ternary `:` and `OR` both sit at level 3). Higher number = binds tighter.

### 4.2 Expression elements

```
<expr-element> ::=
      <literal>                                  -- number, string, NULL, TRUE, FALSE, array [..], tuple (..), map {..}
    | <identifier> | <compound-identifier> | '*' | <qualified> '.' '*'
    | <function-call>
    | <case-expr>
    | <interval>
    | <cast-expr>
    | <lambda>
    | <subquery>                                 -- '(' <select-with-union> ')'
    | '(' <expr> ')'
    | <expr> '[' <expr> ']'                      -- array/map subscript
```

```
<function-call> ::= <identifier> '(' [ DISTINCT ] [ <expr>, ... ] ')' [ '(' <expr>, ... ')' ]
                                                 -- second paren list = parametric aggregate
                    [ OVER ( <window-name> | '(' <window-def> ')' ) ]    -- window function

<case-expr> ::= CASE [ <expr> ] { WHEN <expr> THEN <expr> } [ ELSE <expr> ] END
                                                 (src/Parsers/ParserCase.cpp)

<lambda>    ::= ( <identifier> | '(' <identifier>, ... ')' ) '->' <expr>

<cast-expr> ::= CAST '(' <expr> AS <data-type> ')' | <expr> '::' <data-type>
```

### 4.3 INTERVAL

```
<interval> ::= INTERVAL <expr> <interval-unit>
<interval-unit> ::= SECOND | MINUTE | HOUR | DAY | WEEK | MONTH | QUARTER | YEAR | ...
```

Proton also accepts a shorthand alias form (e.g. `1s`, `5m`, `1h`) via
`ParserIntervalAliasExpression` 🟢 *(src/Parsers/Streaming/ParserIntervalAliasExpression.cpp)*,
which is what the `EMIT` and windowing clauses use for `<interval>`.

### 4.4 JSON path access 🟢

*(src/Parsers/Streaming/ParserJsonElementExpression.cpp)*

```
<json-access> ::= <expr> ':' <json-path>
```

`raw:a.b.c` extracts a JSON path; internally `` `a.b`.c `` is normalized to `$.`a.b`.`c``.
Binds at priority 14 (same tightness as member access).

---

