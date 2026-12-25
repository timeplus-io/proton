# Timeplus Proton — SQL Grammar Reference

> Generated from **v3.3.1-rc.16** (commit `8e6a2bdb12`) by the `sql-grammar-doc` skill.
> Derived from the hand-written recursive-descent parsers in `src/Parsers/`. Proton has no
> formal grammar file — this reference reconstructs the grammar from parser control flow,
> verified against `parseImpl`. It is **not** stock ClickHouse: 🟢 marks Proton extensions.

This reference is split into focused parts so readers (and AI agents) can load only what they
need. This index holds the shared **notation**, the top-level **statement dispatch overview**,
and the **coverage note**; each part is a self-contained file.

## Contents

| Part | File | Covers |
|------|------|--------|
| §1 Lexical grammar | [lexical.md](lexical.md) | Tokens, identifiers, quoting, literals, comments, operators |
| §3 Queries (SELECT) | [queries.md](queries.md) | `SELECT`, `UNION`, clause order, `FROM`/`JOIN`, `LIMIT`, streaming vs historical modes 🟢 |
| §4 Expressions | [expressions.md](expressions.md) | Operator precedence, elements, `CASE`, `INTERVAL`, JSON path 🟢 |
| §5 Streaming extensions 🟢 | [streaming.md](streaming.md) | `EMIT`, streaming table functions, `SUBSCRIBE`/`UNSUBSCRIBE`/`RECOVER`, MV / `INTO`, session boundaries |
| §6 Data definition (DDL) | [ddl.md](ddl.md) | `CREATE STREAM`/`VIEW`/`DATABASE`/`DICTIONARY`, declarations, TTL, `ALTER`, `DROP`/`RENAME`/`OPTIMIZE`/`CHECK` |
| Storage engines 🟢 | [engines.md](engines.md) | All engines; **External Stream** in depth (18 types + settings), External Table, data formats & schema |
| §7.1–7.6 DML & system | [dml-and-system.md](dml-and-system.md) | `INSERT`, `SYSTEM` (Proton verbs 🟢), `SHOW`/`DESCRIBE`, `KILL`/`WATCH`, `SET`/`USE`/transactions, `BACKUP`/`RESTORE` |
| §7.7 User management | [user-management.md](user-management.md) | `CREATE USER`/`ROLE`/`ROW POLICY`/`QUOTA`/`SETTINGS PROFILE`, `GRANT`/`REVOKE`, `SHOW GRANTS`/`PRIVILEGES`/`ACCESS` |
| §7.8 Admin objects 🟢 | [admin-objects.md](admin-objects.md) | `ALERT`, `TASK`, `DISK`, `STORAGE POLICY`, `FORMAT SCHEMA`, `FUNCTION`/UDF, `NAMED COLLECTION` |
| §8 Data types | [data-types.md](data-types.md) | Type grammar, full catalog of all 60 canonical types, and every alias (SQL/MySQL + ClickHouse) |
| Functions — overview | [functions.md](functions.md) | The function system (scalar / aggregate / table registries, combinators, UDFs) + links to catalogs |
| Functions — scalar | [functions-scalar.md](functions-scalar.md) | 1062 regular functions grouped by category, with aliases |
| Functions — aggregate | [functions-aggregate.md](functions-aggregate.md) | 156 aggregates by category + 16 combinators |
| Functions — table 🟢 | [functions-table.md](functions-table.md) | `table`/`tumble`/`hop`/`session`/`dedup`/`changelog` (+`rowify`/`python`/…) detailed inline; inherited ones linked |
| Query settings | [query-settings.md](query-settings.md) | All 1007 session/query settings (SET / SETTINGS clause) with type, default, description; 114 Proton streaming settings 🟢 detailed |

> Section numbers (§1–§9) are stable across the split — cross-references like "see §6.1" resolve
> to the correspondingly-numbered part above. §0 (notation), §2 (dispatch), and §9 (coverage) live
> in this index.

---

## 0. Notation

| Symbol | Meaning |
|--------|---------|
| `UPPERCASE` | Terminal keyword, case-insensitive in SQL (e.g. `SELECT`, `EMIT`) |
| `'x'` | Literal token / punctuation |
| `<rule>` | Non-terminal (defined elsewhere in this document) |
| `[ x ]` | Optional — zero or one |
| `{ x }` | Repetition — zero or more |
| `x \| y` | Alternation — one of |
| `( x )` | Grouping |
| `x, ...` | Comma-separated list of one or more `x` |
| 🟢 | Proton streaming extension (not stock ClickHouse) |

Rules are written as:

```
<rule-name> ::=
      production one
    | production two
```

Each rule carries a source anchor such as *(src/Parsers/ParserSelectQuery.cpp)*.

**Leaf non-terminals** used throughout without a dedicated `::=` are self-describing
placeholders: `<expr>` (any expression, §4), `<identifier>` / `<compound-identifier>` (§1.2),
`<literal>` / `<string-literal>` / `<number>` (§1.3), `<data-type>` (§8), `<interval>` (§4.3),
`<subquery>` = `'(' <select-with-union> ')'`, and `<alias>`, `<stream>`, `<table-name>`,
`<column>`, `<setting>`, `<storage>`, `<time-col>`, `<timezone>`, and similar single-token
argument names whose meaning is given by their name and surrounding prose.

---


## 2. Statement overview

Top-level dispatch is two-tiered. `ParserQuery` *(src/Parsers/ParserQuery.cpp)* first tries
`ParserQueryWithOutput`, then a fixed ordered list of other statements. **First match wins** —
order is significant where prefixes overlap.

### 2.1 `ParserQueryWithOutput` — statements that can carry an output tail

*(src/Parsers/ParserQueryWithOutput.cpp)*

Tried in order: `EXPLAIN`, **`SELECT`**, 🟢`SUBSCRIBE`, 🟢`UNSUBSCRIBE`, 🟢`RECOVER`,
`SHOW CREATE …` (access entity / format schema / 🟢alert / 🟢function / 🟢task / 🟢disk),
`SHOW FUNCTIONS`, `SHOW DISKS`, `SHOW STORAGE POLICIES`, `SHOW TABLES|STREAMS|DATABASES|…`,
`table(...)` properties, `DESCRIBE CACHE`, `DESCRIBE`/`DESC`, `SHOW PROCESSLIST`,
`CREATE`, `ALTER`, `RENAME`, `DROP`, `DROP EXTERNAL TABLE`, `CHECK`, `KILL`, `OPTIMIZE`,
`WATCH`, `SHOW FORMAT SCHEMAS`, 🟢`SHOW ALERTS`, 🟢`SHOW TASKS`, `SHOW ACCESS`,
`SHOW … (access entities)`, `SHOW GRANTS`, `SHOW PRIVILEGES`.

After the query, an optional output tail:

```
<output-tail> ::= [ INTO OUTFILE <string-literal> [ COMPRESSION <string-literal> ] ]
                  [ FORMAT <identifier> ] [ SETTINGS <setting>, ... ]
```

> `FORMAT` and `SETTINGS` may appear in **either order** — the parser accepts up to one of each,
> e.g. `SELECT ... FORMAT TSV SETTINGS max_block_size=1000` or `SELECT ... SETTINGS ... FORMAT TSV`.

### 2.2 `ParserQuery` — remaining top-level statements

Tried after `ParserQueryWithOutput`, in order:

`INSERT`, `USE`, `SET ROLE`, `SET`, `SYSTEM`, `CREATE USER|ROLE|QUOTA|ROW POLICY|SETTINGS PROFILE`,
`CREATE FUNCTION`, 🟢`CREATE/DROP FORMAT SCHEMA`, 🟢`CREATE/DROP DISK`,
🟢`CREATE/DROP STORAGE POLICY`, 🟢`CREATE/DROP ALERT`, 🟢`CREATE/DROP TASK`, `DROP FUNCTION`,
`CREATE/DROP/ALTER NAMED COLLECTION`, `DROP` (access entity), `GRANT`/`REVOKE`,
`EXTERNAL DDL FROM`, transaction control (`BEGIN TRANSACTION`/`COMMIT`/`ROLLBACK`),
`DELETE`, `BACKUP`/`RESTORE`.

> Every statement family is expanded below: **SELECT** (§3), **expressions** (§4),
> **streaming extensions** (§5), **data definition** (§6), **DML / session / system, access
> control, and Proton admin objects** (§7), and **data types** (§8). See §9 for the coverage note.

---


## 9. Coverage notes

**Scope:** **full** — every top-level statement family in the `ParserQuery` /
`ParserQueryWithOutput` dispatch is documented, plus the lexical, expression, and data-type
grammars. This document was generated by the `sql-grammar-doc` skill and verified against the
parsers' `parseImpl` (not just their `///` comments).

**Covered:**
- **Lexical** (§1): tokens, identifiers, quoting, string/number/date literals, comments, operators.
- **Statements** (§2): full top-level dispatch order for `ParserQuery` and `ParserQueryWithOutput`.
- **SELECT** (§3): UNION, clause order, FROM/JOIN, LIMIT family, and the two query modes 🟢.
- **Expressions** (§4): operator precedence 1–14, elements, `INTERVAL`, JSON path 🟢.
- **Streaming extensions** (§5) 🟢: `EMIT`, streaming table functions, `SUBSCRIBE`/`UNSUBSCRIBE`/
  `RECOVER`, materialized view / `INTO`, session/window boundaries.
- **Data definition** (§6): `CREATE STREAM` (all stream types 🟢) + storage clause, column/index/
  constraint/TTL declarations, `<window-def>`, `CREATE VIEW`/`DATABASE`/`DICTIONARY`,
  `ALTER` (column / index-constraint / table-property / mutation / partition families),
  `DROP`/`DETACH`/`TRUNCATE`/`RENAME`/`OPTIMIZE`/`CHECK`/`EXISTS`.
- **Other statements** (§7): `INSERT`, `SYSTEM` (Proton streaming/runtime verbs 🟢 tagged),
  `SHOW`/`DESCRIBE`, `KILL`/`WATCH`, `SET`/`USE`/transaction control, `BACKUP`/`RESTORE`,
  access control (`USER`/`ROLE`/`ROW POLICY`/`QUOTA`/`SETTINGS PROFILE`, `GRANT`/`REVOKE`,
  `SHOW GRANTS`/`PRIVILEGES`/`ACCESS`), and Proton admin objects 🟢 (`ALERT`, `TASK`, `DISK`,
  `STORAGE POLICY`, `FORMAT SCHEMA`, `FUNCTION`/UDF, `NAMED COLLECTION`).
- **Data types** (§8).

**Intentionally summarized (noted inline where they occur):** keyword-driven option loops whose
full enumeration adds little for a reader — e.g. `ALTER` partition destinations and rare
`DROP DETACHED PART` forms, `CREATE DICTIONARY` `SOURCE`/`LAYOUT`/`LIFETIME` inner argument sets,
GRANT `<access-type>` (resolved against `AccessFlags`, not a fixed keyword list), and the access
`<authentication>` / `<host-spec>` / `<settings-profile-elements>` sub-grammars. These are shown
as named leaf non-terminals with a source anchor so the exact parser is one hop away.

**Parser-disabled branches (documented as notes, not productions):** `PROJECTION` declarations,
column `FIRST`/`AFTER` positioning, `EXCHANGE TABLES` / `RENAME DATABASE`, and every `ON CLUSTER`
clause are stubbed out under `/// proton:` fences in this build.

**Non-syntax semantics** (validated after parsing, not in the grammar): streaming table-function
positional-argument validity, and the implicit `_tp_time datetime64(3, 'UTC')` column every stream
carries.

**Regenerating:** `git checkout <tag>` → run the `sql-grammar-doc` skill. Source-path anchors on
every production make cross-release diffs of this file meaningful as a grammar changelog.
