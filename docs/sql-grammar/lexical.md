[◀ SQL Grammar Reference index](index.md) · **Lexical grammar**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 1. Lexical grammar

*(src/Parsers/Lexer.cpp)*

The lexer produces a flat token stream; parsers consume significant tokens (whitespace and
comments are skipped). Keyword recognition is **case-insensitive** and happens in the parsers
(`ParserKeyword`), not the lexer — the lexer emits a `BareWord` for any identifier-like run.

### 1.1 Tokens

```
<token> ::=
      Whitespace | Comment
    | Number | StringLiteral | QuotedIdentifier | BareWord | HereDoc
    | <punctuation> | <operator>
```

### 1.2 Identifiers

```
<identifier> ::=
      <bare-word>                        -- unquoted, ASCII word chars + '$'
    | '`' { any-char } '`'               -- back-quoted
    | '"' { any-char } '"'               -- double-quoted
```

- A **bare word** is a run of `isWordCharASCII` characters (letters, digits, `_`) and `$`,
  not starting with a digit. A run that starts with a digit but contains word chars
  (e.g. `1abc`) is tokenized as a `BareWord` only if entirely word-chars/`$`; otherwise it is
  an `ErrorWrongNumber`.
- Back-quoted and double-quoted identifiers may contain any character; the quote char is
  escaped by doubling it (`` `a``b` ``) or by backslash. Both map to `QuotedIdentifier`.
- `<compound-identifier>` is `<identifier> { '.' <identifier> }` used for `db.table.column`.

### 1.3 Literals

```
<string-literal>  ::= '\'' { any-char | '\'\'' | '\' any-char } '\''   -- single-quoted
<number-literal>  ::= [ '0x' | '0X' | '0b' | '0B' ] digits [ '.' digits ] [ ('e'|'E'|'p'|'P') [ '+'|'-' ] digits ]
<heredoc>         ::= '$' tag '$' { any-char } '$' tag '$'
```

- Numbers may be hex (`0x…`), binary (`0b…`), decimal, with optional fraction and exponent
  (`e`/`E`, or `p`/`P` for hex). Digit separators are permitted between digits.
- Strings use single quotes; a quote is escaped by doubling (`''`) or by backslash (`\'`).
- Double- and back-quoted runs are **identifiers**, not strings.
- `NULL`, `TRUE`, `FALSE` are parsed as literals/keywords by the expression parser, not the lexer.

### 1.4 Comments

```
<comment> ::=
      '--' { any-char-except-newline }
    | '//' { any-char-except-newline }
    | '/*' { any-char | nested-comment } '*/'    -- nesting supported
```

### 1.5 Operators and punctuation (token level)

```
( ) [ ] { }   , ;   .   :  ::
+ - * / %   =  ==  !=  <>  <  >  <=  >=   ->   ||   ^   ?   @  @@   \G
```

- `->` is `Arrow` (lambda). `||` is `Concatenation`. `::` is `DoubleColon` (cast).
- `<>` and `!=` both lex to `NotEquals`; `==` and `=` both to `Equals`.
- `\G` (`VerticalDelimiter`) is a client-side vertical output delimiter.
- A lone `!` or `|` is a lexer error (they only occur in `!=` / `||`).

---

