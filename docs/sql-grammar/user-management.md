[◀ SQL Grammar Reference index](index.md) · **User management & access control**

> Notation: `[ ]` optional · `{ }` zero-or-more · `x | y` alternation · `<rule>` non-terminal ·
> `🟢` Proton extension. Full legend, statement dispatch, and coverage note in
> [index.md](index.md). Generated from **v3.3.1-rc.16** by the `sql-grammar-doc` skill.

---

## 7.7 Access control

Access-control statements are **inherited from ClickHouse** (parsers under `src/Parsers/Access/`).
They are *not* Proton streaming extensions, so none carry a 🟢. The only Proton divergence is
that `ON CLUSTER` is universally disabled — every `parseOnCluster` helper is stubbed to return
`false` (`/// proton:` fenced), so no access statement accepts an `ON CLUSTER` clause even though
the surrounding ClickHouse grammar would.

Two sub-grammars are shared by most statements below and are **compressed** here (referenced but
not fully expanded — the leaf forms are self-describing):

```
<roles-or-users-set> ::=                                  (src/Parsers/Access/ParserRolesOrUsersSet.cpp)
      NONE | ALL | CURRENT_USER
    | <name>, ...
    | ALL EXCEPT <name>, ...
    | [ ID '(' <string-literal> ')' ]                     -- id-mode, used for ATTACH
   -- which of {roles, users, ALL, ANY, CURRENT_USER} are legal is fixed per call site

<settings-profile-elements> ::=                           (src/Parsers/Access/ParserSettingsProfileElement.cpp)
      NONE
    | <element>, ...
<element> ::=
      [ INHERIT ] PROFILE <name>
    | <setting> [ '=' <value> ] [ MIN <value> ] [ MAX <value> ]
                [ READONLY | CONST | WRITABLE | CHANGEABLE_IN_READONLY ]
```

### 7.7.1 CREATE / ALTER USER

*(src/Parsers/Access/ParserCreateUserQuery.cpp)*

```
<create-user> ::=
    ( CREATE | ALTER | ATTACH ) USER
    [ IF EXISTS ]                                          -- ALTER only
    [ IF NOT EXISTS | OR REPLACE ]                         -- CREATE only
    <user-name-with-host>, ...
    { <user-option> }

<user-option> ::=
      <authentication>
    | [ ADD | DROP ] HOST <host-spec>, ...                 -- ADD/DROP only under ALTER
    | DEFAULT ROLE <roles-or-users-set>
    | DEFAULT DATABASE ( <name> | NONE )
    | GRANTEES <roles-or-users-set>
    | SETTINGS <settings-profile-elements>
    | RENAME TO <user-name>                                -- ALTER, single target only
```

The authentication and host sub-grammars are **summarized** (both are keyword-driven option
loops, fully enumerated in the parser):

```
<authentication> ::=                                       -- summarized
      NOT IDENTIFIED
    | IDENTIFIED [ WITH <auth-type> ] BY <string-literal>  -- <auth-type> from AuthenticationTypeInfo
    | IDENTIFIED WITH ( SHA256_HASH | DOUBLE_SHA1_HASH ) BY <string-literal>
    | IDENTIFIED WITH LDAP SERVER <string-literal>
    | IDENTIFIED WITH KERBEROS [ REALM <string-literal> ]

<host-spec> ::=                                            -- summarized
      ANY | LOCAL | NONE
    | NAME <string-literal>, ... | REGEXP <string-literal>, ...
    | IP <string-literal>, ...  | LIKE <string-literal>, ...
```

- Options are parsed in a `while(true)` loop, so they may appear in any order; each is accepted
  at most once (except `HOST`/`ADD HOST`/`DROP HOST`, which accumulate).
- When no explicit `HOST` is given on `CREATE`, a host pattern is inferred from the `name@host`
  form of the user name.

### 7.7.2 CREATE / ALTER ROLE

*(src/Parsers/Access/ParserCreateRoleQuery.cpp)*

```
<create-role> ::=
    ( CREATE | ALTER | ATTACH ) ROLE
    [ IF EXISTS ] [ IF NOT EXISTS | OR REPLACE ]
    <name>, ...
    { SETTINGS <settings-profile-elements> | RENAME TO <name> }   -- RENAME: ALTER, single target
```

### 7.7.3 CREATE / ALTER SETTINGS PROFILE

*(src/Parsers/Access/ParserCreateSettingsProfileQuery.cpp)*

```
<create-settings-profile> ::=
    ( CREATE | ALTER | ATTACH ) ( SETTINGS PROFILE | PROFILE )
    [ IF EXISTS ] [ IF NOT EXISTS | OR REPLACE ]
    <name>, ...
    { SETTINGS <settings-profile-elements> | RENAME TO <name> }
    [ TO <roles-or-users-set> ]
```

`SETTINGS PROFILE` and `PROFILE` are interchangeable keywords. Here `<settings-profile-elements>`
is parsed with the `INHERIT` keyword enabled (see the shared sub-grammar).

### 7.7.4 CREATE / ALTER QUOTA

*(src/Parsers/Access/ParserCreateQuotaQuery.cpp)*

```
<create-quota> ::=
    ( CREATE | ALTER | ATTACH ) QUOTA
    [ IF EXISTS ] [ IF NOT EXISTS | OR REPLACE ]
    <name>, ...
    [ RENAME TO <name> ]                                   -- ALTER, single target
    [ <key-type> ]
    { <interval-with-limits> }
    [ TO <roles-or-users-set> ]

<key-type> ::= NOT KEYED | ( KEY BY | KEYED BY ) <key>, ...   -- <key> e.g. user_name, ip_address, client_key

<interval-with-limits> ::=
    FOR [ RANDOMIZED ] [ INTERVAL ] <number> <interval-unit>
    ( NO LIMITS | TRACKING ONLY | <limit>, ... )

<limit> ::= [ MAX ] <quota-type> ( MAX | '=' ) <number>    -- <quota-type> e.g. queries, errors, result_rows, read_bytes
```

### 7.7.5 CREATE / ALTER ROW POLICY

*(src/Parsers/Access/ParserCreateRowPolicyQuery.cpp)*

```
<create-row-policy> ::=
    ( CREATE | ALTER | ATTACH ) ( ROW POLICY | POLICY )
    [ IF EXISTS ] [ IF NOT EXISTS | OR REPLACE ]
    <row-policy-name>, ...                                 -- name ON [db.]table, one or more
    [ RENAME TO <name> ]                                   -- ALTER, single target
    [ AS ( PERMISSIVE | RESTRICTIVE ) ]
    { <for-clause> }
    [ TO <roles-or-users-set> ]

<for-clause> ::=
    [ FOR <command>, ... ]                                 -- <command> = SELECT (default = ALL)
    ( USING <filter> | WITH CHECK <filter> | USING <filter> WITH CHECK <filter> )

<filter> ::= NONE | <expr>
```

`<row-policy-name>` is `<short-name> ON [<db>.]<table>` (parsed by `ParserRowPolicyName.cpp`,
summarized here). At least one of `USING` / `WITH CHECK` is required per `FOR` clause.

### 7.7.6 DROP (access entity)

*(src/Parsers/Access/ParserDropAccessEntityQuery.cpp)*

```
<drop-access-entity> ::=
    DROP <entity-type> [ IF EXISTS ] <target>

<entity-type> ::= USER | ROLE | ROW POLICY | POLICY | QUOTA | SETTINGS PROFILE | PROFILE
<target>      ::= <user-name>, ...          -- USER / ROLE
                | <row-policy-name>, ...     -- ROW POLICY
                | <name>, ...                -- QUOTA / SETTINGS PROFILE
```

Entity-type keywords (and their aliases) come from `AccessEntityTypeInfo`; the target grammar is
selected by the parsed type.

### 7.7.7 GRANT / REVOKE

*(src/Parsers/Access/ParserGrantQuery.cpp)*

```
<grant> ::=
    [ ATTACH ]
    ( GRANT <grant-body> TO <roles-or-users-set>
          [ WITH GRANT OPTION | WITH ADMIN OPTION ] [ WITH REPLACE OPTION ]
    | REVOKE [ GRANT OPTION FOR | ADMIN OPTION FOR ] <grant-body> FROM <roles-or-users-set> )

<grant-body> ::=
      <privilege-element>, ...                             -- access rights
    | <role-name>, ...                                     -- role grant

<privilege-element> ::= <access-type> [ '(' <column>, ... ')' ] { ',' ... } ON <object>

<object> ::= ( <database> | '*' ) '.' ( <table> | '*' ) | '*' '.' '*'
```

- `<access-type>` is a free run of bare words (e.g. `SELECT`, `INSERT`, `CREATE STREAM`,
  `ALTER UPDATE`) resolved against `AccessFlags` — **summarized**, not enumerated here; the
  parser accepts any word run that is not `ON`/`TO`/`FROM`.
- A statement grants **either** privileges **or** roles, not both: `GRANT OPTION` applies only to
  privileges, `ADMIN OPTION` only to roles (enforced with a syntax error).
- 🟢-adjacent note: Proton phrases the "cannot be granted" diagnostic in terms of the *stream*
  level rather than the *table* level, but the grammar itself is unchanged.

### 7.7.8 SET ROLE / SET DEFAULT ROLE

*(src/Parsers/Access/ParserSetRoleQuery.cpp)*

```
<set-role> ::=
      SET ROLE DEFAULT
    | SET ROLE <roles-or-users-set>
    | SET DEFAULT ROLE <roles-or-users-set> TO <users-set>
```

For `SET ROLE` / `SET DEFAULT ROLE`, the role set is roles-only; the `TO` target of
`SET DEFAULT ROLE` is users-only (`CURRENT_USER` allowed).

### 7.7.9 SHOW GRANTS / PRIVILEGES / ACCESS

```
<show-grants> ::= SHOW GRANTS [ FOR <roles-or-users-set> ]     (src/Parsers/Access/ParserShowGrantsQuery.cpp)
<show-privileges> ::= SHOW PRIVILEGES                          (src/Parsers/Access/ParserShowPrivilegesQuery.cpp)
<show-access> ::= SHOW ACCESS                                  (src/Parsers/Access/ParserShowAccessQuery.h)
```

`SHOW GRANTS` with no `FOR` defaults to the current user.

### 7.7.10 SHOW (access entities)

*(src/Parsers/Access/ParserShowAccessEntitiesQuery.cpp)*

```
<show-access-entities> ::=
    SHOW ( <plural-entity-type>
         | CURRENT ROLES | ENABLED ROLES
         | CURRENT QUOTA | QUOTA )
    [ <row-policy-scope> ]                                 -- ROW POLICIES only

<plural-entity-type> ::= USERS | ROLES | ROW POLICIES | POLICIES | QUOTAS | SETTINGS PROFILES | PROFILES
<row-policy-scope>   ::= ON [ <db> '.' ] <table> | <short-name>
```

### 7.7.11 SHOW CREATE (access entity)

*(src/Parsers/Access/ParserShowCreateAccessEntityQuery.cpp)*

```
<show-create-access-entity> ::=
    SHOW CREATE <entity-type-or-plural> [ <target> ]

-- <target> depends on the (possibly plural) entity type:
--   USER            :  CURRENT_USER | <user-name>, ...   (bare / singular defaults to CURRENT_USER)
--   ROLE            :  <role-name>, ...
--   ROW POLICY      :  <row-policy-name> | ON [db.]table | <short-name>
--   SETTINGS PROFILE:  <name>, ...
--   QUOTA           :  <name>, ...                        (bare singular defaults to current quota)
-- a plural type keyword (USERS, ROLES, ...) with no target means "all".
```

---

