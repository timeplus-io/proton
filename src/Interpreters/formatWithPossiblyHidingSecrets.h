#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{
class IAST;

struct SecretHidingFormatSettings
{
    /// We can't store `const Context&` as there's a dangerous usage `{.ctx = *getContext()}`
    /// which is UB in case getContext()'s return ptr is the only one holding the object.
    const ContextPtr & ctx;
    const IAST & query;
    size_t max_length = 0;
    bool one_line = true;
};

/// Whether this user may see plaintext secrets in `SHOW` and `SELECT` output. All three have to allow it:
///  - the `display_secrets_in_show_and_select` server setting (off in the default configuration),
///  - the `format_display_secrets_in_show_and_select` format setting (per query),
///  - the `displaySecretsInShowAndSelect` privilege.
///
/// It never affects the query log, the server log or any other log: those go through
/// `IAST::formatForLogging()`, which always hides secrets.
bool canDisplaySecrets(const ContextPtr & context);

/// Formats a query for the output of `SHOW CREATE` (and for anything else that may reveal a secret),
/// hiding the secret values unless `canDisplaySecrets()` allows them.
String format(const SecretHidingFormatSettings & settings);
}
