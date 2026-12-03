#pragma once

#include <Common/HiddenSecret.h>
#include <Common/SettingsChanges.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>

#include <base/types.h>
#include <Core/Field.h>

#include <algorithm>
#include <optional>
#include <string_view>
#include <unordered_set>

namespace DB
{

/// The settings whose value is a credential.
///
/// A `SETTINGS` clause is formatted through `ASTSetQuery`, whose names are plain strings: the parser
/// cannot ask the engine that owns the setting, so the knowledge lives here, in one place that the
/// parser library can reach. Every sink that prints a setting value asks this file, so a value that is
/// hidden in `SHOW CREATE` is hidden in `system.tables` too.
///
/// Note the names are matched exactly, not by substring: `token` is a Splunk HEC credential while
/// `token_type` (the very next declaration) is just "Splunk" or "Bearer".
namespace SecretSetting
{

/// The whole value is a credential: nothing in it is worth keeping.
inline const std::unordered_set<std::string_view> & wholeValueNames()
{
    static const std::unordered_set<std::string_view> names = {
        /// Kafka / NATS / external tables.
        "password",
        /// Kafka client properties, e.g. `sasl.jaas.config=... password="..."`.
        "properties",
        /// Splunk HEC / Splunk S2S / NATS tokens.
        "token",
        "tokens",
        /// Kafka, Iceberg and the S3 external table.
        "access_key_id",
        "secret_access_key",
        "session_token",
        /// Pulsar mTLS private key and JWT; NATS JWT and NKey seed.
        "client_key",
        "jwt",
        "nats_jwt",
        "nats_nkey_seed",
        /// Client private key passphrase of the server-side TLS settings.
        "ssl_key_passphrase",
        /// Microsoft Sentinel OAuth client secret.
        "oauth_secret",
        /// Schema registry basic auth and the equivalent query-level setting.
        "kafka_schema_registry_credentials",
    };
    return names;
}

/// The value is a URL that may embed a credential in its userinfo or in a presigned parameter.
inline const std::unordered_set<std::string_view> & urlValueNames()
{
    static const std::unordered_set<std::string_view> names = {
        "kafka_schema_registry_url",
        "service_url",
        "hosts",
        "url",
        "read_url",
        "write_url",
    };
    return names;
}

}

/// Whether a setting of this name can carry a credential, whatever its value.
inline bool isSecretSettingName(std::string_view name)
{
    return SecretSetting::wholeValueNames().contains(name) || SecretSetting::urlValueNames().contains(name);
}

/// Masks the credential of the value of a URL-valued setting.
///
/// `DB::maskURICredentials` is the upstream ClickHouse rule for one whole URL (userinfo and presigned-URL
/// parameters), and it documents that its argument must be one URL, not a URL embedded in a longer string.
/// Proton also has settings that hold a comma-separated list of endpoints (`hosts`), so the value is masked
/// entry by entry. An entry that still carries an '@' after masking was a credential written without a scheme
/// (`user:password@host`, the form the NATS and MongoDB drivers accept), which cannot be told apart from an
/// '@' in a path: such an entry is hidden whole rather than leaving the tail of the password visible.
/// Whether `value` still carries an '@' that `maskURICredentials` did not recognize: a credential written
/// without a scheme (`user:password@host`), a second URL inside one list entry, or any other form whose
/// grammar it does not parse. The marker it writes itself (`[HIDDEN]@`) does not count.
inline bool hasUnmaskedAtSign(std::string_view value)
{
    const bool has_scheme = value.contains("://");
    if (!has_scheme)
        return value.contains('@');

    const auto is_marker = [&](std::string_view authority, size_t at)
    {
        return at >= HIDDEN_SECRET.size() && authority.substr(at - HIDDEN_SECRET.size(), HIDDEN_SECRET.size()) == HIDDEN_SECRET;
    };

    for (size_t scheme = value.find("://"); scheme != std::string_view::npos; scheme = value.find("://", scheme + 3))
    {
        const size_t authority_begin = scheme + 3;
        const size_t authority_end = std::min(value.find_first_of("/?#", authority_begin), value.size());
        const std::string_view authority = value.substr(authority_begin, authority_end - authority_begin);

        for (size_t at = authority.find('@'); at != std::string_view::npos; at = authority.find('@', at + 1))
            if (!is_marker(authority, at))
                return true;
    }

    return false;
}

inline bool maskURLSettingValue(String & value)
{
    bool masked = false;
    String result;
    result.reserve(value.size());

    size_t entry_begin = 0;
    while (true)
    {
        const size_t entry_end = std::min(value.find(',', entry_begin), value.size());
        const String entry = value.substr(entry_begin, entry_end - entry_begin);

        /// Spaces around the delimiter are common in hand-written host lists; `maskURICredentials` only parses a
        /// value that starts with its scheme, so they are skipped for the masking and kept in the result.
        const size_t core_begin = entry.find_first_not_of(' ');
        const size_t core_end = entry.find_last_not_of(' ');

        String core;
        bool core_masked = false;

        if (core_begin != String::npos)
        {
            core = entry.substr(core_begin, core_end - core_begin + 1);
            core_masked = maskURICredentials(core);

            /// A form that the upstream rule did not recognize is hidden whole rather than left as it is.
            if (hasUnmaskedAtSign(core))
            {
                core = HIDDEN_SECRET;
                core_masked = true;
            }
        }

        if (core_masked)
        {
            result += entry.substr(0, core_begin);
            result += core;
            result += entry.substr(core_end + 1);
            masked = true;
        }
        else
        {
            result += entry;
        }

        if (entry_end == value.size())
            break;

        result += ',';
        entry_begin = entry_end + 1;
    }

    if (masked)
        value = std::move(result);
    return masked;
}

/// Masks the value of a setting in place. Returns whether anything was masked.
///
/// This is the form for a sink that prints the value as it is, such as a system-table column or a log
/// line. A sink that prints SQL wants `renderSecretSettingValue` instead.
inline bool maskSettingValue(std::string_view name, String & value)
{
    if (SecretSetting::wholeValueNames().contains(name))
    {
        value = HIDDEN_SECRET;
        return true;
    }

    if (SecretSetting::urlValueNames().contains(name))
        return maskURLSettingValue(value);

    return false;
}

/// Renders a setting value that holds a secret as the SQL text that hides it, and returns `nullopt` for
/// a value that holds none.
///
/// `formatImpl` and `hasSecretParts` both go through this, so they cannot disagree on what is secret.
/// The masking runs before the value is quoted: a credential that ends the value would otherwise take
/// the closing quote with it and produce text that no longer parses.
inline std::optional<String> renderSecretSettingValue(std::string_view name, const Field & value)
{
    if (SecretSetting::wholeValueNames().contains(name))
        return String(HIDDEN_SECRET_LITERAL);

    if (SecretSetting::urlValueNames().contains(name))
    {
        /// A value that is not a string cannot be masked in place: hide it whole rather than leak it.
        String str;
        if (!value.tryGet<String>(str))
            return String(HIDDEN_SECRET_LITERAL);

        if (maskURLSettingValue(str))
            return quoteString(str);
        return {};
    }

    return {};
}

/// Whether any of the changes carries a secret, as `formatImpl` would render it.
inline bool hasSecretSettingNames(const SettingsChanges & changes)
{
    return std::any_of(
        changes.begin(), changes.end(), [](const SettingChange & change) { return renderSecretSettingValue(change.name, change.value).has_value(); });
}

}
