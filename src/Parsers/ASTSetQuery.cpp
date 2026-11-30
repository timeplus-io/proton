#include <Parsers/ASTSetQuery.h>
#include <Parsers/formatSettingName.h>
#include <Common/FieldVisitorHash.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SecretSettings.h>
#include <Common/SipHash.h>
#include <IO/Operators.h>

#include <optional>


namespace DB
{

/// The SQL text of a change whose value is a secret, or `nullopt` for a change that carries none.
/// `formatImpl` and `hasSecretParts` both go through it, so they cannot disagree on what is secret.
std::optional<String> renderSecretChangeValue(const SettingChange & change)
{
    return renderSecretSettingValue(change.name, change.value);
}

void ASTSetQuery::updateTreeHashImpl(SipHash & hash_state) const
{
    for (const auto & change : changes)
    {
        hash_state.update(change.name.size());
        hash_state.update(change.name);
        applyVisitor(FieldVisitorHash(hash_state), change.value);
    }
}

void ASTSetQuery::formatImpl(const FormatSettings & format, FormatState &, FormatStateStacked) const
{
    if (is_standalone)
        format.ostr << (format.hilite ? hilite_keyword : "") << "SET " << (format.hilite ? hilite_none : "");

    bool first = true;

    for (const auto & change : changes)
    {
        if (!first)
            format.ostr << ", ";
        else
            first = false;

        formatSettingName(change.name, format.ostr);

        /// A setting whose value is a credential is hidden unless the caller explicitly asked for secrets
        /// (see `Interpreters/formatWithPossiblyHidingSecrets.h`).
        std::optional<String> masked;
        if (!format.show_secrets)
            masked = renderSecretChangeValue(change);

        if (masked)
            format.ostr << " = " << *masked;
        else
            format.ostr << " = " << applyVisitor(FieldVisitorToString(), change.value);
    }

    for (const auto & setting_name : default_settings)
    {
        if (!first)
            format.ostr << ", ";
        else
            first = false;

        formatSettingName(setting_name, format.ostr);
        format.ostr << " = DEFAULT";
    }

    for (const auto & [name, value] : query_parameters)
    {
        if (!first)
            format.ostr << ", ";
        else
            first = false;

        formatSettingName(QUERY_PARAMETER_NAME_PREFIX + name, format.ostr);
        format.ostr << " = " << value;
    }
}

bool ASTSetQuery::hasSecretParts() const
{
    return hasSecretSettingNames(changes);
}

}
