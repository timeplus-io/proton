#pragma once

#include <Core/Names.h>
#include <Parsers/IAST.h>
#include <Common/SettingsChanges.h>

#include <optional>

namespace DB
{

constexpr char QUERY_PARAMETER_NAME_PREFIX[] = "param_";

/// The SQL text hiding the value of a secret setting change, or `nullopt` when it carries no secret.
std::optional<String> renderSecretChangeValue(const SettingChange & change);

/** SET query
  */
class ASTSetQuery : public IAST
{
public:
    bool is_standalone = true; /// If false, this AST is a part of another query, such as SELECT.

    /// To support overriding certain settings in a **subquery**, we add a ASTSetQuery with Settings to all subqueries, containing
    /// the list of all settings that affect them (specifically or globally to the whole query).
    /// We use `print_in_format` to avoid printing these nodes when they were left unchanged from the parent copy
    /// See more: https://github.com/ClickHouse/ClickHouse/issues/38895
    bool print_in_format = true;

    SettingsChanges changes;
    /// settings that will be reset to default value
    std::vector<String> default_settings;
    NameToNameMap query_parameters;

    /// proton : starts
    bool isEmpty() const noexcept { return changes.empty() && default_settings.empty() && query_parameters.empty(); }
    /// proton : ends

    /** Get the text that identifies this element. */
    String getID(char) const override { return "Set"; }

    ASTPtr clone() const override { return std::make_shared<ASTSetQuery>(*this); }

    void updateTreeHashImpl(SipHash & hash_state) const override;

    bool hasSecretParts() const override;

    void formatImpl(const FormatSettings & format, FormatState &, FormatStateStacked) const override;
};

}
