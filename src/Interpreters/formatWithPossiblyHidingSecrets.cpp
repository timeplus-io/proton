#include <Interpreters/formatWithPossiblyHidingSecrets.h>

#include <Access/ContextAccess.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/IAST.h>

namespace DB
{

bool canDisplaySecrets(const ContextPtr & context)
{
    return context->displaySecretsInShowAndSelect()
        && context->getSettingsRef().format_display_secrets_in_show_and_select
        && context->getAccess()->isGranted(AccessType::displaySecretsInShowAndSelect);
}

String format(const SecretHidingFormatSettings & settings)
{
    return settings.query.formatWithPossiblyHidingSensitiveData(
        settings.max_length,
        settings.one_line,
        canDisplaySecrets(settings.ctx));
}

}
