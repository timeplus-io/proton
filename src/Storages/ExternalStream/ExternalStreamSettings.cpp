#include <Storages/ExternalStream/ExternalStreamSettings.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Common/Exception.h>

#include <Poco/FileStream.h>
#include <Poco/Util/PropertyFileConfiguration.h>

#if USE_SSL
#include <boost/algorithm/string.hpp>
#include <Poco/Net/Context.h>
#endif

namespace DB
{
namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_OPEN_FILE;
extern const int INVALID_CONFIG_PARAMETER;
extern const int UNKNOWN_SETTING;
}

IMPLEMENT_SETTINGS_TRAITS(ExternalStreamSettingsTraits, LIST_OF_EXTERNAL_STREAM_SETTINGS)

void ExternalStreamSettings::apply(const SettingChange & change, bool throw_on_unknown)
{
    if (has(change.name))
    {
        set(change.name, change.value);
    }
    else if (change.name.starts_with("http_header_")) /// dynamic HTTP headers
    {
        return;
    }
    else
    {
        if (throw_on_unknown)
            throw Exception(ErrorCodes::UNKNOWN_SETTING, "Unknown setting {}: for storage ExternalStream", change.name);
    }
}

void ExternalStreamSettings::loadFromQuery(ASTStorage & storage_def, bool throw_on_unknown)
{
    if (storage_def.settings != nullptr)
    {
        for (const auto & change : storage_def.settings->changes)
            apply(change, throw_on_unknown);
    }
    else
    {
        auto settings_ast = std::make_shared<ASTSetQuery>();
        settings_ast->is_standalone = false;
        storage_def.set(storage_def.settings, settings_ast);
    }
}

// #if USE_SSL
// namespace
// {
// int parseTLSVersion(const String & version)
// {
//     String normalized = boost::algorithm::to_lower_copy(version);
//     boost::replace_all(normalized, " ", "");
//     boost::replace_all(normalized, "_", "");
//     boost::replace_all(normalized, "-", "");
//     boost::replace_all(normalized, ".", "");

//     if (boost::algorithm::starts_with(normalized, "tls"))
//         normalized = normalized.substr(3);
//     else if (boost::algorithm::starts_with(normalized, "ssl"))
//         normalized = normalized.substr(3);

//     if (!normalized.empty() && normalized[0] == 'v')
//         normalized = normalized.substr(1);

// #if defined(TLS1_VERSION)
//     if (normalized == "10" || normalized == "1")
//         return TLS1_VERSION;
// #endif

// #if defined(TLS1_1_VERSION)
//     if (normalized == "11")
//         return TLS1_1_VERSION;
// #endif

// #if defined(TLS1_2_VERSION)
//     if (normalized == "12")
//         return TLS1_2_VERSION;
// #endif

// #if defined(TLS1_3_VERSION)
//     if (normalized == "13")
//         return TLS1_3_VERSION;
// #endif

//     throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported TLS version: {}", version);
// }

// int relaxedClientCertificateVerifier(int, X509_STORE_CTX *)
// {
//     /// Accept any certificate but still require presence when SSL_VERIFY_FAIL_IF_NO_PEER_CERT is set.
//     return 1;
// }
// }
// #endif

// Poco::Net::Context::Ptr getTLSContext(const ExternalStreamSettingsPtr & settings)
// {
//     if (settings->ssl_cert_file.value.empty() || settings->ssl_key_file.value.empty())
//         return nullptr;

// #if USE_SSL

//     Poco::Net::Context::Params params;
//     if (settings->ssl_key_passphrase.value.empty())
//     {
//         params.privateKeyFile = settings->ssl_key_file.value;
//         params.certificateFile = settings->ssl_cert_file.value;
//     }
//     params.caLocation = settings->ssl_ca_cert_file.value;
//     params.verificationMode = settings->ssl_require_client_auth.value ? Poco::Net::Context::VERIFY_STRICT : Poco::Net::Context::VERIFY_NONE;
//     params.loadDefaultCAs = settings->ssl_use_system_ca.value;

//     Poco::Net::Context::Ptr tls_context = new Poco::Net::Context(Poco::Net::Context::SERVER_USE, params);

//     /// Set certificate and then private key when it is protected by key passphrase
//     if (!settings->ssl_key_passphrase.value.empty())
//     {
//         auto certs = Poco::Crypto::X509Certificate::readPEM(settings->ssl_cert_file.value);
//         if (certs.empty())
//             throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Failed to load ssl_cert_file '{}'", settings->ssl_cert_file.value);

//         tls_context->useCertificate(certs.front());
//         for (size_t i = 1; i < certs.size(); ++i)
//             tls_context->addChainCertificate(certs[i]);

//         Poco::Crypto::RSAKey private_key("", settings->ssl_key_file.value, settings->ssl_key_passphrase.value);
//         tls_context->usePrivateKey(private_key);
//     }

//     SSL_CTX * raw_ctx = tls_context->sslContext();

//     /// Set client cert verification
//     if (settings->ssl_require_client_auth.value)
//     {
//         auto verify_callback = settings->ssl_validate_client_cert.value ? nullptr : &relaxedClientCertificateVerifier;
//         SSL_CTX_set_verify(raw_ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, verify_callback);
//     }

//     /// Set min/max TLS version
//     if (!settings->ssl_min_tls_version.value.empty())
//     {
//         if (!SSL_CTX_set_min_proto_version(raw_ctx, parseTLSVersion(settings->ssl_min_tls_version.value)))
//             throw Exception(
//                 ErrorCodes::INVALID_CONFIG_PARAMETER, "Failed to set ssl_min_tls_version to {}", settings->ssl_min_tls_version.value);
//     }

//     if (!settings->ssl_max_tls_version.value.empty())
//     {
//         if (!SSL_CTX_set_max_proto_version(raw_ctx, parseTLSVersion(settings->ssl_max_tls_version.value)))
//             throw Exception(
//                 ErrorCodes::INVALID_CONFIG_PARAMETER, "Failed to set ssl_max_tls_version to {}", settings->ssl_max_tls_version.value);
//     }

//     return tls_context;

// #else
//     throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "TLS is disabled because Poco library was built without NetSSL support");
// #endif
// }

namespace ExternalStream
{
StorageID parseStreamName(const String & stream_name, const ContextPtr & context)
{
    Tokens tokens(stream_name.data(), stream_name.data() + stream_name.size());
    IParser::Pos pos(tokens, /*max_depth_=*/1000);
    Expected expected;

    String database_str;
    String table_str;

    if (!parseDatabaseAndTableName(pos, expected, database_str, table_str) || !pos->isEnd())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid stream name format: {}", stream_name);

    /// If we didn't parse a database, use current database from context
    if (database_str.empty())
        database_str = context->getCurrentDatabase();

    return StorageID{database_str, table_str};
}
}

}
