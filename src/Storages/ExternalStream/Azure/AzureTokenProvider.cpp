#include <Storages/ExternalStream/Azure/AzureTokenProvider.h>

#include <IO/HTTPCommon.h>
#include <IO/ReadBufferFromIStream.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromHTTP.h>
#include <base/JSON.h>
#include <Common/SharedMutex.h>


namespace DB
{

namespace ErrorCodes
{
extern int UNKNOWN_EXCEPTION;
}

namespace ExternalStream
{

AzureTokenProvider::AzureTokenProvider(
    const String & login_url, const String & oauth_secret, const String & client_id, const String & scope)
    : uri(login_url), logger(getLogger("AzureTokenProvider"))
{
    timeouts.withConnectionTimeout(5).withSendTimeout(5).withReceiveTimeout(5);

    /// Build URL-encoded body for OAuth
    String encoded_oauth_secret;
    Poco::URI::encode(oauth_secret, "", encoded_oauth_secret);
    String encoded_client_id;
    Poco::URI::encode(client_id, "", encoded_client_id);
    String encoded_scope;
    Poco::URI::encode(scope, "", encoded_scope);
    body = fmt::format(
        "grant_type=client_credentials&scope={}&client_id={}&client_secret={}", encoded_scope, encoded_client_id, encoded_oauth_secret);
    body_size = fmt::format("{}", body.size());
}

void AzureTokenProvider::fetchToken()
{
    auto session = makeHTTPSession(HTTPConnectionGroupType::HTTP, uri, timeouts, ProxyConfiguration{});

    WriteBufferFromHTTP write_buffer{
        session,
        uri,
        Poco::Net::HTTPRequest::HTTP_POST,
        /*content_type=*/"application/x-www-form-urlencoded",
        /*content_encoding=*/"",
        HTTPHeaderEntries{{"Content-Length", body_size}}};

    std::unique_lock wlock{token_mutex};

    write_buffer.withResponseBodyHandler([this](std::istream * resp_body) {
        ReadBufferFromIStream buf{*resp_body};
        String json_str;
        readJSONObjectPossiblyInvalid(json_str, buf);

        JSON json_body{json_str};
        if (!json_body.has("access_token"))
        {
            LOG_ERROR(logger, "Can not get Azure token: resp={}", json_str);
            throw Exception(ErrorCodes::UNKNOWN_EXCEPTION, "Can not get Azure access token");
        }

        token.stop_watch.restart();
        if (json_body.has("token_type"))
            token.auth = fmt::format("{} {}", json_body["token_type"].getString(), json_body["access_token"].getString());
        else
            token.auth = fmt::format("Bearer {}", json_body["access_token"].getString());

        if (json_body.has("expires_in"))
            token.expires_in = json_body["expires_in"].getInt();
        else
            token.expires_in = 3599;

        LOG_DEBUG(logger, "Token refreshed: expires_in={}", token.expires_in);
    });

    write_buffer.write(body.data(), body.size());
    write_buffer.finalize();
}

bool AzureTokenProvider::tokenExpiringSoon() const
{
    std::shared_lock rlock(token_mutex);
    return token.stop_watch.elapsedSeconds() + 60 > token.expires_in;
}

void AzureTokenProvider::setToken(HTTPConfiguration & config)
{
    auto iter = std::ranges::find_if(config.headers, [](const auto & entry) { return entry.name == "Authorization"; });
    std::shared_lock rlock(token_mutex);
    if (iter != config.headers.end())
        iter->value = token.auth;
    else
        config.headers.emplace_back("Authorization", token.auth);
}

}
}
