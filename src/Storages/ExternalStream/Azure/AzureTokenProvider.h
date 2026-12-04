#pragma once

#include <Storages/ExternalStream/HTTP/TokenProvider.h>
#include <Common/Logger.h>
#include <Common/SharedMutex.h>
#include <Common/Stopwatch.h>

#include <Poco/Net/HTTPRequest.h>
#include <Poco/URI.h>


namespace DB::ExternalStream
{

class AzureTokenProvider final : public TokenProvider
{
public:
    AzureTokenProvider(const String & login_url, const String & oauth_secret, const String & client_id, const String & scope);

    [[nodiscard]] bool tokenExpiringSoon() const override;
    void fetchToken() override;
    void setToken(HTTPConfiguration & config) override;

private:
    Poco::URI uri;
    ConnectionTimeouts timeouts;
    String body;
    String body_size;

    struct
    {
        Stopwatch stop_watch;
        String auth;
        Int64 expires_in{0};
    } token;
    mutable SharedMutex token_mutex;

    LoggerPtr logger;
};

}
