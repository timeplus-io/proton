#pragma once

#include <Storages/ExternalStream/HTTP/HTTPConfiguration.h>


namespace DB::ExternalStream
{

class TokenProvider
{
public:
    virtual ~TokenProvider() = default;

    /// Methods must be thread safe since they may be shared by multiple HTTPSink
    [[nodiscard]] virtual bool tokenExpiringSoon() const = 0;
    virtual void fetchToken() = 0;
    virtual void setToken(HTTPConfiguration & config) = 0;
};

}
