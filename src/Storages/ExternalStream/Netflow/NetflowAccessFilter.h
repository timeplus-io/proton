#pragma once

#include <Storages/ExternalStream/Netflow/NetflowInputConfig.h>

#include <Common/re2.h>

#include <memory>

namespace DB::Netflow
{

class NetflowAccessFilter
{
public:
    explicit NetflowAccessFilter(const NetflowInputConfig & config)
        : allowlist_regex(config.ip_allowlist_regex), denylist_regex(config.ip_denylist_regex)
    {
        if (!allowlist_regex.empty() && allowlist_regex != ".*")
            allowlist_compiled = std::make_unique<re2::RE2>(allowlist_regex);

        if (!denylist_regex.empty())
            denylist_compiled = std::make_unique<re2::RE2>(denylist_regex);
    }

    bool isAllowed(const String & ip) const
    {
        if (!allowlist_compiled)
            return true;

        return re2::RE2::FullMatch(ip, *allowlist_compiled);
    }

    bool isDenied(const String & ip) const
    {
        if (!denylist_compiled)
            return false;

        return re2::RE2::FullMatch(ip, *denylist_compiled);
    }

private:
    String allowlist_regex;
    String denylist_regex;
    std::unique_ptr<re2::RE2> allowlist_compiled;
    std::unique_ptr<re2::RE2> denylist_compiled;
};

}
