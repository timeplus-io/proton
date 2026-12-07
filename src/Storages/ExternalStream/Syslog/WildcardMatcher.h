#pragma once

#include <string_view>

namespace DB::ExternalStream
{

/// Simple glob-style wildcard match supporting '*' and '?'
/// Intended for small strings (e.g. column names, config patterns); runs
/// in Θ(N·M) in the worst case but is negligible at our input sizes.
[[nodiscard]] constexpr bool wildcardMatch(std::string_view value, std::string_view pattern) noexcept
{
    size_t v = 0;
    size_t p = 0;
    size_t star = std::string_view::npos;
    size_t match = 0;

    while (v < value.size())
    {
        if (p < pattern.size() && (pattern[p] == '?' || pattern[p] == value[v]))
        {
            ++v;
            ++p;
            continue;
        }

        if (p < pattern.size() && pattern[p] == '*')
        {
            star = p++;
            match = v;
            continue;
        }

        if (star != std::string_view::npos)
        {
            p = star + 1;
            v = ++match;
            continue;
        }

        return false;
    }

    while (p < pattern.size() && pattern[p] == '*')
        ++p;

    return p == pattern.size();
}

}
