#pragma once

#include <string>

namespace DB::SPLK
{
struct TimezoneInfo
{
    std::string offset;
    std::string type;
    std::string transition_type;
    std::string abbreviation;

    int64_t since{-1};
};


}
