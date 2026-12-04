#pragma once

#include <string>

#include <fmt/format.h>

namespace DB::SPLK
{

struct KeyValue
{
    std::string string() const { return fmt::format("{}={}", key, value); }

    std::string key;
    std::string value;
};

}
