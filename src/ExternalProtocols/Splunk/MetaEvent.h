#pragma once

#include <cstdint>
#include <string>


namespace DB::SPLK
{

struct MetaEvent
{
    std::string key;
    /// Offset in _raw
    uint32_t raw_offset{0};
    uint32_t length{0};
    uint32_t flag{0};
};

}
