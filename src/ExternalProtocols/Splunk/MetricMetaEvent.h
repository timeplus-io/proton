#pragma once

#include <cstdint>
#include <string>


namespace DB::SPLK
{

struct MetricMetaEvent
{
    std::string key;
    std::string type;
    uint32_t offset{0};
    uint32_t flag{0};
    uint32_t precision{0};
    uint32_t scale{0};
    bool is_metric{false};
};

}
