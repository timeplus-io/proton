#pragma once

#include <Processors/Formats/Impl/JSONEachRowRowInputFormat.h>


namespace DB
{

class SplunkJSONEventRowInputFormat : public JSONEachRowRowInputFormat
{
public:
    SplunkJSONEventRowInputFormat(
        ReadBuffer & in_, const Block & header_, Params params_, const FormatSettings & format_settings_, bool yield_strings_)
        : JSONEachRowRowInputFormat(in_, header_, std::move(params_), format_settings_, yield_strings_)
    {
        updateNameMap();
    }

private:
    void updateNameMap()
    {
        for (const auto & [from, to] : field_mapping)
        {
            if (auto * it = name_map.find(to); it && !name_map.has(from))
                name_map[from] = it->getMapped();
        }
    }

    /// JSON field name to stream column name
    /// event -> _raw
    /// index -> _index
    /// time -> _tp_time
    const std::vector<std::pair<String, String>> field_mapping = {
        {"event", "_raw"},
        {"index", "_index"},
        {"time", "_tp_time"},
    };
};

}
