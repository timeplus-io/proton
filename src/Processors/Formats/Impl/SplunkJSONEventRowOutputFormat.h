#pragma once

#include <Processors/Formats/Impl/JSONEachRowRowOutputFormat.h>


namespace DB
{

/// SplunkJSONEvent is similar to JSONEachRow with a few modifications:
/// 1. Do no write null value field
/// 2. Do no write empty map field
/// 3. Timestamp is written in unix epoch format
class SplunkJSONEventRowOutputFormat : public JSONEachRowRowOutputFormat
{
public:
    SplunkJSONEventRowOutputFormat(WriteBuffer & out_, const Block & header_, const FormatSettings & settings_);

protected:
    void write(const Columns & columns, size_t row_num) override;

private:
    bool skipField(const ColumnPtr & column, size_t row_num);
};

}
