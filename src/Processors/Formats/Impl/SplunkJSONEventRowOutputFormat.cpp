#include <Processors/Formats/Impl/SplunkJSONEventRowOutputFormat.h>

#include <Formats/FormatSettings.h>
#include <Processors/Formats/Impl/JSONEachRowRowOutputFormat.h>


namespace DB
{
SplunkJSONEventRowOutputFormat::SplunkJSONEventRowOutputFormat(WriteBuffer & out_, const Block & header_, const FormatSettings & settings_)
    : JSONEachRowRowOutputFormat(out_, header_, settings_)
{
}

bool SplunkJSONEventRowOutputFormat::skipField(const ColumnPtr & column, size_t row_num)
{
    /// skip null field
    if (column->isNullAt(row_num))
        return true;

    /// skip empty map
    if (isMap(column->getDataType()) && (*column)[row_num].get<Map>().empty())
        return true;

    return false;
}

void SplunkJSONEventRowOutputFormat::write(const Columns & columns, size_t row_num)
{
    size_t num_columns = columns.size();

    writeRowStartDelimiter();

    size_t written_fields = 0;
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (skipField(columns[i], row_num))
        {
            ++field_number;
            continue;
        }

        if (written_fields != 0)
            writeFieldDelimiter();

        writeField(*columns[i], *serializations[i], row_num);
        ++written_fields;
    }

    writeRowEndDelimiter();
}

void registerOutputFormatSplunkJSONEvent(FormatFactory & factory)
{
    const String format = "SplunkJSONEvent";
    factory.registerOutputFormat(format, [](WriteBuffer & buf, const Block & sample, const FormatSettings & format_settings_) {
        FormatSettings settings = format_settings_;
        settings.date_time_output_format = FormatSettings::DateTimeOutputFormat::UnixTimestamp;
        return std::make_shared<SplunkJSONEventRowOutputFormat>(buf, sample, settings);
    });
    factory.markOutputFormatSupportsParallelFormatting(format);
}

}
