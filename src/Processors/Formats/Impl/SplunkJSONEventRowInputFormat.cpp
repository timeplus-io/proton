#include <Processors/Formats/Impl/SplunkJSONEventRowInputFormat.h>

#include <Formats/FormatFactory.h>


namespace DB
{

void registerInputFormatSplunkJSONEvent(FormatFactory & factory)
{
    factory.registerInputFormat(
        "SplunkJSONEvent", [](ReadBuffer & buf, const Block & sample, IRowInputFormat::Params params, const FormatSettings & settings) {
            return std::make_shared<SplunkJSONEventRowInputFormat>(buf, sample, std::move(params), settings, false);
        });
}

}
