#include <Common/tests/gtest_global_context.h>
#include <Storages/ExternalStream/ExternalStreamSettings.h>

#include <gtest/gtest.h>

TEST(ExternalStreamSettings, getFormatSettings)
{
    auto context = DB::Context::createCopy(getContext().context);
    context->setSetting("format_csv_delimiter", DB::Field("/"));

    DB::ExternalStreamSettings ex_stream_settings{};
    ex_stream_settings.format_csv_delimiter = ';';
    ex_stream_settings.bool_true_representation = "yes";

    auto settings = ex_stream_settings.getFormatSettings(context);
    EXPECT_EQ(settings.csv.delimiter, '/'); /// from settings_for_context
    EXPECT_EQ(settings.bool_true_representation, "yes"); /// from ex_stream_settings
    EXPECT_EQ(settings.bool_false_representation, "false"); /// default value
}

TEST(ExternalStreamSettings, schemaMessageNameIsPropagated)
{
    auto context = DB::Context::createCopy(getContext().context);

    DB::ExternalStreamSettings ex_stream_settings{};
    ex_stream_settings.topic = "cars";
    ex_stream_settings.schema_message_name = "demo.User";

    auto settings = ex_stream_settings.getFormatSettings(context);
    EXPECT_EQ(settings.kafka_schema_registry.message_name, "demo.User");

    /// The default strategy still derives the subject from the topic.
    EXPECT_EQ(settings.kafka_schema_registry.subject_name, "cars-value");

    /// Empty means "the schema's first message".
    DB::ExternalStreamSettings defaults{};
    EXPECT_EQ(defaults.getFormatSettings(context).kafka_schema_registry.message_name, "");
}
