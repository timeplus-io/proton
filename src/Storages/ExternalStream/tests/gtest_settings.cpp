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

TEST(ExternalStreamSettings, consumeSchemaStrategyDefaultFollowsSubjectNameStrategy)
{
    auto context = DB::Context::createCopy(getContext().context);

    DB::ExternalStreamSettings ex_stream_settings{};
    ex_stream_settings.topic = "orders";
    ex_stream_settings.data_format = "Avro";
    ex_stream_settings.schema_subject_name = "Order";

    /// Unset and TopicNameStrategy derive the subject from the topic and never filtered before
    /// consume_schema_strategy existed, so the implicit default is 'all'.
    EXPECT_EQ(ex_stream_settings.consume_schema_strategy.value, "");
    for (const auto * subject_name_strategy : {"", "TopicNameStrategy"})
    {
        ex_stream_settings.subject_name_strategy = subject_name_strategy;
        EXPECT_EQ(ex_stream_settings.getEffectiveConsumeSchemaStrategy(), "all")
            << "subject_name_strategy=" << subject_name_strategy;
        EXPECT_EQ(
            ex_stream_settings.getFormatSettings(context).kafka_schema_registry.consume_schema_strategy,
            DB::FormatSettings::SchemaStrategy::ALL);
    }

    /// Any explicit subject, including a custom strategy, consumed only that subject's record type,
    /// so the implicit default is 'single' (#12500).
    for (const auto * subject_name_strategy : {"RecordNameStrategy", "TopicRecordNameStrategy", "CustomNameStrategy"})
    {
        ex_stream_settings.subject_name_strategy = subject_name_strategy;
        EXPECT_EQ(ex_stream_settings.getEffectiveConsumeSchemaStrategy(), "single")
            << "subject_name_strategy=" << subject_name_strategy;
        EXPECT_EQ(
            ex_stream_settings.getFormatSettings(context).kafka_schema_registry.consume_schema_strategy,
            DB::FormatSettings::SchemaStrategy::SINGLE);
    }

    /// Protobuf resolves the default the same way.
    ex_stream_settings.data_format = "ProtobufSingle";
    ex_stream_settings.subject_name_strategy = "RecordNameStrategy";
    EXPECT_EQ(ex_stream_settings.getEffectiveConsumeSchemaStrategy(), "single");
    EXPECT_EQ(
        ex_stream_settings.getFormatSettings(context).kafka_schema_registry.consume_schema_strategy,
        DB::FormatSettings::SchemaStrategy::SINGLE);

    ex_stream_settings.subject_name_strategy = "TopicNameStrategy";
    EXPECT_EQ(ex_stream_settings.getEffectiveConsumeSchemaStrategy(), "all");

    /// An explicit value always wins over the implicit default.
    ex_stream_settings.subject_name_strategy = "RecordNameStrategy";
    ex_stream_settings.consume_schema_strategy = "all";
    EXPECT_EQ(ex_stream_settings.getEffectiveConsumeSchemaStrategy(), "all");
    EXPECT_EQ(
        ex_stream_settings.getFormatSettings(context).kafka_schema_registry.consume_schema_strategy,
        DB::FormatSettings::SchemaStrategy::ALL);

    ex_stream_settings.consume_schema_strategy = "raw";
    EXPECT_EQ(ex_stream_settings.getEffectiveConsumeSchemaStrategy(), "raw");
    EXPECT_EQ(
        ex_stream_settings.getFormatSettings(context).kafka_schema_registry.consume_schema_strategy,
        DB::FormatSettings::SchemaStrategy::RAW);
}

TEST(ExternalStreamSettings, parseStreamName)
{
    auto context = DB::Context::createCopy(getContext().context);
    const auto & current_db = context->getCurrentDatabase();

    /// Test 1: Stream name with database and stream
    auto storage_id1 = DB::ExternalStream::parseStreamName("test_db.test_stream", context);
    EXPECT_EQ(storage_id1.database_name, "test_db");
    EXPECT_EQ(storage_id1.table_name, "test_stream");

    /// Test 2: Stream name with just stream (should use current database)
    auto storage_id2 = DB::ExternalStream::parseStreamName("test_stream", context);
    EXPECT_EQ(storage_id2.database_name, current_db);
    EXPECT_EQ(storage_id2.table_name, "test_stream");

    /// Test 3: Quoted identifiers
    auto storage_id3 = DB::ExternalStream::parseStreamName("`test db`.`test stream`", context);
    EXPECT_EQ(storage_id3.database_name, "test db");
    EXPECT_EQ(storage_id3.table_name, "test stream");

    /// Test 4: Quoted stream name only
    auto storage_id4 = DB::ExternalStream::parseStreamName("`test stream`", context);
    EXPECT_EQ(storage_id4.database_name, current_db);
    EXPECT_EQ(storage_id4.table_name, "test stream");

    /// Test 5: Mixed quoted and unquoted
    auto storage_id5 = DB::ExternalStream::parseStreamName("test_db.`test stream`", context);
    EXPECT_EQ(storage_id5.database_name, "test_db");
    EXPECT_EQ(storage_id5.table_name, "test stream");
}

TEST(ExternalStreamSettings, parseStreamNameNegative)
{
    auto context = DB::Context::createCopy(getContext().context);

    /// Test 1: Empty stream name
    EXPECT_THROW(DB::ExternalStream::parseStreamName("", context), DB::Exception);

    /// Test 2: Invalid format - too many dots
    EXPECT_THROW(DB::ExternalStream::parseStreamName("db.stream.table", context), DB::Exception);

    /// Test 3: Invalid format - dot at beginning
    EXPECT_THROW(DB::ExternalStream::parseStreamName(".stream", context), DB::Exception);

    /// Test 4: Invalid format - dot at end
    EXPECT_THROW(DB::ExternalStream::parseStreamName("db.", context), DB::Exception);

    /// Test 5: Invalid quoted identifier - unclosed quote
    EXPECT_THROW(DB::ExternalStream::parseStreamName("`db.stream", context), DB::Exception);

    /// Test 6: Invalid identifier - contains invalid characters
    EXPECT_THROW(DB::ExternalStream::parseStreamName("db@stream", context), DB::Exception);
}
