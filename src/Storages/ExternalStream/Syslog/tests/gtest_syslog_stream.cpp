#include <Storages/ExternalStream/Syslog/SyslogAccessFilter.h>
#include <Storages/ExternalStream/Syslog/SyslogInputConfig.h>
#include <Storages/ExternalStream/Syslog/WildcardMatcher.h>

#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <ExternalProtocols/Syslog/SyslogFramer.h>
#include <ExternalProtocols/Syslog/SyslogParser.h>
#include <ExternalProtocols/Syslog/SyslogTypes.h>
#include <IO/ReadBufferFromMemory.h>

#include <gtest/gtest.h>

#include <random>

using namespace DB;
using namespace DB::Syslog;

namespace
{

/// ============================================================================
/// Test Utilities
/// ============================================================================

const std::vector<std::string> ALL_FIELDS
    = {"_raw",
       "_time",
       "host",
       "facility",
       "facilityName",
       "severity",
       "severityName",
       "appname",
       "procid",
       "msgid",
       "message",
       "structuredData",
       "__srcIpPort",
       "__syslogFail",
       "_tp_time"};

const std::set<std::string> REQUIRED_FIELDS = {"_raw", "_time", "host"};

/// Simple counter class for testing metrics
class TestCounter
{
public:
    uint64_t readBytes(bool reset = true)
    {
        if (reset)
            return read_bytes.exchange(0);
        return read_bytes.load();
    }
    uint64_t readRows(bool reset = true)
    {
        if (reset)
            return read_rows.exchange(0);
        return read_rows.load();
    }
    uint64_t readFailed(bool reset = true)
    {
        if (reset)
            return read_failed.exchange(0);
        return read_failed.load();
    }
    void addReadBytes(uint64_t bytes) { read_bytes += bytes; }
    void addReadRows(uint64_t counts) { read_rows += counts; }
    void addReadFailed(uint64_t amount) { read_failed += amount; }

private:
    std::atomic<uint64_t> read_bytes{0};
    std::atomic<uint64_t> read_rows{0};
    std::atomic<uint64_t> read_failed{0};
};

/// Field filtering logic

std::set<std::string>
computeFieldsToInclude(const std::vector<std::string> & fields_to_keep, const std::vector<std::string> & fields_to_drop)
{
    std::set<std::string> result;

    if (fields_to_keep.empty() && fields_to_drop.empty())
        return result; /// empty => include all

    if (!fields_to_keep.empty())
    {
        for (const auto & pattern : fields_to_keep)
        {
            for (const auto & field : ALL_FIELDS)
            {
                if (DB::ExternalStream::wildcardMatch(field, pattern))
                    result.insert(field);
            }
        }
        result.insert(REQUIRED_FIELDS.begin(), REQUIRED_FIELDS.end());
    }
    else
    {
        /// No keep list means start from all known fields
        result.insert(ALL_FIELDS.begin(), ALL_FIELDS.end());
    }

    if (!fields_to_drop.empty())
    {
        for (const auto & pattern : fields_to_drop)
        {
            std::vector<std::string> to_remove;
            for (const auto & field : result)
            {
                if (DB::ExternalStream::wildcardMatch(field, pattern) && REQUIRED_FIELDS.find(field) == REQUIRED_FIELDS.end())
                    to_remove.push_back(field);
            }
            for (const auto & f : to_remove)
                result.erase(f);
        }
    }
    return result;
}

/// Schema validation
struct ColumnDef
{
    String name;
    DataTypePtr correct_type;
    DataTypePtr wrong_type;
};

std::vector<ColumnDef> getRequiredColumns()
{
    return {
        {"_raw", std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()},
        {"_time", std::make_shared<DataTypeDateTime64>(6), std::make_shared<DataTypeString>()},
        {"host", std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt64>()},
        {"facility", std::make_shared<DataTypeUInt8>(), std::make_shared<DataTypeString>()},
        {"facilityName", std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()},
        {"severity", std::make_shared<DataTypeUInt8>(), std::make_shared<DataTypeString>()},
        {"severityName", std::make_shared<DataTypeString>(), std::make_shared<DataTypeFloat64>()},
        {"appname", std::make_shared<DataTypeString>(), std::make_shared<DataTypeUInt64>()},
        {"procid", std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt16>()},
        {"msgid", std::make_shared<DataTypeString>(), std::make_shared<DataTypeUInt8>()},
        {"message", std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()},
    };
}

bool isStringType(const DataTypePtr & type)
{
    return isString(type);
}
bool isUInt8Type(const DataTypePtr & type)
{
    return isUInt8(type);
}
bool isDateTime64Type(const DataTypePtr & type)
{
    return isDateTime64(type);
}

std::pair<std::vector<String>, std::vector<String>> validateSchema(const std::map<String, DataTypePtr> & schema)
{
    std::vector<String> missing;
    std::vector<String> type_mismatch;

    for (const auto & col : getRequiredColumns())
    {
        auto it = schema.find(col.name);
        if (it == schema.end())
        {
            missing.push_back(col.name);
            continue;
        }

        bool type_ok = false;
        if (col.name == "_raw" || col.name == "host" || col.name == "facilityName" || col.name == "severityName" || col.name == "appname"
            || col.name == "procid" || col.name == "msgid" || col.name == "message")
            type_ok = isStringType(it->second);
        else if (col.name == "_time")
            type_ok = isDateTime64Type(it->second);
        else if (col.name == "facility" || col.name == "severity")
            type_ok = isUInt8Type(it->second);

        if (!type_ok)
            type_mismatch.push_back(col.name);
    }
    return {missing, type_mismatch};
}

std::map<String, DataTypePtr> generateValidSchema()
{
    std::map<String, DataTypePtr> schema;
    for (const auto & col : getRequiredColumns())
        schema[col.name] = col.correct_type;
    return schema;
}

std::string generateRandomIP(std::mt19937 & gen)
{
    std::uniform_int_distribution<int> octet(0, 255);
    return std::to_string(octet(gen)) + "." + std::to_string(octet(gen)) + "." + std::to_string(octet(gen)) + "."
        + std::to_string(octet(gen));
}

} // namespace


/// ============================================================================
/// Property 10: Parse Failure Handling
/// ============================================================================

TEST(ParseFailureHandling, InvalidMessagesSetParseFailed)
{
    SyslogParser parser("UTC");

    ParsedMessage result1 = parser.parse("", "192.168.1.1", 514);
    EXPECT_TRUE(result1.parseFailed);
    EXPECT_EQ(result1.host, "192.168.1.1");

    ParsedMessage result2 = parser.parse("no pri", "192.168.1.1", 514);
    EXPECT_TRUE(result2.parseFailed);
    EXPECT_EQ(result2.host, "192.168.1.1");
}

TEST(ParseFailureHandling, RawContainsOriginalMessage)
{
    SyslogParser parser("UTC");
    std::string msg = "garbage without PRI";
    ParsedMessage result = parser.parse(msg, "192.168.1.1", 514);

    EXPECT_TRUE(result.parseFailed);
    EXPECT_EQ(result.raw, msg);
}

TEST(ParseFailureHandling, TimestampSetOnFailure)
{
    SyslogParser parser("UTC");

    auto before = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

    ParsedMessage result = parser.parse("garbage", "192.168.1.1", 514);

    auto after = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

    EXPECT_TRUE(result.parseFailed);
    EXPECT_GE(result.timestamp, before - 1000000);
    EXPECT_LE(result.timestamp, after + 1000000);
}

/// ============================================================================
/// Property 11: IP Allowlist Filtering
/// ============================================================================

TEST(IPAllowlist, DefaultAllowsAll)
{
    SyslogInputConfig config;
    SyslogAccessFilter filter(config);
    EXPECT_TRUE(filter.isAllowed("192.168.1.1"));
    EXPECT_TRUE(filter.isAllowed("10.0.0.1"));
    EXPECT_TRUE(filter.isAllowed("8.8.8.8"));
}

TEST(IPAllowlist, ExactMatch)
{
    SyslogInputConfig config;
    config.ip_allowlist_regex = "192\\.168\\.1\\.1";
    SyslogAccessFilter filter(config);

    EXPECT_TRUE(filter.isAllowed("192.168.1.1"));
    EXPECT_FALSE(filter.isAllowed("192.168.1.2"));
    EXPECT_FALSE(filter.isAllowed("10.0.0.1"));
}

TEST(IPAllowlist, SubnetPattern)
{
    SyslogInputConfig config;
    config.ip_allowlist_regex = "192\\.168\\.1\\..*";
    SyslogAccessFilter filter(config);

    EXPECT_TRUE(filter.isAllowed("192.168.1.1"));
    EXPECT_TRUE(filter.isAllowed("192.168.1.100"));
    EXPECT_FALSE(filter.isAllowed("192.168.2.1"));
}

TEST(IPAllowlist, PropertyWildcardAllowsAll)
{
    std::mt19937 rng(42);
    SyslogInputConfig config;
    config.ip_allowlist_regex = ".*";
    SyslogAccessFilter filter(config);

    for (int i = 0; i < 50; ++i)
    {
        std::string ip = generateRandomIP(rng);
        EXPECT_TRUE(filter.isAllowed(ip));
    }
}

/// ============================================================================
/// Property 12: Field Filtering
/// ============================================================================

TEST(FieldFiltering, RequiredFieldsAlwaysIncluded)
{
    std::vector<std::string> fields_to_keep = {"facility", "severity"};
    auto result = computeFieldsToInclude(fields_to_keep, {});

    for (const auto & req : REQUIRED_FIELDS)
        EXPECT_TRUE(result.count(req)) << "Required field '" << req << "' must be included";
}

TEST(FieldFiltering, RequiredFieldsCannotBeDropped)
{
    std::vector<std::string> fields_to_keep = ALL_FIELDS;
    std::vector<std::string> fields_to_drop = {"_raw", "_time", "host"};
    auto result = computeFieldsToInclude(fields_to_keep, fields_to_drop);

    for (const auto & req : REQUIRED_FIELDS)
        EXPECT_TRUE(result.count(req)) << "Required field '" << req << "' cannot be dropped";
}

TEST(FieldFiltering, FieldsToDropRemovesSpecified)
{
    std::vector<std::string> fields_to_keep = ALL_FIELDS;
    std::vector<std::string> fields_to_drop = {"facility", "severity"};
    auto result = computeFieldsToInclude(fields_to_keep, fields_to_drop);

    EXPECT_FALSE(result.count("facility"));
    EXPECT_FALSE(result.count("severity"));
}

TEST(FieldFiltering, DropOnlyRemovesSpecified)
{
    std::vector<std::string> fields_to_keep = {};
    std::vector<std::string> fields_to_drop = {"facility", "severity"};
    auto result = computeFieldsToInclude(fields_to_keep, fields_to_drop);

    EXPECT_FALSE(result.count("facility"));
    EXPECT_FALSE(result.count("severity"));
    EXPECT_TRUE(result.count("_raw"));
    EXPECT_TRUE(result.count("_time"));
    EXPECT_TRUE(result.count("host"));
}

TEST(FieldFiltering, EmptyConfigIncludesAll)
{
    auto result = computeFieldsToInclude({}, {});
    EXPECT_TRUE(result.empty()); // Empty means include all
}

TEST(FieldFiltering, KeepWildcardExpandsMatches)
{
    std::vector<std::string> fields_to_keep = {"fac*Name", "app*"};
    auto result = computeFieldsToInclude(fields_to_keep, {});

    EXPECT_TRUE(result.count("facilityName"));
    EXPECT_TRUE(result.count("appname"));
    for (const auto & req : REQUIRED_FIELDS)
        EXPECT_TRUE(result.count(req));
    EXPECT_FALSE(result.count("facility")); /// not matched by fac*Name
    EXPECT_FALSE(result.count("severityName")); /// not matched
}

TEST(FieldFiltering, DropWildcardRemovesMatches)
{
    std::vector<std::string> fields_to_keep = ALL_FIELDS;
    std::vector<std::string> fields_to_drop = {"*Name"};
    auto result = computeFieldsToInclude(fields_to_keep, fields_to_drop);

    EXPECT_FALSE(result.count("facilityName"));
    EXPECT_FALSE(result.count("severityName"));
    EXPECT_TRUE(result.count("facility"));
    EXPECT_TRUE(result.count("severity"));
    for (const auto & req : REQUIRED_FIELDS)
        EXPECT_TRUE(result.count(req));
}

TEST(FieldFiltering, DropWildcardDoesNotRemoveRequired)
{
    std::vector<std::string> fields_to_keep = {};
    std::vector<std::string> fields_to_drop = {"*"};
    auto result = computeFieldsToInclude(fields_to_keep, fields_to_drop);

    for (const auto & req : REQUIRED_FIELDS)
        EXPECT_TRUE(result.count(req));
    EXPECT_FALSE(result.count("facility"));
    EXPECT_FALSE(result.count("severity"));
    EXPECT_FALSE(result.count("appname"));
}

TEST(FieldFiltering, KeepQuestionMarkMatchesSingleChar)
{
    std::vector<std::string> fields_to_keep = {"fac?lityName", "appn?me"};
    auto result = computeFieldsToInclude(fields_to_keep, {});

    EXPECT_TRUE(result.count("facilityName"));
    EXPECT_TRUE(result.count("appname"));
    EXPECT_FALSE(result.count("facility"));
    for (const auto & req : REQUIRED_FIELDS)
        EXPECT_TRUE(result.count(req));
}

TEST(FieldFiltering, MixedStarQuestionPatterns)
{
    std::vector<std::string> fields_to_keep = ALL_FIELDS;
    std::vector<std::string> fields_to_drop = {"*Name", "sev?rit?", "app?ame"};
    auto result = computeFieldsToInclude(fields_to_keep, fields_to_drop);

    EXPECT_FALSE(result.count("facilityName"));
    EXPECT_FALSE(result.count("severityName"));
    EXPECT_FALSE(result.count("severity")); /// matches sev?rit?
    EXPECT_TRUE(result.count("facility"));
    EXPECT_FALSE(result.count("appname")); /// app?ame matches and is dropped
    for (const auto & req : REQUIRED_FIELDS)
        EXPECT_TRUE(result.count(req));
}

/// ============================================================================
/// Property 13: Metrics Accuracy
/// ============================================================================

TEST(MetricsAccuracy, BytesTrackedAccurately)
{
    TestCounter counter;
    counter.addReadBytes(100);
    counter.addReadBytes(200);
    counter.addReadBytes(300);

    EXPECT_EQ(counter.readBytes(false), 600u);
}

TEST(MetricsAccuracy, RowsTrackedAccurately)
{
    TestCounter counter;
    for (int i = 0; i < 50; ++i)
        counter.addReadRows(1);

    EXPECT_EQ(counter.readRows(false), 50u);
}

TEST(MetricsAccuracy, FailuresTrackedAccurately)
{
    TestCounter counter;
    counter.addReadFailed(5);
    counter.addReadFailed(3);

    EXPECT_EQ(counter.readFailed(false), 8u);
}

TEST(MetricsAccuracy, CounterResetWorks)
{
    TestCounter counter;
    counter.addReadBytes(1000);
    counter.addReadRows(10);
    counter.addReadFailed(5);

    EXPECT_EQ(counter.readBytes(true), 1000u);
    EXPECT_EQ(counter.readRows(true), 10u);
    EXPECT_EQ(counter.readFailed(true), 5u);

    EXPECT_EQ(counter.readBytes(false), 0u);
    EXPECT_EQ(counter.readRows(false), 0u);
    EXPECT_EQ(counter.readFailed(false), 0u);
}

/// ============================================================================
/// Property 14: Event Time Mapping
/// ============================================================================

TEST(EventTimeMapping, ValidTimestampParsed)
{
    SyslogParser parser("UTC");
    std::string msg = "<34>1 2024-06-15T10:30:45Z testhost app 1234 MSG001 - Test";
    ParsedMessage result = parser.parse(msg, "192.168.1.1", 514);

    EXPECT_FALSE(result.parseFailed);
    EXPECT_GT(result.timestamp, 0);
}

TEST(EventTimeMapping, InvalidTimestampUsesReceiveTime)
{
    SyslogParser parser("UTC");

    auto before = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

    ParsedMessage result = parser.parse("garbage", "192.168.1.1", 514);

    auto after = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

    EXPECT_TRUE(result.parseFailed);
    EXPECT_GE(result.timestamp, before - 1000000);
    EXPECT_LE(result.timestamp, after + 1000000);
}

/// ============================================================================
/// Property 15 & 16: Schema Validation
/// ============================================================================

TEST(SchemaValidation, ValidSchemaAccepted)
{
    auto schema = generateValidSchema();
    auto [missing, type_mismatch] = validateSchema(schema);

    EXPECT_TRUE(missing.empty());
    EXPECT_TRUE(type_mismatch.empty());
}

TEST(SchemaValidation, MissingColumnDetected)
{
    auto schema = generateValidSchema();
    schema.erase("host");

    auto [missing, type_mismatch] = validateSchema(schema);

    ASSERT_EQ(missing.size(), 1u);
    EXPECT_EQ(missing[0], "host");
}

TEST(SchemaValidation, WrongTypeDetected)
{
    auto schema = generateValidSchema();
    schema["facility"] = std::make_shared<DataTypeString>(); // Wrong type

    auto [missing, type_mismatch] = validateSchema(schema);

    EXPECT_TRUE(missing.empty());
    ASSERT_EQ(type_mismatch.size(), 1u);
    EXPECT_EQ(type_mismatch[0], "facility");
}

TEST(SchemaValidation, EmptySchemaRejected)
{
    std::map<String, DataTypePtr> schema;
    auto [missing, type_mismatch] = validateSchema(schema);

    EXPECT_EQ(missing.size(), getRequiredColumns().size());
}

TEST(SchemaValidation, MultipleMissingColumnsDetected)
{
    std::map<String, DataTypePtr> schema;
    schema["_raw"] = std::make_shared<DataTypeString>();
    schema["_time"] = std::make_shared<DataTypeDateTime64>(6);

    auto [missing, type_mismatch] = validateSchema(schema);

    EXPECT_GE(missing.size(), 9u);
}

/// ============================================================================
/// SyslogFramer: Octet-count behavior
/// ============================================================================

TEST(SyslogFramer, ParsesCompleteOctetCountFrame)
{
    SyslogFramer framer(64);
    const std::string payload = "hello";
    std::string data = std::to_string(payload.size()) + " " + payload;
    ReadBufferFromMemory buf(data.data(), data.size());

    auto res = framer.extractMessage(buf);
    EXPECT_TRUE(res.complete);
    EXPECT_EQ(res.message, payload);
}

TEST(SyslogFramer, IncompleteOctetCountDoesNotAdvance)
{
    SyslogFramer framer(64);
    /// Prefix declares 5 bytes but only 2 are present
    std::string data = "5 he";
    ReadBufferFromMemory buf(data.data(), data.size());
    const auto * start = buf.position();

    auto res = framer.extractMessage(buf);
    EXPECT_FALSE(res.complete);
    /// Buffer cursor should remain at start because frame is incomplete
    EXPECT_EQ(buf.position(), start);
}

TEST(SyslogFramer, OversizeFrameIsSkippedAndNextFrameProcessed)
{
    SyslogFramer framer(8); /// Set small max to force oversize handling
    /// First frame declares 10 bytes (oversize), second is valid 5-byte frame
    std::string data = "10 0123456789";
    data += "5 hello\n";
    ReadBufferFromMemory buf(data.data(), data.size());

    auto res1 = framer.extractMessage(buf);
    EXPECT_FALSE(res1.complete); /// oversize frame skipped

    auto res2 = framer.extractMessage(buf);
    EXPECT_TRUE(res2.complete);
    EXPECT_EQ(res2.message, "hello");
}
