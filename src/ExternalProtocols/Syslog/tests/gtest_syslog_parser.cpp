/// Generate valid RFC 5424 messages, verify all fields extracted correctly
/// Generate valid RFC 3164 messages, verify all fields extracted correctly

#include <ExternalProtocols/Syslog/SyslogParser.h>
#include <ExternalProtocols/Syslog/SyslogTypes.h>

#include <gtest/gtest.h>

#include <random>
#include <sstream>
#include <vector>

using namespace DB::Syslog;

namespace
{

/// Test data generator for RFC 5424 messages
struct RFC5424TestCase
{
    String raw;
    Int32 expected_facility;
    Int32 expected_severity;
    String expected_host;
    String expected_appname;
    String expected_procid;
    String expected_msgid;
    String expected_message;
    std::map<String, String> expected_sd;
};

/// Generate RFC 5424 test cases with various field combinations
std::vector<RFC5424TestCase> generateRFC5424TestCases()
{
    std::vector<RFC5424TestCase> cases;

    /// Basic message with all fields
    cases.push_back({
        "<34>1 2003-10-11T22:14:15.003Z mymachine.example.com su - ID47 - 'su root' failed",
        4,  /// facility = 34/8 = 4 (auth)
        2,  /// severity = 34%8 = 2 (crit)
        "mymachine.example.com",
        "su",
        "",  /// NILVALUE
        "ID47",
        "'su root' failed",
        {}
    });

    /// Message with structured data
    cases.push_back({
        R"(<165>1 2003-08-24T05:14:15.000003-07:00 192.0.2.1 myproc 8710 - [exampleSDID@32473 iut="3" eventSource="Application" eventID="1011"] An application event log entry)",
        20,  /// facility = 165/8 = 20 (local4)
        5,   /// severity = 165%8 = 5 (notice)
        "192.0.2.1",
        "myproc",
        "8710",
        "",
        "An application event log entry",
        {{"exampleSDID@32473.iut", "3"}, {"exampleSDID@32473.eventSource", "Application"}, {"exampleSDID@32473.eventID", "1011"}}
    });

    /// Message with NILVALUE timestamp
    cases.push_back({
        "<13>1 - myhostname myapp 12345 MSGID001 - Test message",
        1,  /// facility = 13/8 = 1 (user)
        5,  /// severity = 13%8 = 5 (notice)
        "myhostname",
        "myapp",
        "12345",
        "MSGID001",
        "Test message",
        {}
    });

    /// Message with all NILVALUES except PRI and VERSION
    cases.push_back({
        "<0>1 - - - - - - Kernel message",
        0,  /// facility = 0 (kern)
        0,  /// severity = 0 (emerg)
        "",
        "",
        "",
        "",
        "Kernel message",
        {}
    });

    /// Message with multiple SD elements
    cases.push_back({
        R"(<134>1 2023-06-15T10:30:00Z server1 app1 - - [origin ip="192.168.1.1"][meta sequenceId="1"] Multi SD test)",
        16,  /// facility = 134/8 = 16 (local0)
        6,   /// severity = 134%8 = 6 (info)
        "server1",
        "app1",
        "",
        "",
        "Multi SD test",
        {{"origin.ip", "192.168.1.1"}, {"meta.sequenceId", "1"}}
    });

    /// Message with positive timezone offset
    cases.push_back({
        "<14>1 2023-01-15T08:30:00+05:30 host1 daemon - - - Daemon started",
        1,  /// facility = 14/8 = 1 (user)
        6,  /// severity = 14%8 = 6 (info)
        "host1",
        "daemon",
        "",
        "",
        "Daemon started",
        {}
    });

    /// Message with fractional seconds
    cases.push_back({
        "<86>1 2023-12-25T12:00:00.123456Z xmas-server santa 1225 GIFT - Delivering presents",
        10,  /// facility = 86/8 = 10 (authpriv)
        6,   /// severity = 86%8 = 6 (info)
        "xmas-server",
        "santa",
        "1225",
        "GIFT",
        "Delivering presents",
        {}
    });

    /// Message with escaped characters in SD
    cases.push_back({
        R"(<134>1 2023-06-15T10:30:00Z server1 app1 - - [test key="value with \"quotes\" and \\backslash"] Escape test)",
        16,  /// facility = 134/8 = 16 (local0)
        6,   /// severity = 134%8 = 6 (info)
        "server1",
        "app1",
        "",
        "",
        "Escape test",
        {{"test.key", "value with \"quotes\" and \\backslash"}}
    });

    return cases;
}

/// Test data generator for RFC 3164 messages
struct RFC3164TestCase
{
    String raw;
    Int32 expected_facility;
    Int32 expected_severity;
    String expected_host;
    String expected_appname;
    String expected_procid;
    String expected_message;
};

std::vector<RFC3164TestCase> generateRFC3164TestCases()
{
    std::vector<RFC3164TestCase> cases;

    /// Basic message
    cases.push_back({
        "<34>Oct 11 22:14:15 mymachine su: 'su root' failed for lonvick on /dev/pts/8",
        4,  /// facility = 34/8 = 4 (auth)
        2,  /// severity = 34%8 = 2 (crit)
        "mymachine",
        "su",
        "",
        "'su root' failed for lonvick on /dev/pts/8"
    });

    /// Message with process ID
    cases.push_back({
        "<13>Nov  5 08:30:00 server1 sshd[12345]: Accepted password for user from 192.168.1.1",
        1,  /// facility = 13/8 = 1 (user)
        5,  /// severity = 13%8 = 5 (notice)
        "server1",
        "sshd",
        "12345",
        "Accepted password for user from 192.168.1.1"
    });

    /// Message with single-digit day
    cases.push_back({
        "<86>Jan  1 00:00:00 newyear celebration[1]: Happy New Year!",
        10,  /// facility = 86/8 = 10 (authpriv)
        6,   /// severity = 86%8 = 6 (info)
        "newyear",
        "celebration",
        "1",
        "Happy New Year!"
    });

    /// Kernel message
    cases.push_back({
        "<0>Dec 25 12:00:00 kernel kernel: System boot complete",
        0,  /// facility = 0 (kern)
        0,  /// severity = 0 (emerg)
        "kernel",
        "kernel",
        "",
        "System boot complete"
    });

    /// Message with IP as hostname
    cases.push_back({
        "<134>Mar 15 14:30:45 192.168.1.100 myapp: Application started",
        16,  /// facility = 134/8 = 16 (local0)
        6,   /// severity = 134%8 = 6 (info)
        "192.168.1.100",
        "myapp",
        "",
        "Application started"
    });

    return cases;
}

}

class RFC5424ParserTest : public ::testing::TestWithParam<RFC5424TestCase>
{
};

/// Property test: For any valid RFC 5424 message, all fields are extracted correctly
TEST_P(RFC5424ParserTest, FieldExtraction)
{
    const auto & test_case = GetParam();
    SyslogParser parser("UTC");

    ParsedMessage result = parser.parse(test_case.raw, "127.0.0.1", 514);

    EXPECT_FALSE(result.parseFailed) << "Parse should succeed for: " << test_case.raw;
    EXPECT_EQ(result.facility, test_case.expected_facility);
    EXPECT_EQ(result.severity, test_case.expected_severity);
    EXPECT_EQ(result.host, test_case.expected_host);
    EXPECT_EQ(result.appname, test_case.expected_appname);
    EXPECT_EQ(result.procid, test_case.expected_procid);
    EXPECT_EQ(result.msgid, test_case.expected_msgid);
    EXPECT_EQ(result.message, test_case.expected_message);
    EXPECT_EQ(result.raw, test_case.raw);

    /// Verify structured data
    EXPECT_EQ(result.structuredData.size(), test_case.expected_sd.size());
    for (const auto & [key, value] : test_case.expected_sd)
    {
        auto it = result.structuredData.find(key);
        ASSERT_NE(it, result.structuredData.end()) << "Missing SD key: " << key;
        EXPECT_EQ(it->second, value) << "SD value mismatch for key: " << key;
    }

    /// Verify facility/severity names derived from PRI
    EXPECT_EQ(getFacilityName(test_case.expected_facility), getFacilityName(result.facility));
    EXPECT_EQ(getSeverityName(test_case.expected_severity), getSeverityName(result.severity));
}

INSTANTIATE_TEST_SUITE_P(
    RFC5424Messages,
    RFC5424ParserTest,
    ::testing::ValuesIn(generateRFC5424TestCases())
);

class RFC3164ParserTest : public ::testing::TestWithParam<RFC3164TestCase>
{
};

/// Property test: For any valid RFC 3164 message, all applicable fields are extracted correctly
TEST_P(RFC3164ParserTest, FieldExtraction)
{
    const auto & test_case = GetParam();
    SyslogParser parser("UTC");

    ParsedMessage result = parser.parse(test_case.raw, "127.0.0.1", 514);

    EXPECT_FALSE(result.parseFailed) << "Parse should succeed for: " << test_case.raw;
    EXPECT_EQ(result.facility, test_case.expected_facility);
    EXPECT_EQ(result.severity, test_case.expected_severity);
    EXPECT_EQ(result.host, test_case.expected_host);
    EXPECT_EQ(result.appname, test_case.expected_appname);
    EXPECT_EQ(result.procid, test_case.expected_procid);
    EXPECT_EQ(result.message, test_case.expected_message);
    EXPECT_EQ(result.raw, test_case.raw);

    /// RFC 3164 doesn't have msgid or structured data
    EXPECT_TRUE(result.msgid.empty());
    EXPECT_TRUE(result.structuredData.empty());

    /// Verify facility/severity names derived from PRI
    EXPECT_EQ(getFacilityName(test_case.expected_facility), getFacilityName(result.facility));
    EXPECT_EQ(getSeverityName(test_case.expected_severity), getSeverityName(result.severity));
}

INSTANTIATE_TEST_SUITE_P(
    RFC3164Messages,
    RFC3164ParserTest,
    ::testing::ValuesIn(generateRFC3164TestCases())
);

/// Note: Parse failure handling tests are in gtest_syslog_parse_failure.cpp (Property 10)
/// Note: Raw message preservation tests are in gtest_syslog_raw_preservation.cpp (Property 7)
