#include <ExternalProtocols/Syslog/SyslogHandler.h>
#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/Syslog/SyslogAccessFilter.h>

#include <IO/ReadBufferFromString.h>

#include <gtest/gtest.h>

using namespace DB;
using namespace DB::Syslog;

namespace
{

SyslogInputConfigPtr makeConfig()
{
    auto cfg = std::make_shared<SyslogInputConfig>();
    cfg->max_message_size = 1024;
    cfg->max_connections_per_ip = 1;
    return cfg;
}

struct CapturedMessage
{
    ParsedMessage msg;
    String ip;
    UInt16 port = 0;
    bool is_udp = false;
};

class SyslogHandlerTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        config = makeConfig();
        counter = std::make_shared<ExternalStreamCounter>();
        access_filter = std::make_shared<SyslogAccessFilter>(*config);
        rebuildHandler();
    }

    void rebuildHandler()
    {
        handler = std::make_shared<SyslogHandler>(
            config,
            counter,
            access_filter,
            [this](ParsedMessage && msg, const String & ip, UInt16 port, bool is_udp) {
                CapturedMessage captured;
                captured.msg = std::move(msg);
                captured.ip = ip;
                captured.port = port;
                captured.is_udp = is_udp;
                captured_messages.push_back(std::move(captured));
            },
            nullptr);
    }

    SyslogInputConfigPtr config;
    ExternalStreamCounterPtr counter;
    std::shared_ptr<SyslogAccessFilter> access_filter;
    std::shared_ptr<SyslogHandler> handler;
    std::vector<CapturedMessage> captured_messages;
};

TEST_F(SyslogHandlerTest, TcpHandlesNewlineFramedMessages)
{
    String msg1 = "<34>1 2023-01-01T00:00:00Z host app - - - first";
    String msg2 = "<35>1 2023-01-01T00:00:01Z host app - - - second";
    String stream = msg1 + "\n" + msg2 + "\n";
    ReadBufferFromString buf(stream);

    handler->handleTCP(buf, "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 2u);
    EXPECT_EQ(captured_messages[0].msg.raw, msg1);
    EXPECT_EQ(captured_messages[1].msg.raw, msg2);
    EXPECT_FALSE(captured_messages[0].msg.parseFailed);
    EXPECT_FALSE(captured_messages[1].msg.parseFailed);
}

TEST_F(SyslogHandlerTest, TcpHandlesOctetCountFraming)
{
    String framed = "5 hello6 world!";
    ReadBufferFromString buf(framed);

    handler->handleTCP(buf, "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 2u);
    EXPECT_EQ(captured_messages[0].msg.raw, "hello");
    EXPECT_EQ(captured_messages[1].msg.raw, "world!");
}

TEST_F(SyslogHandlerTest, UdpRespectsDenyList)
{
    config->ip_denylist_regex = "^192\\.0\\.2\\.1$";
    access_filter = std::make_shared<SyslogAccessFilter>(*config);
    rebuildHandler();

    handler->handleUDPPacket("<34>1 2023-01-01T00:00:00Z host app - - - blocked", "192.0.2.1", 514);

    EXPECT_TRUE(captured_messages.empty());
}

TEST_F(SyslogHandlerTest, PerIpConnectionLimitEnforcedAndReleased)
{
    config->max_connections_per_ip = 1;

    EXPECT_TRUE(handler->tryAcquireConnection("10.0.0.1"));
    EXPECT_FALSE(handler->tryAcquireConnection("10.0.0.1"));

    handler->releaseConnection("10.0.0.1");
    EXPECT_TRUE(handler->tryAcquireConnection("10.0.0.1"));
}

TEST_F(SyslogHandlerTest, DropsOversizedUdpPacket)
{
    config->max_message_size = 5;

    handler->handleUDPPacket("123456", "10.0.0.1", 514);

    EXPECT_TRUE(captured_messages.empty());
    auto counters = counter->getCounters();
    EXPECT_EQ(counters["MessagesDropped"], 1u);
}

TEST_F(SyslogHandlerTest, UdpSplitsMultiLineByDefault)
{
    handler->handleUDPPacket("first\nsecond\nthird", "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 3u);
    EXPECT_EQ(captured_messages[0].msg.raw, "first");
    EXPECT_EQ(captured_messages[1].msg.raw, "second");
    EXPECT_EQ(captured_messages[2].msg.raw, "third");
}

TEST_F(SyslogHandlerTest, UdpTreatsPacketAsSingleMessageWhenEnabled)
{
    config->single_msg_per_udp = true;
    rebuildHandler();

    handler->handleUDPPacket("first\nsecond\nthird", "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 1u);
    EXPECT_EQ(captured_messages[0].msg.raw, "first\nsecond\nthird");
}

TEST_F(SyslogHandlerTest, ParsesValidRfc3164Message)
{
    handler->handleUDPPacket("<34>Oct 11 22:14:15 host app: hello world", "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_FALSE(msg.parseFailed);
    EXPECT_EQ(msg.host, "host");
    EXPECT_EQ(msg.appname, "app");
    EXPECT_EQ(msg.message, "hello world");
    EXPECT_EQ(getFacilityName(msg.facility), "auth"); /// PRI 34 -> facility auth
    EXPECT_EQ(getSeverityName(msg.severity), "crit");
}

TEST_F(SyslogHandlerTest, RejectsHyphenTagWhenDisabled)
{
    handler->handleUDPPacket("<34>Oct 11 22:14:15 host my-app[42]: hello", "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_EQ(msg.appname, "my");
    EXPECT_TRUE(msg.procid.empty());
    EXPECT_EQ(msg.message, "-app[42]: hello");
}

TEST_F(SyslogHandlerTest, AllowsHyphenTagAndProcidWhenEnabled)
{
    config->allow_nonstandard_appname = true;
    rebuildHandler();

    handler->handleUDPPacket("<34>Oct 11 22:14:15 host my-app[42]: hello", "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_EQ(msg.appname, "my-app");
    EXPECT_EQ(msg.procid, "42");
    EXPECT_EQ(msg.message, "hello");
}

TEST_F(SyslogHandlerTest, OtherSymbolsStillTerminateTagWhenHyphenAllowed)
{
    config->allow_nonstandard_appname = true;
    rebuildHandler();

    handler->handleUDPPacket("<34>Oct 11 22:14:15 host my$app: hello", "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_EQ(msg.appname, "my");
    EXPECT_TRUE(msg.procid.empty());
    EXPECT_EQ(msg.message, "$app: hello");
}

TEST_F(SyslogHandlerTest, ExtractsProcidFromContentDigits)
{
    handler->handleUDPPacket("<34>Oct 11 22:14:15 host app: 123 start", "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_EQ(msg.appname, "app");
    EXPECT_EQ(msg.procid, "123");
    EXPECT_EQ(msg.message, "start");
}

TEST_F(SyslogHandlerTest, ExtractsProcidFromBracketContent)
{
    handler->handleUDPPacket("<34>Oct 11 22:14:15 host app: [987] start", "10.0.0.1", 514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_EQ(msg.appname, "app");
    EXPECT_EQ(msg.procid, "987");
    EXPECT_EQ(msg.message, "start");
}

TEST_F(SyslogHandlerTest, MarksMalformedRfc3164TimestampAsFailure)
{
    handler->handleUDPPacket("<34>Oct 11 22:1415 host app: partial-frame", "127.0.0.1", 10514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_TRUE(msg.parseFailed);
    EXPECT_EQ(msg.raw, "<34>Oct 11 22:1415 host app: partial-frame");
    EXPECT_EQ(msg.host, "127.0.0.1");
}

TEST_F(SyslogHandlerTest, MarksOutOfRangeRfc3164TimestampAsFailure)
{
    handler->handleUDPPacket("<34>Oct 11 25:00:00 host app: bad-time", "127.0.0.1", 10514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_TRUE(msg.parseFailed);
    EXPECT_EQ(msg.raw, "<34>Oct 11 25:00:00 host app: bad-time");
    EXPECT_EQ(msg.host, "127.0.0.1");
}

TEST_F(SyslogHandlerTest, MarksMissingTimestampAsFailure)
{
    handler->handleUDPPacket("<34>u1 msg1", "127.0.0.1", 10514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_TRUE(msg.parseFailed);
    EXPECT_EQ(msg.raw, "<34>u1 msg1");
    EXPECT_EQ(msg.host, "127.0.0.1");
}

TEST_F(SyslogHandlerTest, MarksNonSyslogPayloadAsFailure)
{
    handler->handleUDPPacket("line without pri", "127.0.0.1", 10514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_TRUE(msg.parseFailed);
    EXPECT_EQ(msg.raw, "line without pri");
    EXPECT_EQ(msg.host, "127.0.0.1");
}

TEST_F(SyslogHandlerTest, MarksBinaryPayloadWithPriAsFailure)
{
    String payload = "<34>\x01\x02\x03garbage";
    handler->handleUDPPacket(payload, "127.0.0.1", 10514);

    ASSERT_EQ(captured_messages.size(), 1u);
    const auto & msg = captured_messages[0].msg;
    EXPECT_TRUE(msg.parseFailed);
    EXPECT_EQ(msg.raw, payload);
    EXPECT_EQ(msg.host, "127.0.0.1");
}

}
