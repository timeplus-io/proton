#include <ExternalProtocols/Netflow/NetflowHandler.h>

#include <gtest/gtest.h>

#include <vector>

namespace DB::Netflow
{

namespace
{

NetflowInputConfigPtr makeConfig()
{
    return std::make_shared<NetflowInputConfig>();
}

}

TEST(NetflowHandler, DropsDeniedIpWithoutParsing)
{
    auto config = makeConfig();
    config->ip_denylist_regex = "^192\\.0\\.2\\.1$";
    auto counter = std::make_shared<ExternalStreamCounter>();
    auto filter = std::make_shared<NetflowAccessFilter>(*config);
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    std::vector<FlowRecord> records;

    NetflowHandler handler(
        config, counter, filter, cache, [&records](FlowRecord && record) { records.push_back(std::move(record)); }, nullptr);

    const char payload[2] = {0, 0};
    handler.handlePacket(payload, sizeof(payload), "192.0.2.1", 1234);

    EXPECT_TRUE(records.empty());
    EXPECT_EQ(counter->messagesDropped(false), 1u);
    EXPECT_EQ(counter->parseErrors(false), 0u);
    EXPECT_EQ(counter->readBytes(false), 0u);
}

TEST(NetflowHandler, CountsParseErrorsForMalformedPacket)
{
    auto config = makeConfig();
    auto counter = std::make_shared<ExternalStreamCounter>();
    auto filter = std::make_shared<NetflowAccessFilter>(*config);
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    std::vector<FlowRecord> records;

    NetflowHandler handler(
        config, counter, filter, cache, [&records](FlowRecord && record) { records.push_back(std::move(record)); }, nullptr);

    const char payload[1] = {0};
    handler.handlePacket(payload, sizeof(payload), "203.0.113.5", 2055);

    EXPECT_TRUE(records.empty());
    EXPECT_EQ(counter->messagesDropped(false), 0u);
    EXPECT_EQ(counter->parseErrors(false), 1u);
    EXPECT_EQ(counter->readBytes(false), 1u);
}

TEST(NetflowHandler, DropsOversizedPacket)
{
    auto config = makeConfig();
    config->max_message_size = 1;
    auto counter = std::make_shared<ExternalStreamCounter>();
    auto filter = std::make_shared<NetflowAccessFilter>(*config);
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    std::vector<FlowRecord> records;

    NetflowHandler handler(
        config, counter, filter, cache, [&records](FlowRecord && record) { records.push_back(std::move(record)); }, nullptr);

    const char payload[2] = {0, 0};
    handler.handlePacket(payload, sizeof(payload), "203.0.113.6", 2055);

    EXPECT_TRUE(records.empty());
    EXPECT_EQ(counter->messagesDropped(false), 1u);
    EXPECT_EQ(counter->parseErrors(false), 0u);
    EXPECT_EQ(counter->readBytes(false), 0u);
}

TEST(NetflowHandler, DropsUnsupportedVersionPacket)
{
    auto config = makeConfig();
    auto counter = std::make_shared<ExternalStreamCounter>();
    auto filter = std::make_shared<NetflowAccessFilter>(*config);
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    std::vector<FlowRecord> records;

    NetflowHandler handler(
        config, counter, filter, cache, [&records](FlowRecord && record) { records.push_back(std::move(record)); }, nullptr);

    const char payload[2] = {0, 99};
    handler.handlePacket(payload, sizeof(payload), "203.0.113.7", 2055);

    EXPECT_TRUE(records.empty());
    EXPECT_EQ(counter->messagesDropped(false), 1u);
    EXPECT_EQ(counter->parseErrors(false), 0u);
    EXPECT_EQ(counter->readBytes(false), 2u);
}

}
