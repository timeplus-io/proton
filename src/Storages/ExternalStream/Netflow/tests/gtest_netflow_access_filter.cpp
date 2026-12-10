#include <Storages/ExternalStream/Netflow/NetflowAccessFilter.h>

#include <gtest/gtest.h>

namespace DB::Netflow
{

TEST(NetflowAccessFilter, DefaultAllowsAll)
{
    NetflowInputConfig config;
    NetflowAccessFilter filter(config);

    EXPECT_TRUE(filter.isAllowed("192.168.1.1"));
    EXPECT_TRUE(filter.isAllowed("10.0.0.1"));
    EXPECT_TRUE(filter.isAllowed("8.8.8.8"));
}

TEST(NetflowAccessFilter, ExactAllowlistMatch)
{
    NetflowInputConfig config;
    config.ip_allowlist_regex = "192\\.168\\.1\\.1";
    NetflowAccessFilter filter(config);

    EXPECT_TRUE(filter.isAllowed("192.168.1.1"));
    EXPECT_FALSE(filter.isAllowed("192.168.1.2"));
    EXPECT_FALSE(filter.isAllowed("10.0.0.1"));
}

TEST(NetflowAccessFilter, DenylistBlocksMatch)
{
    NetflowInputConfig config;
    config.ip_denylist_regex = "^203\\.0\\.113\\.5$";
    NetflowAccessFilter filter(config);

    EXPECT_TRUE(filter.isDenied("203.0.113.5"));
    EXPECT_FALSE(filter.isDenied("203.0.113.6"));
}

}
