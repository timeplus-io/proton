#include <Common/tests/gtest_global_context.h>

#include <Common/Exception.h>
#include <Interpreters/Context.h>

#include <gtest/gtest.h>

namespace DB
{
namespace ErrorCodes
{
extern const int TCP_PORT_IS_NOT_AVAILABLE;
}
}

namespace
{
constexpr UInt16 TEST_PORT = 58021;
}

TEST(ExternalStreamPortRegistry, RegisterAndDeregisterTCPPort)
{
    auto context = DB::Context::createCopy(getContext().context);

    ASSERT_TRUE(context->isExternalTCPServerPortAvailable(TEST_PORT));
    context->registerExternalTCPServerPort(TEST_PORT);
    EXPECT_FALSE(context->isExternalTCPServerPortAvailable(TEST_PORT));

    EXPECT_TRUE(context->deregisterExternalTCPServerPort(TEST_PORT));
    EXPECT_TRUE(context->isExternalTCPServerPortAvailable(TEST_PORT));
    EXPECT_FALSE(context->deregisterExternalTCPServerPort(TEST_PORT));
}

TEST(ExternalStreamPortRegistry, DuplicateTCPPortIsRejected)
{
    auto context = DB::Context::createCopy(getContext().context);

    context->registerExternalTCPServerPort(TEST_PORT);
    try
    {
        context->registerExternalTCPServerPort(TEST_PORT);
        FAIL() << "Expected duplicate TCP port registration to throw";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::TCP_PORT_IS_NOT_AVAILABLE);
    }
    context->deregisterExternalTCPServerPort(TEST_PORT);
}

TEST(ExternalStreamPortRegistry, TCPAndUDPPortsUseSeparateNamespaces)
{
    auto context = DB::Context::createCopy(getContext().context);

    context->registerExternalServerPort(TEST_PORT, /*is_udp=*/true);
    EXPECT_FALSE(context->isExternalServerPortAvailable(TEST_PORT, /*is_udp=*/true));
    /// The same number is still available for TCP, and vice versa.
    EXPECT_TRUE(context->isExternalServerPortAvailable(TEST_PORT, /*is_udp=*/false));

    context->registerExternalServerPort(TEST_PORT, /*is_udp=*/false);
    EXPECT_FALSE(context->isExternalServerPortAvailable(TEST_PORT, /*is_udp=*/false));

    EXPECT_TRUE(context->deregisterExternalServerPort(TEST_PORT, /*is_udp=*/true));
    EXPECT_TRUE(context->deregisterExternalServerPort(TEST_PORT, /*is_udp=*/false));
}
