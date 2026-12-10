#include <Core/Streaming/SubstreamID.h>

#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <gtest/gtest.h>

#include <limits>

using namespace DB;
using namespace DB::Streaming;

TEST(SubstreamID, InvalidSubstreamIdIsZero)
{
    EXPECT_EQ(INVALID_SUBSTREAM_ID.items[0], 0u);
    EXPECT_EQ(INVALID_SUBSTREAM_ID.items[1], 0u);
}

TEST(SubstreamID, DefaultConstructedEqualsInvalid)
{
    SubstreamID id{};
    EXPECT_EQ(id, INVALID_SUBSTREAM_ID);
}

TEST(SubstreamID, TwoDefaultConstructedAreEqual)
{
    SubstreamID a{};
    SubstreamID b{};
    EXPECT_EQ(a, b);
}

TEST(SubstreamID, NonZeroIdNotEqualToInvalid)
{
    SubstreamID id;
    id.items[0] = 42;
    id.items[1] = 0;
    EXPECT_NE(id, INVALID_SUBSTREAM_ID);
}

TEST(SubstreamID, SerializeDeserializeRoundTrip)
{
    SubstreamID original;
    original.items[0] = 0xDEADBEEF12345678ULL;
    original.items[1] = 0xCAFEBABE87654321ULL;

    WriteBufferFromOwnString wb;
    serialize(original, wb);
    wb.finalize();

    SubstreamID restored{};
    ReadBufferFromString rb(wb.str());
    deserialize(restored, rb);

    EXPECT_EQ(restored.items[0], original.items[0]);
    EXPECT_EQ(restored.items[1], original.items[1]);
}

TEST(SubstreamID, SerializeDeserializeInvalidId)
{
    WriteBufferFromOwnString wb;
    serialize(INVALID_SUBSTREAM_ID, wb);
    wb.finalize();

    SubstreamID restored;
    restored.items[0] = 99;
    restored.items[1] = 99;

    ReadBufferFromString rb(wb.str());
    deserialize(restored, rb);

    EXPECT_EQ(restored, INVALID_SUBSTREAM_ID);
}

TEST(SubstreamID, SerializeDeserializeMaxValues)
{
    SubstreamID original;
    original.items[0] = std::numeric_limits<UInt64>::max();
    original.items[1] = std::numeric_limits<UInt64>::max();

    WriteBufferFromOwnString wb;
    serialize(original, wb);
    wb.finalize();

    SubstreamID restored{};
    ReadBufferFromString rb(wb.str());
    deserialize(restored, rb);

    EXPECT_EQ(restored.items[0], original.items[0]);
    EXPECT_EQ(restored.items[1], original.items[1]);
}

TEST(SubstreamID, FmtFormatter)
{
    SubstreamID id;
    id.items[0] = 1;
    id.items[1] = 2;

    std::string formatted = fmt::format("{}", id);
    /// Format is "{items[0]-items[1]}"
    EXPECT_FALSE(formatted.empty());
    EXPECT_NE(formatted.find("1"), std::string::npos);
    EXPECT_NE(formatted.find("2"), std::string::npos);
    EXPECT_NE(formatted.find("-"), std::string::npos);
}

TEST(SubstreamID, FmtFormatterInvalidId)
{
    std::string formatted = fmt::format("{}", INVALID_SUBSTREAM_ID);
    EXPECT_FALSE(formatted.empty());
    EXPECT_NE(formatted.find("0"), std::string::npos);
}

TEST(SubstreamID, SerializedSizeIsFixed)
{
    SubstreamID a;
    a.items[0] = 1;
    a.items[1] = 2;

    SubstreamID b;
    b.items[0] = std::numeric_limits<UInt64>::max();
    b.items[1] = std::numeric_limits<UInt64>::max();

    WriteBufferFromOwnString wa;
    serialize(a, wa);
    wa.finalize();

    WriteBufferFromOwnString wb;
    serialize(b, wb);
    wb.finalize();

    /// Binary serialization of two UInt64 values should always be 16 bytes
    EXPECT_EQ(wa.str().size(), 16u);
    EXPECT_EQ(wa.str().size(), wb.str().size());
}
