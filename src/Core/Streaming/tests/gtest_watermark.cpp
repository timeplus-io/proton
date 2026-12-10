#include <Core/Streaming/Watermark.h>

#include <limits>
#include <gtest/gtest.h>

using namespace DB::Streaming;

TEST(Watermark, InvalidWatermarkIsMinInt64)
{
    EXPECT_EQ(INVALID_WATERMARK, std::numeric_limits<Int64>::min());
}

TEST(Watermark, MinWatermarkIsOneAboveInvalid)
{
    EXPECT_EQ(MIN_WATERMARK, std::numeric_limits<Int64>::min() + 1);
}

TEST(Watermark, TimeoutWatermarkIsMaxInt64)
{
    EXPECT_EQ(TIMEOUT_WATERMARK, std::numeric_limits<Int64>::max());
}

TEST(Watermark, Ordering)
{
    EXPECT_LT(INVALID_WATERMARK, MIN_WATERMARK);
    EXPECT_LT(MIN_WATERMARK, TIMEOUT_WATERMARK);
    EXPECT_LT(INVALID_WATERMARK, TIMEOUT_WATERMARK);
}

TEST(Watermark, NormalTimestampBetweenBounds)
{
    /// Unix epoch 0 (1970-01-01) sits strictly between MIN and TIMEOUT
    Int64 epoch_zero = 0;
    EXPECT_GT(epoch_zero, INVALID_WATERMARK);
    EXPECT_GT(epoch_zero, MIN_WATERMARK);
    EXPECT_LT(epoch_zero, TIMEOUT_WATERMARK);
}

TEST(Watermark, PreEpochTimestampIsValid)
{
    /// Negative timestamps (before 1970) are above MIN_WATERMARK
    Int64 pre_epoch = -1000;
    EXPECT_GT(pre_epoch, INVALID_WATERMARK);
    EXPECT_GT(pre_epoch, MIN_WATERMARK);
}

TEST(Watermark, InvalidDistinctFromMinAndTimeout)
{
    EXPECT_NE(INVALID_WATERMARK, MIN_WATERMARK);
    EXPECT_NE(INVALID_WATERMARK, TIMEOUT_WATERMARK);
    EXPECT_NE(MIN_WATERMARK, TIMEOUT_WATERMARK);
}

TEST(EmitMode, EnumValuesDistinct)
{
    EXPECT_NE(static_cast<uint8_t>(EmitMode::None), static_cast<uint8_t>(EmitMode::Tail));
    EXPECT_NE(static_cast<uint8_t>(EmitMode::Tail), static_cast<uint8_t>(EmitMode::Periodic));
    EXPECT_NE(static_cast<uint8_t>(EmitMode::Periodic), static_cast<uint8_t>(EmitMode::AfterWindowClose));
    EXPECT_NE(static_cast<uint8_t>(EmitMode::AfterWindowClose), static_cast<uint8_t>(EmitMode::PerEvent));
    EXPECT_NE(static_cast<uint8_t>(EmitMode::AfterSessionClose), static_cast<uint8_t>(EmitMode::AfterWindowClose));
}

TEST(EmitMode, NoneIsZero)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::None), 0u);
}

TEST(EmitMode, OnUpdateHasBit7Set)
{
    /// OnUpdate is 1u << 7 = 128
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::OnUpdate), 128u);
}

TEST(EmitMode, OnUpdateWithBatchIntervalIsOneMoreThanOnUpdate)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::OnUpdateWithBatchInterval), static_cast<uint8_t>(EmitMode::OnUpdate) + 1u);
}
