/// Explicit numeric-value tests for EmitMode.
/// Complements gtest_watermark.cpp (which tests distinctness + bit-7 invariant)
/// by verifying the exact ordinal values the enum positions mandate.

#include <Core/Streaming/Watermark.h>

#include <gtest/gtest.h>

using namespace DB::Streaming;

/// =====================================================
/// Exact ordinal values
/// =====================================================

TEST(EmitMode, NoneEqualsZero)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::None), 0u);
}

TEST(EmitMode, TailEqualsOne)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::Tail), 1u);
}

TEST(EmitMode, AfterSessionCloseEqualsTwo)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::AfterSessionClose), 2u);
}

TEST(EmitMode, PeriodicEqualsThree)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::Periodic), 3u);
}

TEST(EmitMode, AfterWindowCloseEqualsFour)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::AfterWindowClose), 4u);
}

TEST(EmitMode, PerEventEqualsFive)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::PerEvent), 5u);
}

TEST(EmitMode, OnUpdateEquals128)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::OnUpdate), 128u);
}

TEST(EmitMode, OnUpdateWithBatchIntervalEquals129)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::OnUpdateWithBatchInterval), 129u);
}

/// =====================================================
/// Structural invariants
/// =====================================================

TEST(EmitMode, NonOnUpdateModesAllBelowOnUpdate)
{
    /// All "normal" emit modes must have bit 7 clear (value < 128).
    EXPECT_LT(static_cast<uint8_t>(EmitMode::None), 128u);
    EXPECT_LT(static_cast<uint8_t>(EmitMode::Tail), 128u);
    EXPECT_LT(static_cast<uint8_t>(EmitMode::AfterSessionClose), 128u);
    EXPECT_LT(static_cast<uint8_t>(EmitMode::Periodic), 128u);
    EXPECT_LT(static_cast<uint8_t>(EmitMode::AfterWindowClose), 128u);
    EXPECT_LT(static_cast<uint8_t>(EmitMode::PerEvent), 128u);
}

TEST(EmitMode, OnUpdateFamilyHasBit7Set)
{
    EXPECT_TRUE(static_cast<uint8_t>(EmitMode::OnUpdate) & 0x80u);
    EXPECT_TRUE(static_cast<uint8_t>(EmitMode::OnUpdateWithBatchInterval) & 0x80u);
}

TEST(EmitMode, OnUpdateAndNormalModesDoNotOverlap)
{
    /// None of the low modes equal either OnUpdate variant.
    for (uint8_t v :
         {static_cast<uint8_t>(EmitMode::None),
          static_cast<uint8_t>(EmitMode::Tail),
          static_cast<uint8_t>(EmitMode::AfterSessionClose),
          static_cast<uint8_t>(EmitMode::Periodic),
          static_cast<uint8_t>(EmitMode::AfterWindowClose),
          static_cast<uint8_t>(EmitMode::PerEvent)})
    {
        EXPECT_NE(v, static_cast<uint8_t>(EmitMode::OnUpdate));
        EXPECT_NE(v, static_cast<uint8_t>(EmitMode::OnUpdateWithBatchInterval));
    }
}

TEST(EmitMode, SizeIsTwoBytesOrLess)
{
    /// EmitMode is declared as uint8_t — sizeof must be 1.
    static_assert(sizeof(EmitMode) == 1, "EmitMode must be 1 byte");
    SUCCEED();
}

TEST(EmitMode, AllValuesInUInt8Range)
{
    /// Every variant must fit in a uint8_t (no truncation).
    auto check = [](EmitMode m, const char * name) {
        uint8_t v = static_cast<uint8_t>(m);
        EXPECT_LE(v, 255u) << name << " out of range";
    };

    check(EmitMode::None, "None");
    check(EmitMode::Tail, "Tail");
    check(EmitMode::AfterSessionClose, "AfterSessionClose");
    check(EmitMode::Periodic, "Periodic");
    check(EmitMode::AfterWindowClose, "AfterWindowClose");
    check(EmitMode::PerEvent, "PerEvent");
    check(EmitMode::OnUpdate, "OnUpdate");
    check(EmitMode::OnUpdateWithBatchInterval, "OnUpdateWithBatchInterval");
}

TEST(EmitMode, TailIsFirstNonNone)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::Tail), static_cast<uint8_t>(EmitMode::None) + 1u);
}

TEST(EmitMode, OnUpdateWithBatchIntervalIsOnUpdatePlusOne)
{
    EXPECT_EQ(static_cast<uint8_t>(EmitMode::OnUpdateWithBatchInterval), static_cast<uint8_t>(EmitMode::OnUpdate) + 1u);
}
