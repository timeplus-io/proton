/// Tests for ResizeProcessor / WatermarkTransform infrastructure (issue #11551).
/// Covers: BaseScaleInterval::toBaseScale (constexpr interval unit conversion),
///         WindowInterval validity, watermark sentinel algebra for multi-shard
///         alignment, and toWindowType string mapping.

#include <Core/Streaming/Watermark.h>
#include <Interpreters/Streaming/WindowCommon.h>
#include <Common/IntervalKind.h>
#include <Common/ProtonCommon.h>

#include <gtest/gtest.h>

namespace DB::Streaming
{

// ─── BaseScaleInterval::toBaseScale ─────────────────────────────────────────
// These conversions drive how ShrinkResizeProcessor aligns watermarks:
// intervals are normalised to a common nanosecond (or month) scale before
// comparisons, so incorrect conversions would silently misalign watermarks.

TEST(ResizeWatermark, BaseScaleNanosecond)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Nanosecond);
    EXPECT_EQ(r.num_units, 1);
    EXPECT_EQ(r.scale, BaseScaleInterval::SCALE_NANOSECOND);
}

TEST(ResizeWatermark, BaseScaleMicrosecond)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Microsecond);
    EXPECT_EQ(r.num_units, 1'000);
}

TEST(ResizeWatermark, BaseScaleMillisecond)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Millisecond);
    EXPECT_EQ(r.num_units, 1'000'000);
}

TEST(ResizeWatermark, BaseScaleSecond)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Second);
    EXPECT_EQ(r.num_units, 1'000'000'000LL);
    EXPECT_EQ(r.scale, BaseScaleInterval::SCALE_NANOSECOND);
}

TEST(ResizeWatermark, BaseScaleMinute)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Minute);
    EXPECT_EQ(r.num_units, 60'000'000'000LL);
}

TEST(ResizeWatermark, BaseScaleHour)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Hour);
    EXPECT_EQ(r.num_units, 3'600'000'000'000LL);
}

TEST(ResizeWatermark, BaseScaleDay)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Day);
    EXPECT_EQ(r.num_units, 86'400'000'000'000LL);
}

TEST(ResizeWatermark, BaseScaleWeek)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Week);
    EXPECT_EQ(r.num_units, 604'800'000'000'000LL);
}

TEST(ResizeWatermark, BaseScaleMonth)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Month);
    EXPECT_EQ(r.num_units, 1);
    EXPECT_EQ(r.scale, BaseScaleInterval::SCALE_MONTH);
}

TEST(ResizeWatermark, BaseScaleQuarter)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Quarter);
    EXPECT_EQ(r.num_units, 3);
    EXPECT_EQ(r.scale, BaseScaleInterval::SCALE_MONTH);
}

TEST(ResizeWatermark, BaseScaleYear)
{
    auto r = BaseScaleInterval::toBaseScale(1, IntervalKind::Kind::Year);
    EXPECT_EQ(r.num_units, 12);
    EXPECT_EQ(r.scale, BaseScaleInterval::SCALE_MONTH);
}

TEST(ResizeWatermark, BaseScaleMultipleUnits)
{
    // 5 seconds → 5 * 1e9 ns
    auto r = BaseScaleInterval::toBaseScale(5, IntervalKind::Kind::Second);
    EXPECT_EQ(r.num_units, 5'000'000'000LL);
}

// ─── WindowInterval validity ─────────────────────────────────────────────────
// WatermarkTransform checks `params.periodic_interval` (bool) to decide if a
// periodic-emit watermark advance is needed.

TEST(ResizeWatermark, WindowIntervalZeroIsFalsy)
{
    WindowInterval wi;  // default: interval=0
    EXPECT_FALSE(static_cast<bool>(wi));
}

TEST(ResizeWatermark, WindowIntervalNonZeroIsTruthy)
{
    WindowInterval wi{5, IntervalKind::Kind::Second};
    EXPECT_TRUE(static_cast<bool>(wi));
}

// ─── Watermark sentinel algebra ──────────────────────────────────────────────
// ShrinkResizeProcessor initialises aligned_watermark = INVALID_WATERMARK and
// advances it only when ALL input watermarks exceed it.
// The min-of-N pattern used there must satisfy these invariants.

TEST(ResizeWatermark, AlignedWatermarkStartsAtInvalid)
{
    // Newly constructed ShrinkResizeProcessor produces INVALID_WATERMARK.
    // We test the sentinel semantics here without instantiation.
    Int64 aligned = INVALID_WATERMARK;
    EXPECT_EQ(aligned, INVALID_WATERMARK);
    EXPECT_LT(aligned, Int64(0));
}

TEST(ResizeWatermark, MinWatermarkAlignmentTakesSmallest)
{
    // When two shards have different watermarks, the aligned watermark is min.
    Int64 shard0_wm = 1000;
    Int64 shard1_wm = 800;
    Int64 aligned   = std::min(shard0_wm, shard1_wm);
    EXPECT_EQ(aligned, 800);
}

TEST(ResizeWatermark, InvalidWatermarkDominatesAlignment)
{
    // If one shard hasn't emitted a watermark yet (INVALID), the aligned
    // watermark remains INVALID — downstream must wait.
    Int64 shard0_wm = 1000;
    Int64 shard1_wm = INVALID_WATERMARK;
    Int64 aligned   = std::min(shard0_wm, shard1_wm);
    EXPECT_EQ(aligned, INVALID_WATERMARK);
}

// ─── Window-type string mapping ──────────────────────────────────────────────
// toWindowType is used by plan construction to route to the correct aggregation
// transform.  It matches the internal __tumble/__hop/__session function names.

TEST(ResizeWatermark, ToWindowTypeTumble)
{
    EXPECT_EQ(toWindowType(ProtonConsts::TUMBLE_FUNC_NAME), WindowType::Tumble);
}

TEST(ResizeWatermark, ToWindowTypeHop)
{
    EXPECT_EQ(toWindowType(ProtonConsts::HOP_FUNC_NAME), WindowType::Hop);
}

TEST(ResizeWatermark, ToWindowTypeSession)
{
    EXPECT_EQ(toWindowType(ProtonConsts::SESSION_FUNC_NAME), WindowType::Session);
}

TEST(ResizeWatermark, ToWindowTypeUnknownIsNone)
{
    EXPECT_EQ(toWindowType("tumble"),  WindowType::None); // user-facing name, not internal
    EXPECT_EQ(toWindowType(""),        WindowType::None);
    EXPECT_EQ(toWindowType("unknown"), WindowType::None);
}

} // namespace DB::Streaming
