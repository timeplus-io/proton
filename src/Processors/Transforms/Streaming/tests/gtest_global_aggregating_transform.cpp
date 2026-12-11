/// Tests for Streaming Global Aggregation infrastructure (issue #11545).
/// Covers: EmitMode enum ordering used by repeatEmit/deltaEmit/emitOnExecute,
///         watermark sentinel semantics, and SQL-level aggregation detection.

#include <Core/Streaming/Watermark.h>
#include <Interpreters/Streaming/SyntaxAnalyzeUtils.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Common/tests/gtest_global_register.h>

#include <gtest/gtest.h>

namespace DB::Streaming
{

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Re-use parsing helper identical to gtest_analyze_aggregates_or_join.cpp.
static auto analyzeQuery(const String & query)
{
    const char * start = query.data();
    const char * end = start + query.size();
    DB::ParserQuery parser(end);
    DB::ASTPtr ast = DB::parseQuery(parser, start, end, "", 0, 0);
    const auto * sel = ast->as<DB::ASTSelectWithUnionQuery>();
    return DB::Streaming::analyzeSelectQueryForJoinOrAggregates(sel->list_of_selects->children.front());
}

// ─── EmitMode ordering ───────────────────────────────────────────────────────

/// EmitMode values below OnUpdate must compare strictly less, which is the gate
/// used by repeatEmit() and deltaEmit() in AggregatingTransformParams.
TEST(GlobalAggregation, EmitModeBelowOnUpdateIsLess)
{
    EXPECT_LT(EmitMode::None,            EmitMode::OnUpdate);
    EXPECT_LT(EmitMode::Tail,            EmitMode::OnUpdate);
    EXPECT_LT(EmitMode::AfterSessionClose, EmitMode::OnUpdate);
    EXPECT_LT(EmitMode::Periodic,        EmitMode::OnUpdate);
    EXPECT_LT(EmitMode::AfterWindowClose, EmitMode::OnUpdate);
    EXPECT_LT(EmitMode::PerEvent,        EmitMode::OnUpdate);
}

/// OnUpdate and OnUpdateWithBatchInterval must NOT be less than OnUpdate.
TEST(GlobalAggregation, EmitModeOnUpdateNotLess)
{
    EXPECT_FALSE(EmitMode::OnUpdate < EmitMode::OnUpdate);
    EXPECT_GT(EmitMode::OnUpdateWithBatchInterval, EmitMode::OnUpdate);
}

/// emitOnExecute() condition: only AfterSessionClose and PerEvent qualify.
TEST(GlobalAggregation, EmitModesForOnExecute)
{
    auto emitOnExecute = [](EmitMode m) {
        return m == EmitMode::AfterSessionClose || m == EmitMode::PerEvent;
    };
    EXPECT_TRUE(emitOnExecute(EmitMode::AfterSessionClose));
    EXPECT_TRUE(emitOnExecute(EmitMode::PerEvent));
    EXPECT_FALSE(emitOnExecute(EmitMode::Periodic));
    EXPECT_FALSE(emitOnExecute(EmitMode::OnUpdate));
    EXPECT_FALSE(emitOnExecute(EmitMode::None));
}

// ─── Watermark sentinel values ───────────────────────────────────────────────

/// INVALID_WATERMARK must be the smallest representable value so that any real
/// watermark compares greater.
TEST(GlobalAggregation, WatermarkInvalidIsMinimum)
{
    EXPECT_LT(INVALID_WATERMARK, MIN_WATERMARK);
    EXPECT_LT(INVALID_WATERMARK, Int64(0));
    EXPECT_LT(INVALID_WATERMARK, TIMEOUT_WATERMARK);
}

/// MIN_WATERMARK is one step above INVALID, representing the earliest valid time.
TEST(GlobalAggregation, WatermarkMinIsAboveInvalid)
{
    EXPECT_EQ(MIN_WATERMARK, INVALID_WATERMARK + 1);
    EXPECT_LT(MIN_WATERMARK, TIMEOUT_WATERMARK);
}

/// TIMEOUT_WATERMARK is at the positive extreme; nothing should exceed it.
TEST(GlobalAggregation, WatermarkTimeoutIsMaximum)
{
    EXPECT_GT(TIMEOUT_WATERMARK, Int64(0));
    EXPECT_GT(TIMEOUT_WATERMARK, MIN_WATERMARK);
    EXPECT_EQ(TIMEOUT_WATERMARK, std::numeric_limits<Int64>::max());
}

// ─── SQL aggregation detection ───────────────────────────────────────────────

/// Global aggregation (no GROUP BY) is recognised as an aggregate query.
TEST(GlobalAggregation, DetectsGlobalAggregate)
{
    tryRegisterAggregateFunctions();
    // count() with no GROUP BY → global aggregate
    EXPECT_EQ(analyzeQuery("SELECT count() FROM t"), std::pair(false, true));
    EXPECT_EQ(analyzeQuery("SELECT sum(v) FROM t"), std::pair(false, true));
    EXPECT_EQ(analyzeQuery("SELECT count(), sum(v) FROM t"), std::pair(false, true));
}

/// GROUP BY queries are also recognised as aggregates.
TEST(GlobalAggregation, DetectsGroupByAggregate)
{
    EXPECT_EQ(analyzeQuery("SELECT k, count() FROM t GROUP BY k"), std::pair(false, true));
    EXPECT_EQ(analyzeQuery("SELECT k1, k2, sum(v) FROM t GROUP BY k1, k2"), std::pair(false, true));
}

/// Plain SELECT (no aggregates, no join) is not an aggregate query.
TEST(GlobalAggregation, DetectsNoAggregate)
{
    EXPECT_EQ(analyzeQuery("SELECT k, v FROM t"), std::pair(false, false));
}

/// Subquery wrapping an aggregate is not treated as an outer aggregate.
TEST(GlobalAggregation, SubqueryAggregateNotPropagated)
{
    EXPECT_EQ(analyzeQuery("SELECT * FROM (SELECT count() FROM t)"), std::pair(false, false));
}

/// Aggregate combined with join.
TEST(GlobalAggregation, JoinWithAggregate)
{
    EXPECT_EQ(analyzeQuery("SELECT count() FROM a INNER JOIN b ON a.k = b.k"), std::pair(true, true));
}

} // namespace DB::Streaming
