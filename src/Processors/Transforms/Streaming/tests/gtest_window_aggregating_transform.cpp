/// Tests for Streaming Window Aggregation infrastructure (issue #11546).
/// Covers: Window struct validity, WindowType enum, table-function recognition,
///         and window-argument parsing — all exercisable without a live server.

#include <Core/Streaming/Watermark.h>
#include <Interpreters/Streaming/WindowCommon.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Transforms/Streaming/SessionWindowHelper.h>

#include <gtest/gtest.h>

#include <memory>

namespace DB::Streaming
{

// ─── Window validity ─────────────────────────────────────────────────────────

TEST(WindowAggregation, WindowIsValidWhenEndGtStart)
{
    Window w{100, 200};
    EXPECT_TRUE(w.isValid());
    EXPECT_TRUE(static_cast<bool>(w));
}

TEST(WindowAggregation, WindowIsInvalidWhenEndEqualsStart)
{
    Window w{100, 100};
    EXPECT_FALSE(w.isValid());
    EXPECT_FALSE(static_cast<bool>(w));
}

TEST(WindowAggregation, WindowIsInvalidWhenEndLtStart)
{
    Window w{200, 100};
    EXPECT_FALSE(w.isValid());
}

TEST(WindowAggregation, WindowDefaultIsInvalid)
{
    Window w{};
    // default: start=0, end=0 → not valid
    EXPECT_FALSE(w.isValid());
}

TEST(WindowAggregation, WindowWithSentinelValues)
{
    // INVALID_WATERMARK < 0 < any real window start
    Window invalid{INVALID_WATERMARK, INVALID_WATERMARK};
    EXPECT_FALSE(invalid.isValid());

    Window valid{0, 5000};
    EXPECT_TRUE(valid.isValid());
}

// ─── WindowType enum ─────────────────────────────────────────────────────────

TEST(WindowAggregation, WindowTypeValuesAreDistinct)
{
    EXPECT_NE(WindowType::Tumble, WindowType::Hop);
    EXPECT_NE(WindowType::Tumble, WindowType::Session);
    EXPECT_NE(WindowType::Hop,    WindowType::Session);
    EXPECT_NE(WindowType::None,   WindowType::Tumble);
}

// ─── Table-function recognition ──────────────────────────────────────────────

/// Recursively visit every node in an AST subtree.
static void walkAST(const IAST & node, const std::function<void(const IAST &)> & visit)
{
    visit(node);
    for (const auto & child : node.children)
        if (child)
            walkAST(*child, visit);
}


TEST(WindowAggregation, RecognisesTumbleTableFunction)
{
    // "SELECT * FROM tumble(t, 5s)" → the FROM clause has a tumble() function
    const char * begin = "SELECT * FROM tumble(t, interval 5 second)";
    const char * end   = begin + strlen(begin);
    DB::ParserQuery parser(end);
    auto ast = DB::parseQuery(parser, begin, end, "", 0, 0);

    bool found_tumble = false;
    walkAST(*ast, [&](const IAST & node) {
        if (const auto * fn = node.as<ASTFunction>())
            if (isTableFunctionTumble(fn))
                found_tumble = true;
    });
    EXPECT_TRUE(found_tumble);
}

TEST(WindowAggregation, RecognisesHopTableFunction)
{
    const char * begin = "SELECT * FROM hop(t, interval 2 second, interval 6 second)";
    const char * end   = begin + strlen(begin);
    DB::ParserQuery parser(end);
    auto ast = DB::parseQuery(parser, begin, end, "", 0, 0);

    bool found_hop = false;
    walkAST(*ast, [&](const IAST & node) {
        if (const auto * fn = node.as<ASTFunction>())
            if (isTableFunctionHop(fn))
                found_hop = true;
    });
    EXPECT_TRUE(found_hop);
}

TEST(WindowAggregation, RecognisesSessionTableFunction)
{
    const char * begin = "SELECT * FROM session(t, interval 30 second)";
    const char * end   = begin + strlen(begin);
    DB::ParserQuery parser(end);
    auto ast = DB::parseQuery(parser, begin, end, "", 0, 0);

    bool found_session = false;
    walkAST(*ast, [&](const IAST & node) {
        if (const auto * fn = node.as<ASTFunction>())
            if (isTableFunctionSession(fn))
                found_session = true;
    });
    EXPECT_TRUE(found_session);
}

TEST(WindowAggregation, TumbleNotMistakenForHop)
{
    const char * begin = "SELECT * FROM tumble(t, interval 5 second)";
    const char * end   = begin + strlen(begin);
    DB::ParserQuery parser(end);
    auto ast = DB::parseQuery(parser, begin, end, "", 0, 0);

    bool found_hop = false;
    walkAST(*ast, [&](const IAST & node) {
        if (const auto * fn = node.as<ASTFunction>())
            if (isTableFunctionHop(fn))
                found_hop = true;
    });
    EXPECT_FALSE(found_hop);
}

// ─── WindowWithBuckets ───────────────────────────────────────────────────────

TEST(WindowAggregation, WindowWithBucketsHoldsWindowAndBuckets)
{
    WindowWithBuckets wb;
    wb.window = {1000, 6000};
    wb.buckets = {1000, 3000, 5000};

    EXPECT_TRUE(wb.window.isValid());
    EXPECT_EQ(wb.buckets.size(), 3u);
    EXPECT_EQ(wb.buckets[0], 1000);
}

TEST(WindowAggregation, SessionPeriodicEmitWatermarkAdvancesToSessionStart)
{
    SessionInfoQueue sessions;
    auto session = std::make_shared<SessionInfo>();
    session->active = true;
    session->win_start = 200;
    sessions.push_back(session);

    EXPECT_EQ(SessionWindowHelper::getWatermarkForPeriodicEmit(sessions, 150), 200);
}

TEST(WindowAggregation, SessionPeriodicEmitWatermarkIsStableWithoutSessions)
{
    SessionInfoQueue sessions;

    EXPECT_EQ(SessionWindowHelper::getWatermarkForPeriodicEmit(sessions, 250), 250);
}

TEST(WindowAggregation, SessionPeriodicEmitWatermarkDoesNotRegress)
{
    SessionInfoQueue sessions;
    auto session = std::make_shared<SessionInfo>();
    session->active = true;
    session->win_start = 200;
    sessions.push_back(session);

    EXPECT_EQ(SessionWindowHelper::getWatermarkForPeriodicEmit(sessions, 250), 250);
}

} // namespace DB::Streaming
