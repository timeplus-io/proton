/// Tests for DedupTransform KeySet — issue #11549
/// Covers: basic dedup, max-entries eviction, multi-column key hashing,
///         empty/single-row chunks, and serialize/deserialize round-trip.

#include <Processors/Transforms/Streaming/DedupTransform.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <gtest/gtest.h>

namespace
{
using namespace DB;
using namespace DB::Streaming;

/// Build a single-column ColumnsWithTypeAndName from a list of string values.
ColumnsWithTypeAndName makeStringArgs(const std::vector<String> & values)
{
    auto col = ColumnString::create();
    for (const auto & v : values)
        col->insertData(v.data(), v.size());
    return {{std::move(col), std::make_shared<DataTypeString>(), "key"}};
}

} // namespace

namespace DB::Streaming
{

/// ────────────────────────────────────────────────────────────────────────────
/// Basic dedup: every unique key passes once, duplicates are filtered.
/// ────────────────────────────────────────────────────────────────────────────
TEST(KeySet, BasicDedup)
{
    KeySet ks(/*max_entries=*/0, /*timeout_sec=*/-1);

    auto args = makeStringArgs({"a", "b", "a", "c", "b"});
    size_t rows = 5;
    auto filter = ks.populateKeySetsAndCalculateResults(args, rows);

    ASSERT_EQ(filter.size(), 5u);
    EXPECT_EQ(filter[0], 1); // "a" — new
    EXPECT_EQ(filter[1], 1); // "b" — new
    EXPECT_EQ(filter[2], 0); // "a" — duplicate
    EXPECT_EQ(filter[3], 1); // "c" — new
    EXPECT_EQ(filter[4], 0); // "b" — duplicate
    EXPECT_EQ(rows, 3u);     // 3 unique keys
}

/// ────────────────────────────────────────────────────────────────────────────
/// Empty chunk: no rows, no filter entries.
/// ────────────────────────────────────────────────────────────────────────────
TEST(KeySet, EmptyChunk)
{
    KeySet ks(0, -1);
    auto args = makeStringArgs({});
    size_t rows = 0;
    auto filter = ks.populateKeySetsAndCalculateResults(args, rows);

    EXPECT_EQ(filter.size(), 0u);
    EXPECT_EQ(rows, 0u);
}

/// ────────────────────────────────────────────────────────────────────────────
/// Single-row chunk: always passes through.
/// ────────────────────────────────────────────────────────────────────────────
TEST(KeySet, SingleRowChunk)
{
    KeySet ks(0, -1);

    {
        auto args = makeStringArgs({"only"});
        size_t rows = 1;
        auto filter = ks.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 1);
        EXPECT_EQ(rows, 1u);
    }
    // Second chunk with the same key: filtered.
    {
        auto args = makeStringArgs({"only"});
        size_t rows = 1;
        auto filter = ks.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 0);
        EXPECT_EQ(rows, 0u);
    }
}

/// ────────────────────────────────────────────────────────────────────────────
/// Max-entries eviction:
///   Batch 1 fills the set to the limit (2 entries: "a", "b").
///   Batch 2 adds "c" (no eviction yet — size reaches 3 only after insert) and
///           sees "a" which is still in the set → duplicate.
///   Batch 3 triggers eviction at batch start (3 > limit 2 → drops oldest "a"),
///           so "a" appears as a new key again.
/// ────────────────────────────────────────────────────────────────────────────
TEST(KeySet, MaxEntriesEviction)
{
    KeySet ks(/*max_entries=*/2, /*timeout_sec=*/-1);

    // Batch 1: fill set with "a", "b"
    {
        auto args = makeStringArgs({"a", "b"});
        size_t rows = 2;
        auto filter = ks.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 1); // "a" — new
        EXPECT_EQ(filter[1], 1); // "b" — new
        EXPECT_EQ(rows, 2u);
    }

    // Batch 2: size is 2 at start-of-batch (no eviction), "c" is inserted
    // making size 3; "a" is still present → duplicate.
    {
        auto args = makeStringArgs({"c", "a"});
        size_t rows = 2;
        auto filter = ks.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 1); // "c" — new
        EXPECT_EQ(filter[1], 0); // "a" — still in set
        EXPECT_EQ(rows, 1u);
    }

    // Batch 3: at start-of-batch size is 3 > 2 → evict oldest ("a") → size 2.
    // "d" → new; "a" → evicted, appears as new again.
    {
        auto args = makeStringArgs({"d", "a"});
        size_t rows = 2;
        auto filter = ks.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 1); // "d" — new
        EXPECT_EQ(filter[1], 1); // "a" — re-admitted after eviction
        EXPECT_EQ(rows, 2u);
    }
}

/// ────────────────────────────────────────────────────────────────────────────
/// Multi-column key: (id, name) pair is the composite dedup key.
///   (1, "alice") appears twice → second is filtered.
///   (2, "alice") has a different id → passes through.
/// ────────────────────────────────────────────────────────────────────────────
TEST(KeySet, MultiColumnKey)
{
    KeySet ks(0, -1);

    auto id_col = ColumnUInt32::create();
    id_col->insertValue(1u);
    id_col->insertValue(1u);
    id_col->insertValue(2u);

    auto name_col = ColumnString::create();
    name_col->insertData("alice", 5);
    name_col->insertData("alice", 5);
    name_col->insertData("alice", 5);

    ColumnsWithTypeAndName args = {
        {id_col->getPtr(), std::make_shared<DataTypeUInt32>(), "id"},
        {name_col->getPtr(), std::make_shared<DataTypeString>(), "name"},
    };

    size_t rows = 3;
    auto filter = ks.populateKeySetsAndCalculateResults(args, rows);

    ASSERT_EQ(filter.size(), 3u);
    EXPECT_EQ(filter[0], 1); // (1,"alice") — new
    EXPECT_EQ(filter[1], 0); // (1,"alice") — duplicate
    EXPECT_EQ(filter[2], 1); // (2,"alice") — different id, new
    EXPECT_EQ(rows, 2u);
}

/// ────────────────────────────────────────────────────────────────────────────
/// Column-type sensitivity: identical bytes but different types should hash
/// differently only when column layouts differ; same string content in a
/// single column always deduplicates correctly.
/// ────────────────────────────────────────────────────────────────────────────
TEST(KeySet, StringColumnDedup)
{
    KeySet ks(0, -1);

    auto args = makeStringArgs({"hello", "world", "hello", "world", "foo"});
    size_t rows = 5;
    auto filter = ks.populateKeySetsAndCalculateResults(args, rows);

    EXPECT_EQ(filter[0], 1);
    EXPECT_EQ(filter[1], 1);
    EXPECT_EQ(filter[2], 0);
    EXPECT_EQ(filter[3], 0);
    EXPECT_EQ(filter[4], 1);
    EXPECT_EQ(rows, 3u);
}

/// ────────────────────────────────────────────────────────────────────────────
/// Serialize / Deserialize round-trip:
///   After seeding keys {"x","y","z"} into ks, serialise its state and restore
///   it into ks2. ks2 should treat "x","y","z" as duplicates but accept "w".
/// ────────────────────────────────────────────────────────────────────────────
TEST(KeySet, SerializeDeserializeRoundTrip)
{
    KeySet ks(0, -1);

    // Seed the key set.
    {
        auto args = makeStringArgs({"x", "y", "z"});
        size_t rows = 3;
        ks.populateKeySetsAndCalculateResults(args, rows);
    }

    // Serialise.
    WriteBufferFromOwnString wb;
    ks.serialize(wb);

    // Deserialise into a fresh KeySet.
    KeySet ks2(0, -1);
    ReadBufferFromString rb(wb.str());
    ks2.deserialize(rb);

    // Known keys should be filtered; new key "w" should pass.
    {
        auto args = makeStringArgs({"x", "w", "y"});
        size_t rows = 3;
        auto filter = ks2.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 0); // "x" — known from recovered state
        EXPECT_EQ(filter[1], 1); // "w" — genuinely new
        EXPECT_EQ(filter[2], 0); // "y" — known from recovered state
        EXPECT_EQ(rows, 1u);
    }
}

/// ────────────────────────────────────────────────────────────────────────────
/// Serialize preserves max_entries limit: after recovery the eviction policy
/// still applies in subsequent batches.
/// ────────────────────────────────────────────────────────────────────────────
TEST(KeySet, SerializePreservesState)
{
    KeySet ks(/*max_entries=*/3, -1);

    // Fill set: "p", "q", "r"
    {
        auto args = makeStringArgs({"p", "q", "r"});
        size_t rows = 3;
        ks.populateKeySetsAndCalculateResults(args, rows);
    }

    // Serialise and restore.
    WriteBufferFromOwnString wb;
    ks.serialize(wb);

    KeySet ks2(/*max_entries=*/3, -1);
    ReadBufferFromString rb(wb.str());
    ks2.deserialize(rb);

    // Verify known keys are duplicate.
    {
        auto args = makeStringArgs({"p", "q", "r"});
        size_t rows = 3;
        auto filter = ks2.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 0);
        EXPECT_EQ(filter[1], 0);
        EXPECT_EQ(filter[2], 0);
        EXPECT_EQ(rows, 0u);
    }

    // Adding "s" pushes size to 4 > 3; batch 3 will evict "p" at next call.
    {
        auto args = makeStringArgs({"s"});
        size_t rows = 1;
        auto filter = ks2.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 1); // "s" new
    }

    // Next call: size 4 > 3 → evict "p"; "p" re-admitted.
    {
        auto args = makeStringArgs({"p"});
        size_t rows = 1;
        auto filter = ks2.populateKeySetsAndCalculateResults(args, rows);
        EXPECT_EQ(filter[0], 1); // "p" evicted, now new again
    }
}

} // namespace DB::Streaming
