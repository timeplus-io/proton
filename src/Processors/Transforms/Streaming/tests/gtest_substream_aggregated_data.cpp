/// Tests for Substream & Backfilling — issue #11552
/// Covers: SubstreamID serialization, MemorySubstreamHashMap state isolation,
///         per-substream emitted_version tracking, serialize/deserialize round-trip,
///         and GC / removeKey semantics.

/// These must come before MemorySubstreamHashMap.h because that header relies on
/// UInt128TrivialHash (defined in Hash.h) and readIntBinary / writeIntBinary (IO/ReadHelpers.h,
/// IO/WriteHelpers.h) without including them itself.
#include <Common/HashTable/Hash.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <Core/Streaming/SubstreamID.h>
#include <Core/Streaming/Watermark.h>
#include <Interpreters/Streaming/Substream/MemorySubstreamHashMap.h>

#include <gtest/gtest.h>

namespace
{
using namespace DB;
using namespace DB::Streaming;

// ─── Value type used by all hash-map tests ──────────────────────────────────
// Each substream stores a simple per-substream counter ("emitted_version").
struct SubstreamState
{
    Int64 emitted_version = 0;
    Int64 finalized_watermark = INVALID_WATERMARK;
    UInt64 rows_since_last_finalization = 0;

    bool hasNewData() const { return rows_since_last_finalization > 0; }
    void addRowCount(size_t n) { rows_since_last_finalization += n; }
    void resetRowCounts() { rows_since_last_finalization = 0; }
};

SubstreamValueSerializer makeSerializer()
{
    return [](const void * data, WriteBuffer & wb) -> int {
        const auto * s = reinterpret_cast<const SubstreamState *>(data);
        writeIntBinary(s->emitted_version, wb);
        writeIntBinary(s->finalized_watermark, wb);
        writeIntBinary(s->rows_since_last_finalization, wb);
        return 0;
    };
}

SubstreamValueDeserializer makeDeserializer()
{
    return [](void * data, ReadBuffer & rb) -> int {
        auto * s = reinterpret_cast<SubstreamState *>(data);
        readIntBinary(s->emitted_version, rb);
        readIntBinary(s->finalized_watermark, rb);
        readIntBinary(s->rows_since_last_finalization, rb);
        return 0;
    };
}

using StateMap = MemorySubstreamHashMap<SubstreamState>;

/// Helper: build a SubstreamID from two 64-bit halves.
SubstreamID makeID(UInt64 hi, UInt64 lo)
{
    SubstreamID id{};
    id.items[0] = hi;
    id.items[1] = lo;
    return id;
}

/// Cast void* from emplaceKey to SubstreamState*.
SubstreamState * asState(void * ptr) { return reinterpret_cast<SubstreamState *>(ptr); }

} // namespace

namespace DB::Streaming
{

// ─── SubstreamID serialization ──────────────────────────────────────────────

TEST(SubstreamIDSerialization, RoundTrip)
{
    SubstreamID original = makeID(0xDEAD'BEEF'0000'0001ULL, 0xCAFE'BABE'0000'0002ULL);

    WriteBufferFromOwnString wb;
    serialize(original, wb);

    SubstreamID recovered{};
    ReadBufferFromString rb(wb.str());
    deserialize(recovered, rb);

    EXPECT_EQ(recovered.items[0], original.items[0]);
    EXPECT_EQ(recovered.items[1], original.items[1]);
}

TEST(SubstreamIDSerialization, InvalidID)
{
    // INVALID_SUBSTREAM_ID is the zero UInt128; serialise / deserialise must be
    // stable and round-trip without corruption.
    SubstreamID id = INVALID_SUBSTREAM_ID;
    WriteBufferFromOwnString wb;
    serialize(id, wb);

    SubstreamID recovered = makeID(0xFFFF, 0xFFFF); // poison value
    ReadBufferFromString rb(wb.str());
    deserialize(recovered, rb);

    EXPECT_EQ(recovered, INVALID_SUBSTREAM_ID);
}

TEST(SubstreamIDSerialization, MultipleIDsSequential)
{
    std::vector<SubstreamID> ids = {
        makeID(1, 0),
        makeID(0, 1),
        makeID(0xAAAA'AAAA'AAAA'AAAAULL, 0xBBBB'BBBB'BBBB'BBBBULL),
        INVALID_SUBSTREAM_ID,
    };

    WriteBufferFromOwnString wb;
    for (const auto & id : ids)
        serialize(id, wb);

    ReadBufferFromString rb(wb.str());
    for (const auto & expected : ids)
    {
        SubstreamID recovered{};
        deserialize(recovered, rb);
        EXPECT_EQ(recovered, expected);
    }
}

// ─── MemorySubstreamHashMap: basic operations ───────────────────────────────

TEST(MemorySubstreamHashMap, EmplaceAndSize)
{
    StateMap map(makeSerializer(), makeDeserializer());
    EXPECT_EQ(map.size(), 0u);

    SubstreamID id1 = makeID(1, 0);
    SubstreamID id2 = makeID(2, 0);

    auto [ptr1, inserted1] = map.emplaceKey(id1);
    EXPECT_TRUE(inserted1);
    EXPECT_NE(ptr1, nullptr);
    EXPECT_EQ(map.size(), 1u);

    // Emplacing the same key again must return inserted=false (no rehash yet).
    auto [ptr1b, inserted1b] = map.emplaceKey(id1);
    EXPECT_FALSE(inserted1b);
    EXPECT_NE(ptr1b, nullptr); // valid pointer (note: absl::flat_hash_map may rehash on later inserts)
    EXPECT_EQ(map.size(), 1u);

    // Now insert id2; size grows to 2.
    auto [ptr2, inserted2] = map.emplaceKey(id2);
    EXPECT_TRUE(inserted2);
    EXPECT_EQ(map.size(), 2u);

    // Third emplace of id1 still returns inserted=false.
    auto [ptr1c, inserted1c] = map.emplaceKey(id1);
    EXPECT_FALSE(inserted1c);
    EXPECT_EQ(map.size(), 2u);
}

TEST(MemorySubstreamHashMap, RemoveKey)
{
    StateMap map(makeSerializer(), makeDeserializer());

    SubstreamID id = makeID(42, 7);
    map.emplaceKey(id);
    EXPECT_EQ(map.size(), 1u);

    bool removed = map.removeKey(id);
    EXPECT_TRUE(removed);
    EXPECT_EQ(map.size(), 0u);

    // Removing again returns false (already gone).
    EXPECT_FALSE(map.removeKey(id));
}

// ─── Per-substream state isolation ─────────────────────────────────────────

TEST(MemorySubstreamHashMap, PerSubstreamStateIsolation)
{
    StateMap map(makeSerializer(), makeDeserializer());

    SubstreamID id_a = makeID(10, 0);
    SubstreamID id_b = makeID(20, 0);

    // Insert both keys before taking any raw pointers.
    // absl::flat_hash_map (open-addressing) invalidates ALL pointers on rehash,
    // so we must not hold a pointer across an insert that could grow the table.
    map.emplaceKey(id_a);
    map.emplaceKey(id_b);
    auto * state_a = asState(map.emplaceKey(id_a).first); // existing slot, no rehash
    auto * state_b = asState(map.emplaceKey(id_b).first); // existing slot, no rehash

    // Mutate substream A independently.
    state_a->emitted_version = 7;
    state_a->addRowCount(100);

    // Mutate substream B independently.
    state_b->emitted_version = 3;
    state_b->finalized_watermark = 1'000'000;
    state_b->addRowCount(50);

    // Verify A and B hold independent state.
    EXPECT_EQ(state_a->emitted_version, 7);
    EXPECT_EQ(state_a->rows_since_last_finalization, 100u);
    EXPECT_EQ(state_a->finalized_watermark, INVALID_WATERMARK);

    EXPECT_EQ(state_b->emitted_version, 3);
    EXPECT_EQ(state_b->rows_since_last_finalization, 50u);
    EXPECT_EQ(state_b->finalized_watermark, 1'000'000);
}

// ─── emitted_version tracking semantics ────────────────────────────────────

TEST(MemorySubstreamHashMap, EmittedVersionTracking)
{
    StateMap map(makeSerializer(), makeDeserializer());
    SubstreamID id = makeID(99, 0);

    auto * state = asState(map.emplaceKey(id).first);
    EXPECT_EQ(state->emitted_version, 0);
    EXPECT_FALSE(state->hasNewData());

    state->addRowCount(5);
    EXPECT_TRUE(state->hasNewData());

    // "Emit" a batch: bump version, reset row counter.
    state->emitted_version++;
    state->resetRowCounts();
    EXPECT_EQ(state->emitted_version, 1);
    EXPECT_FALSE(state->hasNewData());

    // Second emit cycle.
    state->addRowCount(10);
    state->emitted_version++;
    state->resetRowCounts();
    EXPECT_EQ(state->emitted_version, 2);
    EXPECT_FALSE(state->hasNewData());
}

// ─── SubstreamGC: removeKey isolates only the targeted substream ─────────────

TEST(MemorySubstreamHashMap, GCRemovesOnlyTargetSubstream)
{
    StateMap map(makeSerializer(), makeDeserializer());

    SubstreamID keep   = makeID(1, 0);
    SubstreamID evict  = makeID(2, 0);
    SubstreamID keep2  = makeID(3, 0);

    asState(map.emplaceKey(keep).first)->emitted_version  = 10;
    asState(map.emplaceKey(evict).first)->emitted_version = 20;
    asState(map.emplaceKey(keep2).first)->emitted_version = 30;
    EXPECT_EQ(map.size(), 3u);

    map.removeKey(evict);
    EXPECT_EQ(map.size(), 2u);

    // Remaining substreams keep their state.
    std::unordered_map<UInt64, Int64> seen;
    map.forEachKeyValue(
        [&seen](const SubstreamID & id, HybridMappedValue val) {
            const auto * s = reinterpret_cast<const SubstreamState *>(val.getMapped());
            seen[id.items[0]] = s->emitted_version;
        },
        /*inmemory=*/true);

    ASSERT_EQ(seen.size(), 2u);
    EXPECT_EQ(seen.at(1), 10);
    EXPECT_EQ(seen.at(3), 30);
    EXPECT_EQ(seen.count(2), 0u); // evicted
}

// ─── Serialize / Deserialize round-trip ────────────────────────────────────

TEST(MemorySubstreamHashMap, SerializeDeserializeRoundTrip)
{
    StateMap map_orig(makeSerializer(), makeDeserializer());

    SubstreamID id1 = makeID(100, 0);
    SubstreamID id2 = makeID(200, 0);

    auto * s1 = asState(map_orig.emplaceKey(id1).first);
    s1->emitted_version = 42;
    s1->finalized_watermark = 5'000;
    s1->addRowCount(7);

    auto * s2 = asState(map_orig.emplaceKey(id2).first);
    s2->emitted_version = 99;
    s2->finalized_watermark = 8'000;
    s2->addRowCount(3);

    WriteBufferFromOwnString wb;
    map_orig.serialize(wb);

    StateMap map_r(makeSerializer(), makeDeserializer());
    ReadBufferFromString rb(wb.str());
    map_r.deserialize(rb);

    EXPECT_EQ(map_r.size(), 2u);

    // Verify each substream recovered its state.
    auto check = [&](const SubstreamID & id, Int64 expected_ver, Int64 expected_wm, UInt64 expected_rows) {
        auto [ptr, inserted] = map_r.emplaceKey(id);
        EXPECT_FALSE(inserted) << "substream must already exist after recovery";
        auto * st = asState(ptr);
        EXPECT_EQ(st->emitted_version, expected_ver);
        EXPECT_EQ(st->finalized_watermark, expected_wm);
        EXPECT_EQ(st->rows_since_last_finalization, expected_rows);
    };

    check(id1, 42, 5'000, 7);
    check(id2, 99, 8'000, 3);
}

TEST(MemorySubstreamHashMap, EmptyMapSerializeDeserialize)
{
    StateMap empty_map(makeSerializer(), makeDeserializer());
    WriteBufferFromOwnString wb;
    empty_map.serialize(wb);

    StateMap map_r(makeSerializer(), makeDeserializer());
    ReadBufferFromString rb(wb.str());
    map_r.deserialize(rb);

    EXPECT_EQ(map_r.size(), 0u);
}

// ─── forEachKeyValue visits every substream exactly once ───────────────────

TEST(MemorySubstreamHashMap, ForEachVisitsAll)
{
    StateMap map(makeSerializer(), makeDeserializer());

    for (UInt64 i = 0; i < 5; ++i)
        asState(map.emplaceKey(makeID(i, 0)).first)->emitted_version = static_cast<Int64>(i * 10);

    std::unordered_map<UInt64, Int64> visited;
    map.forEachKeyValue(
        [&visited](const SubstreamID & id, HybridMappedValue val) {
            visited[id.items[0]] = reinterpret_cast<const SubstreamState *>(val.getMapped())->emitted_version;
        },
        /*inmemory=*/true);

    ASSERT_EQ(visited.size(), 5u);
    for (UInt64 i = 0; i < 5; ++i)
        EXPECT_EQ(visited.at(i), static_cast<Int64>(i * 10));
}

} // namespace DB::Streaming
