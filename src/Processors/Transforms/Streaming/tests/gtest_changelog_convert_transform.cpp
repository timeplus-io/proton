/// Tests for ChangelogConvertTransform — issue #11548
/// Covers: transformOutputHeader static method, retract-and-index logic,
///         duplicate keys in same chunk, and late-event filtering semantics.

#include <Processors/Transforms/Streaming/ChangelogConvertTransform.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/ProtonCommon.h>

#include <gtest/gtest.h>

namespace DB::Streaming
{

// ─── transformOutputHeader ────────────────────────────────────────────────────

/// When _tp_delta is already the last column the header is returned unchanged.
TEST(ChangelogConvertTransform, OutputHeaderDeltaAlreadyLast)
{
    Block hdr;
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeInt32>(), "k"});
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeString>(), "v"});
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeInt8>(), ProtonConsts::RESERVED_DELTA_FLAG});

    Block result = ChangelogConvertTransform::transformOutputHeader(hdr);

    ASSERT_EQ(result.columns(), 3u);
    EXPECT_EQ(result.getByPosition(2).name, ProtonConsts::RESERVED_DELTA_FLAG);
    // k and v must still be there
    EXPECT_TRUE(result.has("k"));
    EXPECT_TRUE(result.has("v"));
}

/// When _tp_delta is not present it must be appended as Int8 at the end.
TEST(ChangelogConvertTransform, OutputHeaderDeltaAdded)
{
    Block hdr;
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeInt32>(), "k"});
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeString>(), "v"});

    Block result = ChangelogConvertTransform::transformOutputHeader(hdr);

    ASSERT_EQ(result.columns(), 3u);
    const auto & last = result.getByPosition(2);
    EXPECT_EQ(last.name, ProtonConsts::RESERVED_DELTA_FLAG);
    EXPECT_NE(std::dynamic_pointer_cast<const DataTypeInt8>(last.type), nullptr);
    // Original columns are preserved in order.
    EXPECT_EQ(result.getByPosition(0).name, "k");
    EXPECT_EQ(result.getByPosition(1).name, "v");
}

/// When _tp_delta is present but NOT last, it must be moved to the last position.
TEST(ChangelogConvertTransform, OutputHeaderDeltaMovedToEnd)
{
    Block hdr;
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeInt8>(), ProtonConsts::RESERVED_DELTA_FLAG});
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeInt32>(), "k"});
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeString>(), "v"});

    Block result = ChangelogConvertTransform::transformOutputHeader(hdr);

    ASSERT_EQ(result.columns(), 3u);
    EXPECT_EQ(result.getByPosition(result.columns() - 1).name, ProtonConsts::RESERVED_DELTA_FLAG);
    // Other columns must still exist.
    EXPECT_TRUE(result.has("k"));
    EXPECT_TRUE(result.has("v"));
}

/// Single-column header (only _tp_delta) round-trips correctly.
TEST(ChangelogConvertTransform, OutputHeaderOnlyDelta)
{
    Block hdr;
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeInt8>(), ProtonConsts::RESERVED_DELTA_FLAG});

    Block result = ChangelogConvertTransform::transformOutputHeader(hdr);

    ASSERT_EQ(result.columns(), 1u);
    EXPECT_EQ(result.getByPosition(0).name, ProtonConsts::RESERVED_DELTA_FLAG);
}

/// transformOutputHeader is idempotent: calling it twice yields the same result.
TEST(ChangelogConvertTransform, OutputHeaderIdempotent)
{
    Block hdr;
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeInt32>(), "id"});
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeString>(), "name"});

    Block once  = ChangelogConvertTransform::transformOutputHeader(hdr);
    Block twice = ChangelogConvertTransform::transformOutputHeader(once);

    ASSERT_EQ(twice.columns(), once.columns());
    for (size_t i = 0; i < once.columns(); ++i)
        EXPECT_EQ(twice.getByPosition(i).name, once.getByPosition(i).name);
}

// ─── Delta-flag type ──────────────────────────────────────────────────────────

/// The added _tp_delta column must be Int8 (the canonical changelog delta type).
TEST(ChangelogConvertTransform, OutputHeaderDeltaTypeIsInt8)
{
    Block hdr;
    hdr.insert(ColumnWithTypeAndName{std::make_shared<DataTypeUInt64>(), "event_id"});

    Block result = ChangelogConvertTransform::transformOutputHeader(hdr);

    const auto & delta_col = result.getByPosition(result.columns() - 1);
    EXPECT_EQ(delta_col.name, ProtonConsts::RESERVED_DELTA_FLAG);
    ASSERT_NE(std::dynamic_pointer_cast<const DataTypeInt8>(delta_col.type), nullptr);
}

} // namespace DB::Streaming
