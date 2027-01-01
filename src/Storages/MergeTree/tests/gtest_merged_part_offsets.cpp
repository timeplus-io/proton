#include <Storages/MergeTree/MergedPartOffsets.h>

#include <gtest/gtest.h>

namespace DB
{

TEST(MergedPartOffsets, InterleavedPartsAcrossPages)
{
    /// 1025 rows per part fill one packed page and leave a one-value tail.
    std::vector<UInt64> part_indices;
    for (size_t row = 0; row < 1025; ++row)
    {
        part_indices.push_back(0);
        part_indices.push_back(1);
    }

    MergedPartOffsets offsets(2);
    offsets.insert(part_indices.data(), part_indices.data() + part_indices.size());
    offsets.flush();

    ASSERT_TRUE(offsets.isFinalized());
    ASSERT_EQ(offsets.size(), part_indices.size());
    for (size_t row = 0; row < 1025; ++row)
    {
        EXPECT_EQ((offsets[0, row]), 2 * row);
        EXPECT_EQ((offsets[1, row]), 2 * row + 1);
    }
}

}
