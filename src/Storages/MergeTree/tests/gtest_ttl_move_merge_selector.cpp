#include <gtest/gtest.h>

#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <Storages/MergeTree/TTLMergeSelector.h>

namespace DB
{
namespace
{

using Destination = TTLMoveMergeSelector::Destination;

IMergeSelector::Part makePart(size_t size, unsigned destination, bool shall_participate_in_merges = true, time_t age = 0)
{
    IMergeSelector::Part part;
    part.size = size;
    part.level = destination;
    part.age = age;
    part.shall_participate_in_merges = shall_participate_in_merges;
    return part;
}

TTLMoveMergeSelector makeSelector(
    size_t max_parts_to_merge_at_once, TTLMoveMergeSelector::SourceVolumeGetter get_source_volume = {}, time_t lone_part_grace_seconds = 0)
{
    static constexpr std::string_view destinations[] = {"", "1", "2"};
    return TTLMoveMergeSelector(
        [](const IMergeSelector::Part & part) -> std::optional<Destination> {
            if (part.level == 0)
                return std::nullopt;

            return Destination{DataDestinationType::VOLUME, destinations[part.level]};
        },
        max_parts_to_merge_at_once,
        std::move(get_source_volume),
        lone_part_grace_seconds);
}

/// Capacity tests reuse the age field as the source volume index.
TTLMoveMergeSelector makeCapacitySelector(size_t max_parts_to_merge_at_once, std::vector<size_t> source_volume_limits)
{
    return makeSelector(max_parts_to_merge_at_once, [limits = std::move(source_volume_limits)](const IMergeSelector::Part & part) {
        const auto source_volume = static_cast<size_t>(part.age);
        return TTLMoveMergeSelector::SourceVolume{source_volume, limits[source_volume]};
    });
}
}

TEST(TTLMoveMergeSelector, SelectsMostSmallPartsWithinLimits)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(70, 1),
            makePart(70, 1),
            makePart(40, 1),
            makePart(40, 1),
        },
    };

    auto selected = makeSelector(100).select(ranges, 100);

    ASSERT_EQ(selected.size(), 2);
    EXPECT_EQ(selected[0].size, 40);
    EXPECT_EQ(selected[1].size, 40);
}

TEST(TTLMoveMergeSelector, DoesNotMergeAcrossDestinationsOrIneligibleParts)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(1, 1),
            makePart(1, 1, false),
            makePart(1, 1),
            makePart(1, 2),
            makePart(1, 2),
            makePart(1, 2),
            makePart(1, 0),
        },
    };

    auto selected = makeSelector(100).select(ranges, 100);

    ASSERT_EQ(selected.size(), 3);
    EXPECT_EQ(selected[0].level, 2);
    EXPECT_EQ(selected[1].level, 2);
    EXPECT_EQ(selected[2].level, 2);
}

TEST(TTLMoveMergeSelector, MergesAcrossSourceVolumesWhenOutputVolumeHasCapacity)
{
    IMergeSelector::PartsRanges ranges{{
        makePart(1, 1, true, 0),
        makePart(1, 1, true, 1),
    }};

    auto selector = makeCapacitySelector(100, {1, 100});

    EXPECT_EQ(selector.select(ranges, 100).size(), 2);
    EXPECT_EQ(selector.selectPartsToDefer(ranges, 100).size(), 2);
}

TEST(TTLMoveMergeSelector, FallsBackToMergeablePairWhenLongestRangeExceedsSourceCapacity)
{
    IMergeSelector::PartsRanges ranges{{
        makePart(100, 1, true, 0),
        makePart(100, 1, true, 0),
        makePart(1, 1, true, 1),
    }};

    auto selector = makeCapacitySelector(3, {150, 150});

    auto selected = selector.select(ranges, 1000);
    ASSERT_EQ(selected.size(), 2);
    EXPECT_EQ(selected[0].size, 100);
    EXPECT_EQ(selected[1].size, 1);
}

TEST(TTLMoveMergeSelector, DefersWholeCrossVolumeRangeSelectedBySourceCapacity)
{
    IMergeSelector::PartsRanges ranges{{
        makePart(100, 1, true, 0),
        makePart(100, 1, true, 0),
        makePart(1, 1, true, 1),
    }};

    auto selector = makeCapacitySelector(2, {150, 250});

    EXPECT_EQ(selector.select(ranges, 1000).size(), 2);
    EXPECT_EQ(selector.selectPartsToDefer(ranges, 1000).size(), 3);
}

TEST(TTLMoveMergeSelector, DefersAllCapacityValidRangesInOneSegment)
{
    IMergeSelector::PartsRanges ranges{{
        makePart(100, 1, true, 0),
        makePart(100, 1, true, 0),
        makePart(1, 1, true, 1),
        makePart(100, 1, true, 0),
        makePart(100, 1, true, 0),
        makePart(100, 1, true, 0),
        makePart(1, 1, true, 1),
    }};

    auto selector = makeCapacitySelector(3, {150, 250});

    EXPECT_EQ(selector.selectPartsToDefer(ranges, 1000).size(), ranges.front().size());
}

TEST(TTLMoveMergeSelector, HonorsMaximumPartsToMergeAtOnce)
{
    IMergeSelector::PartsRange parts;
    parts.reserve(101);
    for (size_t i = 0; i < 101; ++i)
        parts.emplace_back(makePart(1, 1));

    auto selected = makeSelector(100).select({parts}, 0);

    EXPECT_EQ(selected.size(), 100);
}

TEST(TTLMoveMergeSelector, DefersWholeSegmentAcrossRepeatedBoundedMerges)
{
    IMergeSelector::PartsRange parts;
    for (size_t i = 0; i < 5; ++i)
        parts.emplace_back(makePart(1, 1));

    auto selector = makeSelector(2);
    auto selected = selector.select({parts}, 0);
    auto deferred = selector.selectPartsToDefer({parts}, 0);

    EXPECT_EQ(selected.size(), 2);
    EXPECT_EQ(deferred.size(), 5);
}

TEST(TTLMoveMergeSelector, RequiresAtLeastTwoEligibleParts)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(101, 1),
            makePart(1, 0),
            makePart(1, 2),
        },
    };

    EXPECT_TRUE(makeSelector(100).select(ranges, 100).empty());
}

TEST(TTLMoveMergeSelector, DefersOnlyPartsWithAMergeablePair)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(60, 1),
            makePart(40, 1),
            makePart(200, 1),
            makePart(1, 0),
        },
    };

    auto deferred = makeSelector(100).selectPartsToDefer(ranges, 100);

    /// 60+40 fits, 40+200 and any pair with 200 does not, part with no destination is skipped.
    ASSERT_EQ(deferred.size(), 2);
    EXPECT_EQ(deferred[0].size, 60);
    EXPECT_EQ(deferred[1].size, 40);
}

TEST(TTLMoveMergeSelector, DeferRespectsDestinationAndEligibilityBoundaries)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(1, 1),
            makePart(1, 1, false),
            makePart(1, 1),
            makePart(1, 2),
            makePart(1, 2),
        },
    };

    auto deferred = makeSelector(100).selectPartsToDefer(ranges, 100);

    /// The two parts around the ineligible one have no adjacent partner; only the
    /// destination-2 pair is deferrable.
    ASSERT_EQ(deferred.size(), 2);
    EXPECT_EQ(deferred[0].level, 2);
    EXPECT_EQ(deferred[1].level, 2);
}

TEST(TTLMoveMergeSelector, DeferWithUnlimitedSizeTakesWholeSegments)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(1000, 1),
            makePart(1000, 1),
            makePart(1000, 2),
        },
    };

    auto deferred = makeSelector(100).selectPartsToDefer(ranges, 0);

    ASSERT_EQ(deferred.size(), 2);
    EXPECT_EQ(deferred[0].level, 1);
    EXPECT_EQ(deferred[1].level, 1);
}

TEST(TTLMoveMergeSelector, NothingDeferredWhenMergingIsImpossible)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(1, 1),
            makePart(1, 1),
        },
    };

    EXPECT_TRUE(makeSelector(1).selectPartsToDefer(ranges, 100).empty());
    EXPECT_TRUE(makeSelector(100).selectPartsToDefer(ranges, 1).empty());
}

TEST(TTLMoveMergeSelector, SourceRangeCapacityCanRejectMerge)
{
    IMergeSelector::PartsRanges ranges{{
        makePart(1, 1),
        makePart(1, 1),
    }};
    auto selector = makeCapacitySelector(100, {1});

    EXPECT_TRUE(selector.select(ranges, 100).empty());
    EXPECT_TRUE(selector.selectPartsToDefer(ranges, 100).empty());
}

TEST(TTLMoveMergeSelector, FindsStableTTLDescription)
{
    TTLDescriptions descriptions(2);
    descriptions[0].result_column = "ttl_1";
    descriptions[0].destination_name = "cold_1";
    descriptions[1].result_column = "ttl_2";
    descriptions[1].destination_name = "cold_2";

    TTLInfoMap ttl_infos;
    ttl_infos["ttl_1"].max = 10;
    ttl_infos["ttl_2"].max = 20;

    const auto * selected = findTTLDescriptionForTTLInfos(descriptions, ttl_infos, 20, true);

    ASSERT_EQ(selected, &descriptions[1]);
    EXPECT_EQ(selected->destination_name, "cold_2");
}


TEST(TTLMoveMergeSelector, DefersFreshLonePartWithinGrace)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(1, 1, true, /*age=*/10),
            makePart(1, 0),
            makePart(1, 1, true, /*age=*/400),
        },
    };

    auto deferred = makeSelector(100, {}, /*lone_part_grace_seconds=*/300).selectPartsToDefer(ranges, 100);

    /// Only the lone part younger than the grace period waits for a partner.
    ASSERT_EQ(deferred.size(), 1);
    EXPECT_EQ(deferred[0].age, 10);
    EXPECT_TRUE(makeSelector(100).selectPartsToDefer(ranges, 100).empty());
}

TEST(TTLMoveMergeSelector, GraceAlsoHoldsUncoveredPartsOfASegment)
{
    IMergeSelector::PartsRanges ranges{
        {
            makePart(60, 1, true, /*age=*/500),
            makePart(40, 1, true, /*age=*/500),
            makePart(200, 1, true, /*age=*/10),
        },
    };

    auto deferred = makeSelector(100, {}, /*lone_part_grace_seconds=*/300).selectPartsToDefer(ranges, 100);

    /// 60+40 is a mergeable pair; 200 exceeds the limit but is fresh, so it waits too.
    ASSERT_EQ(deferred.size(), 3);
    EXPECT_EQ(deferred[2].size, 200);
}

}
