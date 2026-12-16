#include <Storages/MergeTree/TTLMergeSelector.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Parsers/queryToString.h>

#include <algorithm>
#include <cmath>
/// proton: starts
#include <limits>
/// proton: ends


namespace DB
{

const String & getPartitionIdForPart(const ITTLMergeSelector::Part & part_info)
{
    const MergeTreeData::DataPartPtr & part = part_info.getDataPartPtr();
    return part->info.partition_id;
}


IMergeSelector::PartsRange ITTLMergeSelector::select(
    const PartsRanges & parts_ranges,
    const size_t max_total_size_to_merge)
{
    using Iterator = IMergeSelector::PartsRange::const_iterator;
    Iterator best_begin;
    ssize_t partition_to_merge_index = -1;
    time_t partition_to_merge_min_ttl = 0;

    /// Find most old TTL.
    for (size_t i = 0; i < parts_ranges.size(); ++i)
    {
        const auto & mergeable_parts_in_partition = parts_ranges[i];
        if (mergeable_parts_in_partition.empty())
            continue;

        const auto & partition_id = getPartitionIdForPart(mergeable_parts_in_partition.front());
        const auto & next_merge_time_for_partition = merge_due_times[partition_id];
        if (next_merge_time_for_partition > current_time)
            continue;

        for (Iterator part_it = mergeable_parts_in_partition.cbegin(); part_it != mergeable_parts_in_partition.cend(); ++part_it)
        {
            time_t ttl = getTTLForPart(*part_it);

            if (ttl && !isTTLAlreadySatisfied(*part_it) && (partition_to_merge_index == -1 || ttl < partition_to_merge_min_ttl))
            {
                partition_to_merge_min_ttl = ttl;
                partition_to_merge_index = i;
                best_begin = part_it;
            }
        }
    }

    if (partition_to_merge_index == -1 || partition_to_merge_min_ttl > current_time)
        return {};

    const auto & best_partition = parts_ranges[partition_to_merge_index];
    Iterator best_end = best_begin + 1;
    size_t total_size = 0;

    /// Find begin of range with most old TTL.
    while (true)
    {
        time_t ttl = getTTLForPart(*best_begin);

        if (!ttl || isTTLAlreadySatisfied(*best_begin) || ttl > current_time
            || (max_total_size_to_merge && total_size > max_total_size_to_merge))
        {
            /// This condition can not be satisfied on first iteration.
            ++best_begin;
            break;
        }

        total_size += best_begin->size;
        if (best_begin == best_partition.begin())
            break;

        --best_begin;
    }

    /// Find end of range with most old TTL.
    while (best_end != best_partition.end())
    {
        time_t ttl = getTTLForPart(*best_end);

        if (!ttl || isTTLAlreadySatisfied(*best_end) || ttl > current_time
            || (max_total_size_to_merge && total_size > max_total_size_to_merge))
            break;

        total_size += best_end->size;
        ++best_end;
    }

    if (!dry_run)
    {
        const auto & best_partition_id = getPartitionIdForPart(best_partition.front());
        merge_due_times[best_partition_id] = current_time + merge_cooldown_time;
    }

    return PartsRange(best_begin, best_end);
}

time_t TTLDeleteMergeSelector::getTTLForPart(const IMergeSelector::Part & part) const
{
    return only_drop_parts ? part.ttl_infos->part_max_ttl : part.ttl_infos->part_min_ttl;
}

bool TTLDeleteMergeSelector::isTTLAlreadySatisfied(const IMergeSelector::Part & part) const
{
    /// N.B. Satisfied TTL means that TTL is NOT expired.
    /// return true -- this part can not be selected
    /// return false -- this part can be selected

    /// Dropping whole part is an exception to `shall_participate_in_merges` logic.
    if (only_drop_parts)
        return false;

    /// All TTL satisfied
    if (!part.ttl_infos->hasAnyNonFinishedTTLs())
        return true;

    return !part.shall_participate_in_merges;
}

time_t TTLRecompressMergeSelector::getTTLForPart(const IMergeSelector::Part & part) const
{
    return part.ttl_infos->getMinimalMaxRecompressionTTL();
}

bool TTLRecompressMergeSelector::isTTLAlreadySatisfied(const IMergeSelector::Part & part) const
{
    /// N.B. Satisfied TTL means that TTL is NOT expired.
    /// return true -- this part can not be selected
    /// return false -- this part can be selected

    if (!part.shall_participate_in_merges)
        return true;

    if (recompression_ttls.empty())
        return false;

    auto ttl_description = selectTTLDescriptionForTTLInfos(recompression_ttls, part.ttl_infos->recompression_ttl, current_time, true);

    if (!ttl_description)
        return true;

    auto ast_to_str = [](ASTPtr query) -> String
    {
        if (!query)
            return "";
        return queryToString(query);
    };

    return ast_to_str(ttl_description->recompression_codec) == ast_to_str(part.compression_codec_desc);
}

/// proton: starts
IMergeSelector::PartsRange TTLMoveMergeSelector::select(const PartsRanges & parts_ranges, const size_t max_total_size_to_merge)
{
    const auto selection = selectRange(parts_ranges, max_total_size_to_merge);
    if (!selection.parts)
        return {};

    return PartsRange(selection.parts->begin() + selection.begin, selection.parts->begin() + selection.end);
}

TTLMoveMergeSelector::Selection
TTLMoveMergeSelector::selectRange(const PartsRanges & parts_ranges, const size_t max_total_size_to_merge) const
{
    const PartsRange * best_range = nullptr;
    size_t best_begin = 0;
    size_t best_end = 0;
    size_t best_total_size = 0;

    for (const auto & parts : parts_ranges)
    {
        std::optional<Destination> current_destination;
        size_t begin = 0;
        size_t total_size = 0;
        for (size_t end = 0; end < parts.size(); ++end)
        {
            auto destination = parts[end].shall_participate_in_merges ? get_destination(parts[end]) : std::nullopt;
            if (!destination)
            {
                current_destination.reset();
                begin = end + 1;
                total_size = 0;
                continue;
            }

            if (destination != current_destination)
            {
                current_destination = destination;
                begin = end;
                total_size = 0;
            }

            total_size += parts[end].size;
            while (begin <= end
                   && ((max_parts_to_merge_at_once && end - begin + 1 > max_parts_to_merge_at_once)
                       || (max_total_size_to_merge && total_size > max_total_size_to_merge)))
            {
                total_size -= parts[begin].size;
                ++begin;
            }

            const size_t count = end - begin + 1;
            const size_t best_count = best_end - best_begin;
            if (count >= 2 && (count > best_count || (count == best_count && total_size < best_total_size)))
            {
                best_range = &parts;
                best_begin = begin;
                best_end = end + 1;
                best_total_size = total_size;
            }
        }
    }

    if (!best_range)
        return {};

    if (rangeCanMerge(*best_range, best_begin, best_end))
        return {best_range, best_begin, best_end};

    /// A source-volume capacity can increase when a range reaches a later
    /// volume, so it is not a monotonic sliding-window constraint. If the best
    /// range does not fit, choose any fitting adjacent pair to guarantee
    /// compaction progress without a quadratic range search.
    if (max_parts_to_merge_at_once && max_parts_to_merge_at_once < 2)
        return {};

    const PartsRange * best_pair_range = nullptr;
    size_t best_pair_begin = 0;
    size_t best_pair_size = 0;
    for (const auto & parts : parts_ranges)
    {
        std::optional<Destination> previous_destination;
        for (size_t i = 0; i < parts.size(); ++i)
        {
            auto destination = parts[i].shall_participate_in_merges ? get_destination(parts[i]) : std::nullopt;
            if (destination && destination == previous_destination)
            {
                const size_t pair_size = parts[i - 1].size + parts[i].size;
                if ((!max_total_size_to_merge || pair_size <= max_total_size_to_merge) && rangeCanMerge(parts, i - 1, i + 1)
                    && (!best_pair_range || pair_size < best_pair_size))
                {
                    best_pair_range = &parts;
                    best_pair_begin = i - 1;
                    best_pair_size = pair_size;
                }
            }

            previous_destination = destination;
        }
    }

    if (!best_pair_range)
        return {};

    return {best_pair_range, best_pair_begin, best_pair_begin + 2};
}

IMergeSelector::PartsRange TTLMoveMergeSelector::selectPartsToDefer(const PartsRanges & parts_ranges, const size_t max_total_size_to_merge) const
{
    PartsRange deferred;
    if (max_parts_to_merge_at_once && max_parts_to_merge_at_once < 2)
        return deferred;

    for (const auto & parts : parts_ranges)
    {
        std::optional<Destination> current_destination;
        size_t begin = 0;

        auto flush_segment = [&](size_t end) {
            if (!current_destination || end == begin)
                return;

            /// A lone part just written or merged waits for a neighbour, otherwise
            /// continuous ingest streams one tiny part per insert to the no-merge volume.
            if (end - begin == 1)
            {
                if (parts[begin].age < lone_part_grace_seconds)
                    deferred.push_back(parts[begin]);
                return;
            }

            const size_t segment_size = end - begin;
            std::vector<SourceVolume> source_volumes;
            std::map<size_t, size_t> source_volume_limits;
            source_volumes.reserve(segment_size);
            for (size_t i = begin; i < end; ++i)
            {
                auto source_volume = get_source_volume ? get_source_volume(parts[i]) : SourceVolume{0, std::numeric_limits<size_t>::max()};
                source_volume_limits[source_volume.index] = source_volume.max_merge_size;
                source_volumes.push_back(source_volume);
            }

            std::vector<Int64> coverage_delta(segment_size + 1);
            for (const auto & [source_volume_index, source_volume_limit] : source_volume_limits)
            {
                const size_t merge_size_limit
                    = max_total_size_to_merge ? std::min(max_total_size_to_merge, source_volume_limit) : source_volume_limit;
                size_t left = 0;
                size_t total_size = 0;
                size_t parts_on_source_volume = 0;

                for (size_t right = 0; right < segment_size; ++right)
                {
                    if (source_volumes[right].index > source_volume_index)
                    {
                        left = right + 1;
                        total_size = 0;
                        parts_on_source_volume = 0;
                        continue;
                    }

                    total_size += parts[begin + right].size;
                    if (source_volumes[right].index == source_volume_index)
                        ++parts_on_source_volume;

                    while (left <= right && total_size > merge_size_limit)
                    {
                        total_size -= parts[begin + left].size;
                        if (source_volumes[left].index == source_volume_index)
                            --parts_on_source_volume;
                        ++left;
                    }

                    if (left <= right && right - left + 1 >= 2 && parts_on_source_volume)
                    {
                        ++coverage_delta[left];
                        --coverage_delta[right + 1];
                    }
                }
            }

            Int64 coverage = 0;
            for (size_t i = 0; i < segment_size; ++i)
            {
                coverage += coverage_delta[i];
                if (coverage || parts[begin + i].age < lone_part_grace_seconds)
                    deferred.push_back(parts[begin + i]);
            }
        };

        for (size_t i = 0; i < parts.size(); ++i)
        {
            auto destination = parts[i].shall_participate_in_merges ? get_destination(parts[i]) : std::nullopt;
            if (destination != current_destination)
            {
                flush_segment(i);
                current_destination = destination;
                begin = i;
            }
        }

        flush_segment(parts.size());
    }

    return deferred;
}

bool TTLMoveMergeSelector::canMergeOnSource(const PartsRange & parts) const
{
    if (parts.empty())
        return true;

    return rangeCanMerge(parts, 0, parts.size());
}

bool TTLMoveMergeSelector::isPartEligible(const Part & part) const
{
    return part.shall_participate_in_merges && get_destination(part).has_value();
}

bool TTLMoveMergeSelector::rangeCanMerge(const PartsRange & parts, size_t begin, size_t end) const
{
    if (!get_source_volume)
        return true;

    size_t total_size = parts[begin].size;
    auto source_volume = get_source_volume(parts[begin]);
    for (size_t i = begin + 1; i < end; ++i)
    {
        total_size += parts[i].size;
        auto current_source_volume = get_source_volume(parts[i]);
        if (current_source_volume.index > source_volume.index)
            source_volume = current_source_volume;
    }

    return total_size <= source_volume.max_merge_size;
}
/// proton: ends
}
