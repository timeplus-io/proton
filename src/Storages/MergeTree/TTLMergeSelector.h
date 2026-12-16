#pragma once

#include <base/types.h>
#include <Storages/MergeTree/MergeSelector.h>
#include <Storages/TTLDescription.h>

/// proton: starts
#include <functional>
/// proton: ends
#include <map>
/// proton: starts
#include <optional>
#include <string_view>
/// proton: ends


namespace DB
{

/** Merge selector, which is used to remove values with expired ttl.
  * It selects parts to merge by greedy algorithm:
  *  1. Finds part with the most earliest expired ttl and includes it to result.
  *  2. Tries to find the longest range of parts with expired ttl, that includes part from step 1.
  * Finally, merge selector updates TTL merge timer for the selected partition
  */
class ITTLMergeSelector : public IMergeSelector
{
public:
    using PartitionIdToTTLs = std::map<String, time_t>;

    ITTLMergeSelector(PartitionIdToTTLs & merge_due_times_, time_t current_time_, Int64 merge_cooldown_time_, bool dry_run_)
        : current_time(current_time_)
        , merge_due_times(merge_due_times_)
        , merge_cooldown_time(merge_cooldown_time_)
        , dry_run(dry_run_)
    {
    }

    PartsRange select(
        const PartsRanges & parts_ranges,
        const size_t max_total_size_to_merge) override;

    /// Get TTL value for part, may depend on child type and some settings in
    /// constructor.
    virtual time_t getTTLForPart(const IMergeSelector::Part & part) const = 0;

    /// Sometimes we can check that TTL already satisfied using information
    /// stored in part and don't assign merge for such part.
    virtual bool isTTLAlreadySatisfied(const IMergeSelector::Part & part) const = 0;

protected:
    time_t current_time;

private:
    PartitionIdToTTLs & merge_due_times;
    Int64 merge_cooldown_time;
    bool dry_run;
};


/// Select parts to merge using information about delete TTL. Depending on flag
/// only_drop_parts can use max or min TTL value.
class TTLDeleteMergeSelector : public ITTLMergeSelector
{
public:
    using PartitionIdToTTLs = std::map<String, time_t>;

    TTLDeleteMergeSelector(PartitionIdToTTLs & merge_due_times_, time_t current_time_, Int64 merge_cooldown_time_,
                           bool only_drop_parts_, bool dry_run_)
        : ITTLMergeSelector(merge_due_times_, current_time_, merge_cooldown_time_, dry_run_)
        , only_drop_parts(only_drop_parts_) {}

    time_t getTTLForPart(const IMergeSelector::Part & part) const override;

    /// Delete TTL should be checked only by TTL time, there are no other ways
    /// to satisfy it.
    bool isTTLAlreadySatisfied(const IMergeSelector::Part &) const override;

private:
    bool only_drop_parts;
};

/// Select parts to merge using information about recompression TTL and
/// compression codec of existing parts.
class TTLRecompressMergeSelector : public ITTLMergeSelector
{
public:
    TTLRecompressMergeSelector(PartitionIdToTTLs & merge_due_times_, time_t current_time_, Int64 merge_cooldown_time_,
                               const TTLDescriptions & recompression_ttls_, bool dry_run_)
        : ITTLMergeSelector(merge_due_times_, current_time_, merge_cooldown_time_, dry_run_)
        , recompression_ttls(recompression_ttls_)
    {}

    /// Return part min recompression TTL.
    time_t getTTLForPart(const IMergeSelector::Part & part) const override;

    /// Checks that part's codec is not already equal to required codec
    /// according to recompression TTL. It doesn't make sense to assign such
    /// merge.
    bool isTTLAlreadySatisfied(const IMergeSelector::Part & part) const override;
private:
    TTLDescriptions recompression_ttls;
};

/// proton: starts
/** Selects consecutive parts whose MOVE TTL has expired and whose destination
  * avoids merges. The caller supplies the destination lookup so the selector
  * stays independent from storage-policy and data-part implementations.
  *
  * The selected range contains as many parts as possible within both the
  * regular merge byte limit and max_parts_to_merge_at_once. For equal part
  * counts, the smaller range is preferred.
  */
class TTLMoveMergeSelector : public IMergeSelector
{
public:
    using Destination = std::pair<DataDestinationType, std::string_view>;
    using DestinationGetter = std::function<std::optional<Destination>(const Part &)>;
    struct SourceVolume
    {
        size_t index;
        size_t max_merge_size;
    };
    using SourceVolumeGetter = std::function<SourceVolume(const Part &)>;

    TTLMoveMergeSelector(
        DestinationGetter get_destination_,
        size_t max_parts_to_merge_at_once_,
        SourceVolumeGetter get_source_volume_ = {},
        time_t lone_part_grace_seconds_ = 0)
        : get_destination(std::move(get_destination_))
        , get_source_volume(std::move(get_source_volume_))
        , max_parts_to_merge_at_once(max_parts_to_merge_at_once_)
        , lone_part_grace_seconds(lone_part_grace_seconds_)
    {
    }

    TTLMoveMergeSelector(TTLMoveMergeSelector && other) noexcept
        : get_destination(std::move(other.get_destination))
        , get_source_volume(std::move(other.get_source_volume))
        , max_parts_to_merge_at_once(other.max_parts_to_merge_at_once)
        , lone_part_grace_seconds(other.lone_part_grace_seconds)
    {
    }

    PartsRange select(const PartsRanges & parts_ranges, size_t max_total_size_to_merge) override;

    /// Parts covered by at least one capacity-valid range, plus uncovered parts
    /// younger than the grace period that may still get a merge partner. A bounded
    /// merge may therefore feed another merge, while permanently unmergeable parts can move.
    PartsRange selectPartsToDefer(const PartsRanges & parts_ranges, size_t max_total_size_to_merge) const;

    /// Whether an already-selected TTL merge can reserve its result on the
    /// highest source volume and remain eligible for later bounded merges.
    bool canMergeOnSource(const PartsRange & parts) const;

    bool isPartEligible(const Part & part) const;

private:
    struct Selection
    {
        const PartsRange * parts = nullptr;
        size_t begin = 0;
        size_t end = 0;
    };

    Selection selectRange(const PartsRanges & parts_ranges, size_t max_total_size_to_merge) const;
    bool rangeCanMerge(const PartsRange & parts, size_t begin, size_t end) const;

    DestinationGetter get_destination;
    SourceVolumeGetter get_source_volume;
    size_t max_parts_to_merge_at_once;
    time_t lone_part_grace_seconds = 0;
};
/// proton: ends
}
