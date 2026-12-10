#pragma once

#include <Core/Types.h>

#include <Common/SharedMutex.h>

#include <absl/container/flat_hash_map.h>
#include <absl/hash/hash.h>
#include <boost/noncopyable.hpp>

#include <atomic>
#include <list>
#include <optional>

namespace DB::Netflow
{

struct TemplateField
{
    UInt16 type = 0;
    UInt16 length = 0;
    UInt32 enterprise_id = 0;
    String name;
};

struct Template
{
    UInt16 version = 0; /// 9 for V9, 10 for IPFIX - prevents cross-version collisions
    UInt16 template_id = 0;
    UInt32 source_id = 0;
    String exporter_ip;
    std::vector<TemplateField> fields;
    std::chrono::steady_clock::time_point last_refresh;
};

struct TemplateKey
{
    UInt16 version = 0; /// 9 for V9, 10 for IPFIX
    UInt16 template_id = 0;
    UInt32 source_id = 0;
    String exporter_ip;

    bool operator==(const TemplateKey & other) const
    {
        return version == other.version && template_id == other.template_id && source_id == other.source_id && exporter_ip == other.exporter_ip;
    }

    template <typename H>
    friend H AbslHashValue(H h, const TemplateKey & key)
    {
        return H::combine(std::move(h), key.version, key.template_id, key.source_id, key.exporter_ip);
    }
};

/// Metrics snapshot for template cache operations
struct TemplateCacheMetrics
{
    UInt64 templates_received = 0;
    UInt64 cache_hits = 0;
    UInt64 cache_misses = 0;
    UInt64 templates_expired = 0;
    UInt64 templates_evicted = 0;
    UInt64 current_size = 0;
};

class TemplateCache final : private boost::noncopyable
{
public:
    TemplateCache(UInt64 cache_minutes, UInt64 max_entries_);
    TemplateCache(UInt64 cache_minutes, UInt64 max_entries_, UInt64 max_entries_per_exporter_);

    void put(const Template & tmpl);
    std::optional<Template> get(const TemplateKey & key);
    void cleanup();

    size_t size() const;

    /// Get metrics snapshot (resets counters)
    TemplateCacheMetrics getMetrics(bool reset = false);

private:
    struct Entry
    {
        Template tmpl;
        std::list<TemplateKey>::iterator global_lru_it;
        std::list<TemplateKey>::iterator exporter_lru_it;
    };

    using TemplateMap = absl::flat_hash_map<TemplateKey, Entry>;
    using LruList = std::list<TemplateKey>;

    /// Remove an entry from the map and from both LRU indexes.
    void eraseEntry(TemplateMap::iterator it);

    mutable SharedMutex mutex;
    TemplateMap templates;
    /// Most recently refreshed keys are at the front. Used for global eviction.
    LruList global_lru;
    /// Per-exporter LRU lists, most recently refreshed at the front. Used to
    /// prevent a single (possibly spoofed) exporter from monopolizing the cache.
    absl::flat_hash_map<String, LruList> exporter_lru;
    std::chrono::minutes cache_duration;
    UInt64 max_entries;
    UInt64 max_entries_per_exporter;

    /// Metrics counters
    std::atomic<UInt64> templates_received{0};
    std::atomic<UInt64> cache_hits{0};
    std::atomic<UInt64> cache_misses{0};
    std::atomic<UInt64> templates_expired{0};
    std::atomic<UInt64> templates_evicted{0};
};

}
