#pragma once

#include <Core/Types.h>

#include <Common/SharedMutex.h>

#include <absl/container/flat_hash_map.h>
#include <absl/hash/hash.h>
#include <boost/noncopyable.hpp>

#include <atomic>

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
    UInt64 current_size = 0;
};

class TemplateCache final : private boost::noncopyable
{
public:
    explicit TemplateCache(UInt64 cache_minutes);

    void put(const Template & tmpl);
    std::optional<Template> get(const TemplateKey & key);
    void cleanup();

    size_t size() const;

    /// Get metrics snapshot (resets counters)
    TemplateCacheMetrics getMetrics(bool reset = false);

private:
    mutable SharedMutex mutex;
    absl::flat_hash_map<TemplateKey, Template> templates;
    std::chrono::minutes cache_duration;

    /// Metrics counters
    std::atomic<UInt64> templates_received{0};
    std::atomic<UInt64> cache_hits{0};
    std::atomic<UInt64> cache_misses{0};
    std::atomic<UInt64> templates_expired{0};
};

}
