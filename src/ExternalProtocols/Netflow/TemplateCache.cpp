#include <ExternalProtocols/Netflow/TemplateCache.h>


namespace DB::Netflow
{

TemplateCache::TemplateCache(UInt64 cache_minutes, UInt64 max_entries_) : TemplateCache(cache_minutes, max_entries_, 0)
{
}

TemplateCache::TemplateCache(UInt64 cache_minutes, UInt64 max_entries_, UInt64 max_entries_per_exporter_)
    : cache_duration(std::chrono::minutes(cache_minutes)), max_entries(max_entries_), max_entries_per_exporter(max_entries_per_exporter_)
{
}

void TemplateCache::eraseEntry(TemplateMap::iterator it)
{
    chassert(it != templates.end());

    auto exporter_it = exporter_lru.find(it->first.exporter_ip);
    if (exporter_it != exporter_lru.end())
    {
        exporter_it->second.erase(it->second.exporter_lru_it);
        if (exporter_it->second.empty())
            exporter_lru.erase(exporter_it);
    }

    global_lru.erase(it->second.global_lru_it);
    templates.erase(it);
}

void TemplateCache::put(const Template & tmpl)
{
    TemplateKey key{tmpl.version, tmpl.template_id, tmpl.source_id, tmpl.exporter_ip};

    std::unique_lock lock(mutex);

    if (auto it = templates.find(key); it != templates.end())
    {
        /// Refresh an existing template: update its content and LRU position.
        it->second.tmpl = tmpl;

        global_lru.erase(it->second.global_lru_it);
        global_lru.push_front(key);
        it->second.global_lru_it = global_lru.begin();

        auto exporter_it = exporter_lru.find(key.exporter_ip);
        chassert(exporter_it != exporter_lru.end());
        if (exporter_it != exporter_lru.end())
        {
            exporter_it->second.erase(it->second.exporter_lru_it);
            exporter_it->second.push_front(key);
            it->second.exporter_lru_it = exporter_it->second.begin();
        }

        templates_received.fetch_add(1, std::memory_order_relaxed);
        return;
    }

    UInt64 evicted_count = 0;

    /// The source IP of a UDP packet is trivially spoofable, so bound the number
    /// of templates a single exporter can pin in the cache even when the cache
    /// as a whole has room left.
    if (max_entries_per_exporter > 0)
    {
        while (true)
        {
            auto exporter_it = exporter_lru.find(tmpl.exporter_ip);
            if (exporter_it == exporter_lru.end() || exporter_it->second.size() < max_entries_per_exporter)
                break;

            const TemplateKey victim = exporter_it->second.back();
            auto victim_it = templates.find(victim);
            if (victim_it == templates.end())
            {
                exporter_it->second.pop_back();
                if (exporter_it->second.empty())
                    exporter_lru.erase(exporter_it);
                continue;
            }

            eraseEntry(victim_it);
            ++evicted_count;
        }
    }

    /// Bound the total number of cached templates regardless of how many distinct
    /// exporter IPs / source IDs / template IDs an attacker cycles through.
    if (max_entries > 0)
    {
        while (templates.size() >= max_entries)
        {
            if (global_lru.empty())
                break;

            const TemplateKey victim = global_lru.back();
            auto victim_it = templates.find(victim);
            if (victim_it == templates.end())
            {
                global_lru.pop_back();
                continue;
            }

            eraseEntry(victim_it);
            ++evicted_count;
        }
    }

    auto [it, inserted] = templates.try_emplace(key);
    chassert(inserted);
    it->second.tmpl = tmpl;

    global_lru.push_front(key);
    it->second.global_lru_it = global_lru.begin();

    auto & exporter_list = exporter_lru[tmpl.exporter_ip];
    exporter_list.push_front(key);
    it->second.exporter_lru_it = exporter_list.begin();

    if (evicted_count > 0)
        templates_evicted.fetch_add(evicted_count, std::memory_order_relaxed);

    templates_received.fetch_add(1, std::memory_order_relaxed);
}

std::optional<Template> TemplateCache::get(const TemplateKey & key)
{
    std::shared_lock lock(mutex);
    auto it = templates.find(key);
    if (it == templates.end())
    {
        cache_misses.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
    }

    const auto now = std::chrono::steady_clock::now();
    if (cache_duration.count() > 0 && now - it->second.tmpl.last_refresh > cache_duration)
    {
        cache_misses.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
    }

    cache_hits.fetch_add(1, std::memory_order_relaxed);
    return it->second.tmpl;
}

void TemplateCache::cleanup()
{
    if (cache_duration.count() == 0)
        return;

    const auto now = std::chrono::steady_clock::now();

    std::unique_lock lock(mutex);
    UInt64 expired_count = 0;
    for (auto it = templates.begin(); it != templates.end();)
    {
        if (now - it->second.tmpl.last_refresh > cache_duration)
        {
            auto to_erase = it++;
            eraseEntry(to_erase);
            ++expired_count;
        }
        else
        {
            ++it;
        }
    }
    if (expired_count > 0)
        templates_expired.fetch_add(expired_count, std::memory_order_relaxed);
}

size_t TemplateCache::size() const
{
    std::shared_lock lock(mutex);
    return templates.size();
}

TemplateCacheMetrics TemplateCache::getMetrics(bool reset)
{
    TemplateCacheMetrics metrics;
    if (reset)
    {
        metrics.templates_received = templates_received.exchange(0, std::memory_order_relaxed);
        metrics.cache_hits = cache_hits.exchange(0, std::memory_order_relaxed);
        metrics.cache_misses = cache_misses.exchange(0, std::memory_order_relaxed);
        metrics.templates_expired = templates_expired.exchange(0, std::memory_order_relaxed);
        metrics.templates_evicted = templates_evicted.exchange(0, std::memory_order_relaxed);
    }
    else
    {
        metrics.templates_received = templates_received.load(std::memory_order_relaxed);
        metrics.cache_hits = cache_hits.load(std::memory_order_relaxed);
        metrics.cache_misses = cache_misses.load(std::memory_order_relaxed);
        metrics.templates_expired = templates_expired.load(std::memory_order_relaxed);
        metrics.templates_evicted = templates_evicted.load(std::memory_order_relaxed);
    }
    metrics.current_size = size();
    return metrics;
}
}
