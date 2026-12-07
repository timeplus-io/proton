#include <ExternalProtocols/Netflow/TemplateCache.h>


namespace DB::Netflow
{

TemplateCache::TemplateCache(UInt64 cache_minutes) : cache_duration(std::chrono::minutes(cache_minutes))
{
}

void TemplateCache::put(const Template & tmpl)
{
    TemplateKey key{tmpl.version, tmpl.template_id, tmpl.source_id, tmpl.exporter_ip};

    std::unique_lock lock(mutex);
    templates[key] = tmpl;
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
    if (cache_duration.count() > 0 && now - it->second.last_refresh > cache_duration)
    {
        cache_misses.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
    }

    cache_hits.fetch_add(1, std::memory_order_relaxed);
    return it->second;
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
        if (now - it->second.last_refresh > cache_duration)
        {
            templates.erase(it++);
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
    }
    else
    {
        metrics.templates_received = templates_received.load(std::memory_order_relaxed);
        metrics.cache_hits = cache_hits.load(std::memory_order_relaxed);
        metrics.cache_misses = cache_misses.load(std::memory_order_relaxed);
        metrics.templates_expired = templates_expired.load(std::memory_order_relaxed);
    }
    metrics.current_size = size();
    return metrics;
}
}
