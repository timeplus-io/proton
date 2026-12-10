#include <ExternalProtocols/Netflow/TemplateCache.h>

#include <gtest/gtest.h>

#include <chrono>

namespace DB::Netflow
{

namespace
{

Template makeTemplate(UInt16 version, UInt16 template_id, UInt32 source_id, const String & exporter_ip)
{
    Template tmpl;
    tmpl.version = version;
    tmpl.template_id = template_id;
    tmpl.source_id = source_id;
    tmpl.exporter_ip = exporter_ip;
    tmpl.last_refresh = std::chrono::steady_clock::now();
    return tmpl;
}

TemplateKey makeKey(const Template & tmpl)
{
    return TemplateKey{tmpl.version, tmpl.template_id, tmpl.source_id, tmpl.exporter_ip};
}

}

TEST(TemplateCache, ReturnsStoredTemplate)
{
    TemplateCache cache(30, 10000);
    Template tmpl;
    tmpl.version = 9;
    tmpl.template_id = 256;
    tmpl.source_id = 10;
    tmpl.exporter_ip = "10.0.0.1";
    tmpl.last_refresh = std::chrono::steady_clock::now();
    cache.put(tmpl);

    TemplateKey key{tmpl.version, tmpl.template_id, tmpl.source_id, tmpl.exporter_ip};
    auto found = cache.get(key);

    ASSERT_TRUE(found.has_value());
    EXPECT_EQ(found->template_id, tmpl.template_id);
    EXPECT_EQ(found->source_id, tmpl.source_id);
    EXPECT_EQ(found->exporter_ip, tmpl.exporter_ip);
}

TEST(TemplateCache, ExpiredTemplateIsNotReturned)
{
    TemplateCache cache(1, 10000);
    Template tmpl;
    tmpl.version = 9;
    tmpl.template_id = 100;
    tmpl.source_id = 1;
    tmpl.exporter_ip = "192.0.2.1";
    tmpl.last_refresh = std::chrono::steady_clock::now() - std::chrono::minutes(2);
    cache.put(tmpl);

    TemplateKey key{tmpl.version, tmpl.template_id, tmpl.source_id, tmpl.exporter_ip};
    auto found = cache.get(key);

    EXPECT_FALSE(found.has_value());
}

TEST(TemplateCache, CacheDurationZeroDisablesExpiry)
{
    TemplateCache cache(0, 10000);
    Template tmpl;
    tmpl.version = 10;
    tmpl.template_id = 200;
    tmpl.source_id = 2;
    tmpl.exporter_ip = "198.51.100.10";
    tmpl.last_refresh = std::chrono::steady_clock::now() - std::chrono::hours(1);
    cache.put(tmpl);

    TemplateKey key{tmpl.version, tmpl.template_id, tmpl.source_id, tmpl.exporter_ip};
    auto found = cache.get(key);

    EXPECT_TRUE(found.has_value());
}

TEST(TemplateCache, CleanupRemovesExpiredEntries)
{
    TemplateCache cache(1, 10000);
    auto now = std::chrono::steady_clock::now();

    Template expired;
    expired.version = 9;
    expired.template_id = 300;
    expired.source_id = 3;
    expired.exporter_ip = "203.0.113.1";
    expired.last_refresh = now - std::chrono::minutes(2);
    cache.put(expired);

    Template fresh;
    fresh.version = 9;
    fresh.template_id = 301;
    fresh.source_id = 3;
    fresh.exporter_ip = "203.0.113.2";
    fresh.last_refresh = now;
    cache.put(fresh);

    cache.cleanup();

    EXPECT_EQ(cache.size(), 1u);
}

TEST(TemplateCache, TotalLimitEvictsLeastRecentlyRefreshed)
{
    TemplateCache cache(30, /*max_entries=*/2, /*max_entries_per_exporter=*/100);

    const auto first = makeTemplate(9, 1, 1, "10.0.0.1");
    const auto second = makeTemplate(9, 2, 1, "10.0.0.2");
    const auto third = makeTemplate(9, 3, 1, "10.0.0.3");

    cache.put(first);
    cache.put(second);
    cache.put(third);

    EXPECT_EQ(cache.size(), 2u);
    EXPECT_FALSE(cache.get(makeKey(first)).has_value());
    EXPECT_TRUE(cache.get(makeKey(second)).has_value());
    EXPECT_TRUE(cache.get(makeKey(third)).has_value());

    auto metrics = cache.getMetrics(/*reset=*/true);
    EXPECT_EQ(metrics.templates_evicted, 1u);
}

TEST(TemplateCache, PerExporterLimitEvictsLeastRecentlyRefreshedForThatExporter)
{
    TemplateCache cache(30, /*max_entries=*/100, /*max_entries_per_exporter=*/2);

    const auto first = makeTemplate(9, 1, 1, "10.0.0.1");
    const auto second = makeTemplate(9, 2, 1, "10.0.0.1");
    const auto third = makeTemplate(9, 3, 1, "10.0.0.1");
    const auto other_exporter = makeTemplate(9, 4, 1, "10.0.0.2");

    cache.put(first);
    cache.put(second);
    cache.put(third);
    cache.put(other_exporter);

    EXPECT_EQ(cache.size(), 3u);
    EXPECT_FALSE(cache.get(makeKey(first)).has_value());
    EXPECT_TRUE(cache.get(makeKey(second)).has_value());
    EXPECT_TRUE(cache.get(makeKey(third)).has_value());
    EXPECT_TRUE(cache.get(makeKey(other_exporter)).has_value());
}

TEST(TemplateCache, RefreshingTemplateUpdatesRecency)
{
    TemplateCache cache(30, /*max_entries=*/2, /*max_entries_per_exporter=*/100);

    const auto first = makeTemplate(9, 1, 1, "10.0.0.1");
    const auto second = makeTemplate(9, 2, 1, "10.0.0.2");
    const auto third = makeTemplate(9, 3, 1, "10.0.0.3");

    cache.put(first);
    cache.put(second);
    cache.put(first); /// refresh first, making second the least recently refreshed
    cache.put(third);

    EXPECT_EQ(cache.size(), 2u);
    EXPECT_TRUE(cache.get(makeKey(first)).has_value());
    EXPECT_FALSE(cache.get(makeKey(second)).has_value());
    EXPECT_TRUE(cache.get(makeKey(third)).has_value());
}

TEST(TemplateCache, ZeroPerExporterLimitIsUnlimitedButTotalStillApplies)
{
    TemplateCache cache(30, /*max_entries=*/2, /*max_entries_per_exporter=*/0);

    cache.put(makeTemplate(9, 1, 1, "10.0.0.1"));
    cache.put(makeTemplate(9, 2, 1, "10.0.0.1"));
    cache.put(makeTemplate(9, 3, 1, "10.0.0.1"));

    EXPECT_EQ(cache.size(), 2u);
}
}
