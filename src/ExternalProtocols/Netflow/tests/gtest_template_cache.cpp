#include <ExternalProtocols/Netflow/TemplateCache.h>

#include <gtest/gtest.h>

#include <chrono>

namespace DB::Netflow
{

TEST(TemplateCache, ReturnsStoredTemplate)
{
    TemplateCache cache(30);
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
    TemplateCache cache(1);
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
    TemplateCache cache(0);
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
    TemplateCache cache(1);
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

}
