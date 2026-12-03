#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Formats/KafkaSchemaRegistryReferences.h>

#include <map>

namespace DB
{
namespace ErrorCodes
{
extern const int RESOURCE_NOT_FOUND;
}
}

using namespace DB;

namespace
{

KafkaSchemaRegistrySchema makeSchema(const String & text, std::vector<KafkaSchemaRegistryReference> references = {})
{
    KafkaSchemaRegistrySchema schema;
    schema.schema = text;
    schema.references = std::move(references);
    return schema;
}

KafkaSchemaRegistryReference makeReference(const String & name, const String & subject, UInt32 version)
{
    KafkaSchemaRegistryReference reference;
    reference.name = name;
    reference.subject = subject;
    reference.version = version;
    return reference;
}

/// Serves a fixed set of schemas keyed by "<subject>@<version>" and records the fetch order.
class FakeRegistry
{
public:
    void add(const String & subject, UInt32 version, KafkaSchemaRegistrySchema schema)
    {
        schemas.emplace(subject + "@" + std::to_string(version), std::move(schema));
    }

    KafkaSchemaRegistrySchema fetch(const KafkaSchemaRegistryReference & reference)
    {
        fetched.push_back(reference);

        auto it = schemas.find(reference.subject + "@" + std::to_string(reference.version));
        if (it == schemas.end())
            throw Exception(ErrorCodes::RESOURCE_NOT_FOUND, "Unknown subject {}@{}", reference.subject, reference.version);

        return it->second;
    }

    KafkaSchemaRegistrySchemaFetcher fetcher() { return [this](const KafkaSchemaRegistryReference & r) { return fetch(r); }; }

    std::vector<KafkaSchemaRegistryReference> fetched;
    std::unordered_map<String, KafkaSchemaRegistrySchema> schemas;
};

}

/// A -> B -> C: C must be reported before B, and the root itself is never reported.
TEST(KafkaSchemaRegistryReferences, LinearChainIsDependencyOrdered)
{
    FakeRegistry registry;
    registry.add("b", 1, makeSchema("b", {makeReference("c.proto", "c", 2)}));
    registry.add("c", 2, makeSchema("c"));

    auto closure = resolveKafkaSchemaRegistryReferences(
        makeSchema("a", {makeReference("b.proto", "b", 1)}), registry.fetcher());

    ASSERT_EQ(closure.ordered.size(), 2u);
    EXPECT_EQ(closure.ordered[0].schema.schema, "c");
    EXPECT_EQ(closure.ordered[0].reference.name, "c.proto");
    EXPECT_EQ(closure.ordered[1].schema.schema, "b");
    EXPECT_EQ(registry.fetched.size(), 2u);
}

/// A -> {B, C}, B -> D, C -> D: D is fetched and reported exactly once.
TEST(KafkaSchemaRegistryReferences, DiamondIsDeduplicated)
{
    FakeRegistry registry;
    registry.add("b", 1, makeSchema("b", {makeReference("d.proto", "d", 1)}));
    registry.add("c", 1, makeSchema("c", {makeReference("d.proto", "d", 1)}));
    registry.add("d", 1, makeSchema("d"));

    auto closure = resolveKafkaSchemaRegistryReferences(
        makeSchema("a", {makeReference("b.proto", "b", 1), makeReference("c.proto", "c", 1)}), registry.fetcher());

    ASSERT_EQ(closure.ordered.size(), 3u);

    std::vector<String> order;
    for (const auto & entry : closure.ordered)
        order.push_back(entry.schema.schema);

    EXPECT_EQ(order, (std::vector<String>{"d", "b", "c"}));
    EXPECT_EQ(registry.fetched.size(), 3u);
}

/// The same import path may resolve to different subjects for different parents; both are kept.
TEST(KafkaSchemaRegistryReferences, SameNameResolvesPerParent)
{
    FakeRegistry registry;
    registry.add("b", 1, makeSchema("b", {makeReference("common.proto", "common-v1", 1)}));
    registry.add("c", 1, makeSchema("c", {makeReference("common.proto", "common-v2", 1)}));
    registry.add("common-v1", 1, makeSchema("common-v1"));
    registry.add("common-v2", 1, makeSchema("common-v2"));

    auto closure = resolveKafkaSchemaRegistryReferences(
        makeSchema("a", {makeReference("b.proto", "b", 1), makeReference("c.proto", "c", 1)}), registry.fetcher());

    ASSERT_EQ(closure.ordered.size(), 4u);

    /// Each parent sees its own version of "common.proto".
    EXPECT_EQ(closure.find(makeReference("common.proto", "common-v1", 1))->schema, "common-v1");
    EXPECT_EQ(closure.find(makeReference("common.proto", "common-v2", 1))->schema, "common-v2");
}

TEST(KafkaSchemaRegistryReferences, UnknownReferenceIsNotFound)
{
    FakeRegistry registry;
    registry.add("b", 1, makeSchema("b"));

    auto closure = resolveKafkaSchemaRegistryReferences(makeSchema("a", {makeReference("b.proto", "b", 1)}), registry.fetcher());

    EXPECT_EQ(closure.find(makeReference("b.proto", "b", 1))->schema, "b");
    EXPECT_EQ(closure.find(makeReference("b.proto", "b", 2)), nullptr);
}

TEST(KafkaSchemaRegistryReferences, CycleIsRejected)
{
    /// Both subjects must exist, otherwise the lookup would fail before the cycle is detected.
    FakeRegistry registry;
    registry.add("a", 1, makeSchema("a", {makeReference("b.proto", "b", 1)}));
    registry.add("b", 1, makeSchema("b", {makeReference("a.proto", "a", 1)}));

    try
    {
        resolveKafkaSchemaRegistryReferences(makeSchema("a", {makeReference("b.proto", "b", 1)}), registry.fetcher());
        FAIL() << "expected an exception";
    }
    catch (const Exception & e)
    {
        EXPECT_NE(e.message().find("Circular"), String::npos) << e.message();
    }
}

TEST(KafkaSchemaRegistryReferences, DepthLimitIsEnforced)
{
    FakeRegistry registry;
    for (UInt32 i = 1; i < 20; ++i)
        registry.add("s" + std::to_string(i), 1, makeSchema("s" + std::to_string(i), {makeReference("next.proto", "s" + std::to_string(i + 1), 1)}));
    registry.add("s20", 1, makeSchema("s20"));

    EXPECT_THROW(
        resolveKafkaSchemaRegistryReferences(makeSchema("root", {makeReference("next.proto", "s1", 1)}), registry.fetcher(), /*max_depth=*/4),
        Exception);

    /// The same graph resolves fine with a sufficient depth limit.
    EXPECT_NO_THROW(
        resolveKafkaSchemaRegistryReferences(makeSchema("root", {makeReference("next.proto", "s1", 1)}), registry.fetcher(), /*max_depth=*/32));
}

TEST(KafkaSchemaRegistryReferences, FetchFailureNamesTheReference)
{
    FakeRegistry registry;

    try
    {
        resolveKafkaSchemaRegistryReferences(makeSchema("a", {makeReference("missing.proto", "missing", 7)}), registry.fetcher());
        FAIL() << "expected an exception";
    }
    catch (const Exception & e)
    {
        const String message = e.message();
        EXPECT_NE(message.find("missing.proto"), String::npos) << message;
        EXPECT_NE(message.find("missing@7"), String::npos) << message;
    }
}
