#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Formats/KafkaSchemaRegistry.h>

#include <map>
#include <vector>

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

KafkaSchemaRegistrySchema makeSchema(const String & text)
{
    KafkaSchemaRegistrySchema schema;
    schema.schema = text;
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

/// Serves a fixed schema per (subject, version) and records which candidates were fetched.
class FakeSubjects
{
public:
    void add(const String & subject, UInt32 version, KafkaSchemaRegistrySchema schema)
    {
        schemas.emplace(subject + "@" + std::to_string(version), std::move(schema));
    }

    KafkaSchemaRegistrySchema fetch(const String & subject, UInt32 version)
    {
        fetched.emplace_back(subject);

        auto it = schemas.find(subject + "@" + std::to_string(version));
        if (it == schemas.end())
            throw Exception(ErrorCodes::RESOURCE_NOT_FOUND, "Unknown subject {}@{}", subject, version);

        return it->second;
    }

    KafkaSchemaRegistrySubjectFetcher fetcher() { return [this](const String & s, UInt32 v) { return fetch(s, v); }; }

    std::vector<String> fetched;
    std::map<String, KafkaSchemaRegistrySchema> schemas;
};

}

/// A global schema id is derived from the schema text, so several subjects can share one id. An
/// empty `expected_schema` cannot discriminate, so the first candidate is used.
TEST(KafkaSchemaRegistrySubjectSelection, EmptyExpectedSchemaTakesTheFirstCandidate)
{
    FakeSubjects subjects;
    subjects.add("a", 1, makeSchema("schema-a"));
    subjects.add("b", 1, makeSchema("schema-b"));

    const std::vector<KafkaSchemaRegistrySubjectVersion> candidates{{"a", 1}, {"b", 1}};
    auto chosen = selectSubjectOwningSchema(candidates, /*expected_schema=*/{}, subjects.fetcher());

    EXPECT_EQ(chosen.schema, "schema-a");
    EXPECT_EQ(subjects.fetched, (std::vector<String>{"a"}));
}

TEST(KafkaSchemaRegistrySubjectSelection, FindsTheOwningSubject)
{
    FakeSubjects subjects;
    subjects.add("a", 1, makeSchema("schema-a"));
    subjects.add("b", 2, makeSchema("schema-b"));
    subjects.add("c", 1, makeSchema("schema-c"));

    const std::vector<KafkaSchemaRegistrySubjectVersion> candidates{{"a", 1}, {"b", 2}, {"c", 1}};
    auto chosen = selectSubjectOwningSchema(candidates, /*expected_schema=*/"schema-b", subjects.fetcher());

    EXPECT_EQ(chosen.schema, "schema-b");
    /// The search stops at the match.
    EXPECT_EQ(subjects.fetched, (std::vector<String>{"a", "b"}));
}

/// None of the candidates holds the caller's text: fall back to the first one rather than
/// failing, because the caller reports its original error anyway.
TEST(KafkaSchemaRegistrySubjectSelection, FallsBackToTheFirstCandidateWhenNothingMatches)
{
    FakeSubjects subjects;
    subjects.add("a", 1, makeSchema("schema-a"));
    subjects.add("b", 1, makeSchema("schema-b"));

    const std::vector<KafkaSchemaRegistrySubjectVersion> candidates{{"a", 1}, {"b", 1}};
    auto chosen = selectSubjectOwningSchema(candidates, /*expected_schema=*/"something-else", subjects.fetcher());

    EXPECT_EQ(chosen.schema, "schema-a");
    EXPECT_EQ(subjects.fetched, (std::vector<String>{"a", "b"}));
}

/// The chosen schema carries its own references, which is what the caller returns.
TEST(KafkaSchemaRegistrySubjectSelection, ChosenSchemaCarriesItsReferences)
{
    KafkaSchemaRegistrySchema owner;
    owner.schema = "with-reference";
    owner.references.push_back(makeReference("other.proto", "other", 3));

    FakeSubjects subjects;
    subjects.add("a", 1, makeSchema("no-reference"));
    subjects.add("b", 1, std::move(owner));

    const std::vector<KafkaSchemaRegistrySubjectVersion> candidates{{"a", 1}, {"b", 1}};
    auto chosen = selectSubjectOwningSchema(candidates, /*expected_schema=*/"with-reference", subjects.fetcher());

    ASSERT_EQ(chosen.references.size(), 1u);
    EXPECT_EQ(chosen.references.front().name, "other.proto");
    EXPECT_EQ(chosen.references.front().subject, "other");
    EXPECT_EQ(chosen.references.front().version, 3u);
}
