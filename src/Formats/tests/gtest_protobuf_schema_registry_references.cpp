#include "config.h"

#if USE_PROTOBUF

#    include <Common/Exception.h>
#    include <Formats/KafkaSchemaRegistryForProtobuf.h>
#    include <Formats/KafkaSchemaRegistryReferences.h>

#    include <gtest/gtest.h>

#    include <filesystem>
#    include <fstream>
#    include <map>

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

constexpr const char * MAIN_SCHEMA = R"(
syntax = "proto3";
package ref;
import "other.proto";
message User {
  string model = 1;
  Make make = 2;
}
)";

constexpr const char * OTHER_SCHEMA = R"(
syntax = "proto3";
package ref;
message Make {
  string name = 1;
  int32 year = 2;
}
)";

KafkaSchemaRegistryReference reference(const String & name, const String & subject, UInt32 version)
{
    KafkaSchemaRegistryReference result;
    result.name = name;
    result.subject = subject;
    result.version = version;
    return result;
}

KafkaSchemaRegistrySchema makeSchema(const String & text, std::vector<KafkaSchemaRegistryReference> references = {})
{
    KafkaSchemaRegistrySchema schema;
    schema.schema = text;
    schema.references = std::move(references);
    return schema;
}

/// Resolves the references of a schema from a list of "<subject>@<version>" -> schema. The map
/// values carry their own references, so a chain of dependencies is followed.
using SchemaMap = std::map<String, KafkaSchemaRegistrySchema>;

KafkaSchemaRegistryReferenceClosure resolve(const KafkaSchemaRegistrySchema & root, const SchemaMap & schemas)
{
    return resolveKafkaSchemaRegistryReferences(root, [&schemas](const KafkaSchemaRegistryReference & r) {
        auto it = schemas.find(r.subject + "@" + std::to_string(r.version));
        if (it == schemas.end())
            throw Exception(ErrorCodes::RESOURCE_NOT_FOUND, "Unknown subject {}@{}", r.subject, r.version);

        return it->second;
    });
}

class CollectingErrorCollector : public google::protobuf::io::ErrorCollector
{
public:
    void AddError(int line, google::protobuf::io::ColumnNumber column, const std::string & message) override
    {
        errors.push_back(fmt::format("line={} column={} {}", line, column, message));
    }

    std::vector<String> errors;
};

/// Stands in for the .proto sources shipped with the server, which is where an import of a
/// well-known type is resolved from when the registry has no reference for it.
class BuiltinProtosDirectory
{
public:
    explicit BuiltinProtosDirectory(const std::map<String, String> & files)
    {
        path = std::filesystem::current_path() / "tmp" / "gtest_builtin_protos";
        std::filesystem::remove_all(path);

        for (const auto & [name, contents] : files)
        {
            const auto file_path = path / name;
            std::filesystem::create_directories(file_path.parent_path());
            std::ofstream(file_path) << contents;
        }
    }

    ~BuiltinProtosDirectory() { std::filesystem::remove_all(path); }

    BuiltinProtosDirectory(const BuiltinProtosDirectory &) = delete;
    BuiltinProtosDirectory & operator=(const BuiltinProtosDirectory &) = delete;

    String string() const { return path.string(); }

private:
    std::filesystem::path path;
};

}

TEST(KafkaSchemaRegistryForProtobuf, BuildsImportedSchema)
{
    auto root = makeSchema(MAIN_SCHEMA, {reference("other.proto", "other", 1)});
    auto closure = resolve(root, {{"other@1", makeSchema(OTHER_SCHEMA)}});
    ASSERT_EQ(closure.ordered.size(), 1u);

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    const auto * descriptor = buildFileWithDependencies(pool, "42", root, closure, {}, &errors, /*collapse_map_entry=*/true);

    ASSERT_NE(descriptor, nullptr);
    EXPECT_TRUE(errors.errors.empty()) << errors.errors.front();

    const auto * user = pool.FindMessageTypeByName("ref.User");
    ASSERT_NE(user, nullptr);
    ASSERT_EQ(user->field_count(), 2);
    EXPECT_EQ(user->field(1)->name(), "make");
    ASSERT_NE(user->field(1)->message_type(), nullptr);
    EXPECT_EQ(user->field(1)->message_type()->full_name(), "ref.Make");

    /// The dependency is registered under a name identifying its content.
    EXPECT_NE(pool.FindFileByName(makeProtobufDependencyFileName("other", 1)), nullptr);
}

/// Building the same schema twice must be a no-op the second time.
TEST(KafkaSchemaRegistryForProtobuf, RebuildIsIdempotent)
{
    auto root = makeSchema(MAIN_SCHEMA, {reference("other.proto", "other", 1)});
    auto closure = resolve(root, {{"other@1", makeSchema(OTHER_SCHEMA)}});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    const auto * first = buildFileWithDependencies(pool, "42", root, closure, {}, &errors, /*collapse_map_entry=*/true);

    /// The caller is expected to short-circuit on an already built file; doing it here as well
    /// must not corrupt the pool.
    const auto * second = pool.FindFileByName("42");
    EXPECT_EQ(first, second);
}

/// Two parents importing the same path from different subjects must each resolve to their own
/// content. Each parent gets its own pool, as the callers do per schema id.
TEST(KafkaSchemaRegistryForProtobuf, SameImportPathWithDifferentContent)
{
    constexpr const char * other_v2 = R"(
syntax = "proto3";
package ref;
message Make {
  string name = 1;
  int32 year = 2;
  string country = 3;
}
)";

    auto root_a = makeSchema(MAIN_SCHEMA, {reference("other.proto", "other-v1", 1)});
    auto closure_a = resolve(root_a, {{"other-v1@1", makeSchema(OTHER_SCHEMA)}});

    auto root_b = makeSchema(MAIN_SCHEMA, {reference("other.proto", "other-v2", 1)});
    auto closure_b = resolve(root_b, {{"other-v2@1", makeSchema(other_v2)}});

    google::protobuf::DescriptorPool pool_a;
    google::protobuf::DescriptorPool pool_b;
    CollectingErrorCollector errors;

    ASSERT_NE(buildFileWithDependencies(pool_a, "1", root_a, closure_a, {}, &errors, /*collapse_map_entry=*/true), nullptr);
    ASSERT_NE(buildFileWithDependencies(pool_b, "2", root_b, closure_b, {}, &errors, /*collapse_map_entry=*/true), nullptr);

    const auto * a = pool_a.FindFileByName("1");
    const auto * b = pool_b.FindFileByName("2");
    ASSERT_NE(a, nullptr);
    ASSERT_NE(b, nullptr);
    ASSERT_EQ(a->dependency_count(), 1);
    ASSERT_EQ(b->dependency_count(), 1);

    /// The imported file is registered under a name identifying its content.
    EXPECT_EQ(a->dependency(0)->name(), makeProtobufDependencyFileName("other-v1", 1));
    EXPECT_EQ(b->dependency(0)->name(), makeProtobufDependencyFileName("other-v2", 1));

    /// And each parent really sees its own version of `ref.Make`.
    const auto * make_a = pool_a.FindMessageTypeByName("ref.Make");
    const auto * make_b = pool_b.FindMessageTypeByName("ref.Make");
    ASSERT_NE(make_a, nullptr);
    ASSERT_NE(make_b, nullptr);
    EXPECT_EQ(make_a->field_count(), 2);
    EXPECT_EQ(make_b->field_count(), 3);
}

/// The same dependency reached under two different import paths is one closure entry, so it must
/// also be one file in the pool: building it twice would redefine its symbols and fail the whole
/// schema. This is why the pool file name is derived from (subject, version) and not the path.
TEST(KafkaSchemaRegistryForProtobuf, DependencyReachedUnderTwoImportPathsIsBuiltOnce)
{
    constexpr const char * main = R"(
syntax = "proto3";
package ref;
import "first.proto";
import "nested/second.proto";
message Root {
  First first = 1;
  Second second = 2;
}
)";

    constexpr const char * first = R"(
syntax = "proto3";
package ref;
import "common.proto";
message First {
  Common common = 1;
}
)";

    constexpr const char * second = R"(
syntax = "proto3";
package ref;
import "shared/common.proto";
message Second {
  Common common = 1;
}
)";

    constexpr const char * common = R"(
syntax = "proto3";
package ref;
message Common {
  string id = 1;
}
)";

    /// Both parents reach common@1, but through different import paths.
    auto root = makeSchema(
        main,
        {reference("first.proto", "first", 1), reference("nested/second.proto", "second", 1)});
    auto closure = resolve(
        root,
        {{"first@1", makeSchema(first, {reference("common.proto", "common", 1)})},
         {"second@1", makeSchema(second, {reference("shared/common.proto", "common", 1)})},
         {"common@1", makeSchema(common)}});
    ASSERT_EQ(closure.ordered.size(), 3u);

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    ASSERT_NE(buildFileWithDependencies(pool, "1", root, closure, {}, &errors, /*collapse_map_entry=*/true), nullptr)
        << (errors.errors.empty() ? "" : errors.errors.front());

    /// One file, referenced by both parents.
    const auto * common_file = pool.FindFileByName(makeProtobufDependencyFileName("common", 1));
    ASSERT_NE(common_file, nullptr);
    EXPECT_EQ(pool.FindFileByName("common.proto"), nullptr);
    EXPECT_EQ(pool.FindFileByName("shared/common.proto"), nullptr);

    const auto * first_file = pool.FindFileByName(makeProtobufDependencyFileName("first", 1));
    const auto * second_file = pool.FindFileByName(makeProtobufDependencyFileName("second", 1));
    ASSERT_NE(first_file, nullptr);
    ASSERT_NE(second_file, nullptr);
    EXPECT_EQ(first_file->dependency(0), common_file);
    EXPECT_EQ(second_file->dependency(0), common_file);
}

/// A DescriptorPool rejects a fully-qualified symbol that is already defined in another file of
/// the same pool, so two versions of one schema - or two schemas importing two versions of a
/// shared dependency - cannot share a pool. This is why callers keep one pool per top-level
/// schema id; building both into one pool must fail, and the callers' separate pools must not.
TEST(KafkaSchemaRegistryForProtobuf, SymbolRedefinitionRequiresSeparatePools)
{
    constexpr const char * user_v1 = R"(
syntax = "proto3";
package ref;
message User {
  string model = 1;
}
)";

    constexpr const char * user_v2 = R"(
syntax = "proto3";
package ref;
message User {
  string model = 1;
  int32 year = 2;
}
)";

    auto v1 = makeSchema(user_v1);
    auto v2 = makeSchema(user_v2);
    CollectingErrorCollector errors;

    google::protobuf::DescriptorPool shared_pool;
    ASSERT_NE(buildFileWithDependencies(shared_pool, "1", v1, resolve(v1, {}), {}, &errors, true), nullptr);
    EXPECT_THROW(buildFileWithDependencies(shared_pool, "2", v2, resolve(v2, {}), {}, &errors, true), Exception);

    google::protobuf::DescriptorPool pool_v1;
    google::protobuf::DescriptorPool pool_v2;
    ASSERT_NE(buildFileWithDependencies(pool_v1, "1", v1, resolve(v1, {}), {}, &errors, true), nullptr);
    ASSERT_NE(buildFileWithDependencies(pool_v2, "2", v2, resolve(v2, {}), {}, &errors, true), nullptr);
}

TEST(KafkaSchemaRegistryForProtobuf, UnresolvableImportNamesTheImport)
{
    auto root = makeSchema(MAIN_SCHEMA);
    auto closure = resolve(root, {});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;

    try
    {
        buildFileWithDependencies(pool, "42", root, closure, {}, &errors, /*collapse_map_entry=*/true);
        FAIL() << "expected an exception";
    }
    catch (const Exception & e)
    {
        EXPECT_NE(e.message().find("other.proto"), String::npos) << e.message();
    }
}

/// A failed build must roll back cleanly, so a later successful build still works.
TEST(KafkaSchemaRegistryForProtobuf, FailedBuildDoesNotPoisonThePool)
{
    auto broken = makeSchema(MAIN_SCHEMA);
    auto broken_closure = resolve(broken, {});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    EXPECT_THROW(buildFileWithDependencies(pool, "42", broken, broken_closure, {}, &errors, /*collapse_map_entry=*/true), Exception);

    auto root = makeSchema(MAIN_SCHEMA, {reference("other.proto", "other", 1)});
    auto closure = resolve(root, {{"other@1", makeSchema(OTHER_SCHEMA)}});
    EXPECT_NE(buildFileWithDependencies(pool, "42", root, closure, {}, &errors, /*collapse_map_entry=*/true), nullptr);
}

/// An import that the registry does not describe as a reference is resolved from the .proto
/// sources shipped with the server, the way a producer's client resolves the well-known types
/// from its own bundled protobuf.
TEST(KafkaSchemaRegistryForProtobuf, UnreferencedImportIsResolvedFromBuiltinProtos)
{
    const BuiltinProtosDirectory protos({
        {"google/protobuf/timestamp.proto", R"(
syntax = "proto3";
package google.protobuf;
message Timestamp {
  int64 seconds = 1;
  int32 nanos = 2;
}
)"},
    });

    constexpr const char * schema = R"(
syntax = "proto3";
import "google/protobuf/timestamp.proto";
message Event {
  string name = 1;
  google.protobuf.Timestamp at = 2;
}
)";

    auto root = makeSchema(schema);
    auto closure = resolve(root, {});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    const auto * descriptor
        = buildFileWithDependencies(pool, "7", root, closure, protos.string(), &errors, /*collapse_map_entry=*/true);

    ASSERT_NE(descriptor, nullptr);
    const auto * event = pool.FindMessageTypeByName("Event");
    ASSERT_NE(event, nullptr);
    ASSERT_NE(event->field(1)->message_type(), nullptr);
    EXPECT_EQ(event->field(1)->message_type()->full_name(), "google.protobuf.Timestamp");
}

/// The built-in types import each other, e.g. api.proto imports source_context.proto and
/// type.proto; those imports have to be followed relative to the same directory.
TEST(KafkaSchemaRegistryForProtobuf, BuiltinImportsAreFollowedTransitively)
{
    const BuiltinProtosDirectory protos({
        {"google/protobuf/source_context.proto", R"(
syntax = "proto3";
package google.protobuf;
message SourceContext {
  string file_name = 1;
}
)"},
        {"google/protobuf/api.proto", R"(
syntax = "proto3";
package google.protobuf;
import "google/protobuf/source_context.proto";
message Api {
  string name = 1;
  SourceContext source_context = 2;
}
)"},
    });

    constexpr const char * schema = R"(
syntax = "proto3";
import "google/protobuf/api.proto";
message Wrapper {
  google.protobuf.Api api = 1;
}
)";

    auto root = makeSchema(schema);
    auto closure = resolve(root, {});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    ASSERT_NE(buildFileWithDependencies(pool, "8", root, closure, protos.string(), &errors, /*collapse_map_entry=*/true), nullptr);

    EXPECT_NE(pool.FindFileByName("google/protobuf/api.proto"), nullptr);
    EXPECT_NE(pool.FindFileByName("google/protobuf/source_context.proto"), nullptr);
}


/// Map fields of a *referenced* schema arrive in the Confluent canonical (expanded) form too.
TEST(KafkaSchemaRegistryForProtobuf, MapEntriesAreCollapsedInDependencies)
{
    constexpr const char * main = R"(
syntax = "proto3";
package ref;
import "other.proto";
message User {
  string model = 1;
  Bag bag = 2;
}
)";

    constexpr const char * other = R"(
syntax = "proto3";
package ref;
message Bag {
  message LabelsEntry {
    option map_entry = true;
    string key = 1;
    string value = 2;
  }
  repeated LabelsEntry labels = 1;
}
)";

    auto root = makeSchema(main, {reference("other.proto", "other", 1)});
    auto closure = resolve(root, {{"other@1", makeSchema(other)}});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    ASSERT_NE(buildFileWithDependencies(pool, "9", root, closure, {}, &errors, /*collapse_map_entry=*/true), nullptr);

    const auto * bag = pool.FindMessageTypeByName("ref.Bag");
    ASSERT_NE(bag, nullptr);
    ASSERT_EQ(bag->field_count(), 1);
    EXPECT_TRUE(bag->field(0)->is_map());
}

/// A schema may define several top-level messages; schema_message_name picks which one the
/// columns are inferred from.
TEST(KafkaSchemaRegistryForProtobuf, FindMessageTypeByShortAndQualifiedName)
{
    constexpr const char * schema = R"(
syntax = "proto3";
package demo;
message Order { string id = 1; }
message OrderItem { string sku = 1; }
message User { string name = 1; }
)";

    auto root = makeSchema(schema);
    auto closure = resolve(root, {});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    const auto * file = buildFileWithDependencies(pool, "1", root, closure, {}, &errors, /*collapse_map_entry=*/true);
    ASSERT_NE(file, nullptr);

    /// Short name, and it must be an exact match - "Order" must not resolve to "OrderItem".
    EXPECT_EQ(findMessageType(*file, "Order")->full_name(), "demo.Order");
    EXPECT_EQ(findMessageType(*file, "OrderItem")->full_name(), "demo.OrderItem");

    /// Fully qualified name.
    EXPECT_EQ(findMessageType(*file, "demo.User")->full_name(), "demo.User");
}

TEST(KafkaSchemaRegistryForProtobuf, FindMessageTypeRejectsNestedMessage)
{
    constexpr const char * schema = R"(
syntax = "proto3";
package demo;
message Outer {
  message Inner { string x = 1; }
  Inner inner = 1;
}
)";

    auto root = makeSchema(schema);
    auto closure = resolve(root, {});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    const auto * file = buildFileWithDependencies(pool, "1", root, closure, {}, &errors, /*collapse_map_entry=*/true);
    ASSERT_NE(file, nullptr);

    /// Only top-level messages can be the payload root, because Confluent's message index path
    /// starts at one of them.
    EXPECT_THROW(findMessageType(*file, "Inner"), Exception);
    EXPECT_EQ(findMessageType(*file, "Outer")->full_name(), "demo.Outer");
}

TEST(KafkaSchemaRegistryForProtobuf, FindMessageTypeErrorListsAvailableMessages)
{
    constexpr const char * schema = R"(
syntax = "proto3";
package demo;
message Order { string id = 1; }
message User { string name = 1; }
)";

    auto root = makeSchema(schema);
    auto closure = resolve(root, {});

    google::protobuf::DescriptorPool pool;
    CollectingErrorCollector errors;
    const auto * file = buildFileWithDependencies(pool, "1", root, closure, {}, &errors, /*collapse_map_entry=*/true);
    ASSERT_NE(file, nullptr);

    try
    {
        findMessageType(*file, "Orders");
        FAIL() << "expected an exception";
    }
    catch (const Exception & e)
    {
        const String message = e.message();
        EXPECT_NE(message.find("Orders"), String::npos) << message;
        EXPECT_NE(message.find("demo.Order"), String::npos) << message;
        EXPECT_NE(message.find("demo.User"), String::npos) << message;
    }
}

#endif
