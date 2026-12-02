#pragma once

#include <Formats/KafkaSchemaRegistry.h>

#include <functional>
#include <unordered_map>
#include <vector>

namespace DB
{

/// Fetches the schema a reference points at. Injected so the resolver can be tested without HTTP.
using KafkaSchemaRegistrySchemaFetcher = std::function<KafkaSchemaRegistrySchema(const KafkaSchemaRegistryReference &)>;

struct KafkaSchemaRegistryResolvedReference
{
    /// The name the referencing schema used, e.g. the `import` path of a Protobuf schema.
    KafkaSchemaRegistryReference reference;
    /// The schema registered under `reference.subject` / `reference.version`.
    KafkaSchemaRegistrySchema schema;
};

/// The transitive closure of a schema's references, in dependency order.
struct KafkaSchemaRegistryReferenceClosure
{
    /// Dependencies first: every schema appears after all the schemas it references.
    std::vector<KafkaSchemaRegistryResolvedReference> ordered;

    /// Maps "<subject>@<version>" to an index into `ordered`.
    std::unordered_map<String, size_t> by_subject_and_version;

    /// Returns the schema registered under (subject, version), or nullptr when it is not part of
    /// the closure.
    const KafkaSchemaRegistrySchema * find(const KafkaSchemaRegistryReference & reference) const;
};

/// Walks `root.references` depth-first and collects the transitive closure of the dependencies.
/// The root schema itself is not part of the result.
///
/// Each distinct (subject, version) is fetched exactly once. Note that the same `name` may map to
/// different (subject, version) pairs for different referencing schemas: a reference is resolved
/// against the referencing schema's own `references` list, never against the flattened closure.
///
/// Throws INVALID_DATA on a reference cycle or when the nesting exceeds `max_depth`, and rethrows
/// a fetch failure with the reference chain appended.
KafkaSchemaRegistryReferenceClosure resolveKafkaSchemaRegistryReferences(
    const KafkaSchemaRegistrySchema & root,
    const KafkaSchemaRegistrySchemaFetcher & fetch,
    size_t max_depth = 16);

}
