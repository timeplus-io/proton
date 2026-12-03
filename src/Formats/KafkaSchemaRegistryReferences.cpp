#include <Formats/KafkaSchemaRegistryReferences.h>

#include <Common/Exception.h>
#include <base/scope_guard.h>
#include <fmt/format.h>

#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
extern const int INVALID_DATA;
}

namespace
{

String keyOf(const KafkaSchemaRegistryReference & reference)
{
    return fmt::format("{}@{}", reference.subject, reference.version);
}

String describeChain(const std::vector<KafkaSchemaRegistryReference> & chain)
{
    if (chain.empty())
        return "<root>";

    String result;
    for (const auto & reference : chain)
        result += fmt::format("'{}' -> {}@{}, ", reference.name, reference.subject, reference.version);

    result.resize(result.size() - 2);
    return result;
}

KafkaSchemaRegistrySchema fetchWithContext(
    const KafkaSchemaRegistrySchemaFetcher & fetch,
    const KafkaSchemaRegistryReference & reference,
    const std::vector<KafkaSchemaRegistryReference> & chain)
{
    try
    {
        return fetch(reference);
    }
    catch (Exception & e)
    {
        e.addMessage(
            fmt::format(
                "while resolving schema registry reference '{}' -> {}@{} (reference chain: {})",
                reference.name,
                reference.subject,
                reference.version,
                describeChain(chain)));
        throw;
    }
}

void resolveLevel(
    const KafkaSchemaRegistrySchema & schema,
    const KafkaSchemaRegistrySchemaFetcher & fetch,
    size_t max_depth,
    size_t depth,
    std::vector<KafkaSchemaRegistryReference> & chain,
    std::unordered_set<String> & on_stack,
    KafkaSchemaRegistryReferenceClosure & closure)
{
    for (const auto & reference : schema.references)
    {
        const auto key = keyOf(reference);

        if (closure.by_subject_and_version.contains(key))
            continue;

        if (on_stack.contains(key))
            throw Exception(
                ErrorCodes::INVALID_DATA, "Circular schema registry reference detected: {} -> {}", describeChain(chain), key);

        if (depth >= max_depth)
            throw Exception(
                ErrorCodes::INVALID_DATA,
                "Schema registry references are nested deeper than {} level(s): {} -> {}",
                max_depth,
                describeChain(chain),
                key);

        chain.push_back(reference);
        on_stack.insert(key);

        /// Pop the chain entry and clear the stack mark no matter how we leave this iteration.
        SCOPE_EXIT({
            chain.pop_back();
            on_stack.erase(key);
        });

        auto resolved = fetchWithContext(fetch, reference, chain);
        resolveLevel(resolved, fetch, max_depth, depth + 1, chain, on_stack, closure);

        /// Post-order: the referenced schema is recorded only once all of its own dependencies are.
        closure.by_subject_and_version.emplace(key, closure.ordered.size());
        closure.ordered.push_back({reference, std::move(resolved)});
    }
}

}

const KafkaSchemaRegistrySchema * KafkaSchemaRegistryReferenceClosure::find(const KafkaSchemaRegistryReference & reference) const
{
    auto it = by_subject_and_version.find(keyOf(reference));
    if (it == by_subject_and_version.end())
        return nullptr;

    return &ordered[it->second].schema;
}

KafkaSchemaRegistryReferenceClosure resolveKafkaSchemaRegistryReferences(
    const KafkaSchemaRegistrySchema & root, const KafkaSchemaRegistrySchemaFetcher & fetch, size_t max_depth)
{
    KafkaSchemaRegistryReferenceClosure closure;
    std::vector<KafkaSchemaRegistryReference> chain;
    std::unordered_set<String> on_stack;

    resolveLevel(root, fetch, max_depth, 0, chain, on_stack, closure);
    return closure;
}

}
