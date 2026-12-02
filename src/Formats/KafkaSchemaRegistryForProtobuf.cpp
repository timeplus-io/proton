#include <Formats/KafkaSchemaRegistryForProtobuf.h>

#if USE_PROTOBUF

#    include <Common/Exception.h>
#    include <base/defines.h>
#    include <fmt/format.h>

#    include <google/protobuf/compiler/parser.h>
#    include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#    include <filesystem>
#    include <fstream>
#    include <sstream>

#    include <Common/re2.h>

namespace DB
{

namespace ErrorCodes
{
extern const int INVALID_DATA;
}

namespace
{

/// Collects the errors reported by `DescriptorPool::BuildFileCollectingErrors`.
///
/// This must never throw: `DescriptorPool::BuildFile` rolls back to its last checkpoint when the
/// build fails, and throwing out of the collector would unwind past that rollback, leaving the
/// pool inconsistent.
class BuildErrorCollector : public google::protobuf::DescriptorPool::ErrorCollector
{
public:
    void RecordError(
        absl::string_view filename,
        absl::string_view element_name,
        const google::protobuf::Message * /*descriptor*/,
        ErrorLocation /*location*/,
        absl::string_view message) override
    {
        if (!errors.empty())
            errors += "; ";
        errors += fmt::format("{}: {}: {}", filename, element_name, message);
    }

    String errors;
};

/// Parses protobuf source text into a FileDescriptorProto. Import statements are recorded as
/// dependencies, they are resolved by the caller.
void parseSchemaText(
    const String & schema, google::protobuf::FileDescriptorProto & file_descriptor, google::protobuf::io::ErrorCollector * error_collector)
{
    google::protobuf::io::ArrayInputStream input{schema.data(), static_cast<int>(schema.size())};
    google::protobuf::io::Tokenizer tokenizer(&input, error_collector);
    google::protobuf::compiler::Parser parser;
    parser.RecordErrorsTo(error_collector);
    parser.Parse(&tokenizer, &file_descriptor);
}

/// An import name comes from the schema text, which is not trusted: an absolute path or one
/// climbing out of the directory must not turn into a read of an arbitrary file.
bool isSafeBuiltinProtoName(const String & name)
{
    const std::filesystem::path relative(name);
    if (relative.is_absolute())
        return false;

    for (const auto & part : relative)
        if (part == "..")
            return false;

    return true;
}

/// Reads a .proto source file shipped with the server, e.g. one of the well-known types.
bool readBuiltinProtoFile(const String & google_protos_path, const String & name, String & text)
{
    if (google_protos_path.empty() || !isSafeBuiltinProtoName(name))
        return false;

    std::ifstream file(std::filesystem::path(google_protos_path) / name);
    if (!file)
        return false;

    std::ostringstream contents;
    contents << file.rdbuf();
    text = contents.str();
    return true;
}

const KafkaSchemaRegistryReference * findReferenceByName(
    const std::vector<KafkaSchemaRegistryReference> & references, const String & name)
{
    for (const auto & reference : references)
        if (reference.name == name)
            return &reference;

    return nullptr;
}

}

String collapseProtobufMapEntries(String schema)
{
    if (!schema.contains("map_entry")) /// fast, safe bail-out for the common case
        return schema;

    /// message <Name> { option map_entry = true; [optional|required] <K> key = 1; [optional|required] <V> value = 2; }
    static const re2::RE2 entry_re(
        R"(message\s+(\w+)\s*\{\s*option\s+map_entry\s*=\s*true\s*;\s*)"
        R"((?:optional\s+|required\s+)?([\w.]+)\s+key\s*=\s*1\s*;\s*)"
        R"((?:optional\s+|required\s+)?([\w.]+)\s+value\s*=\s*2\s*;\s*\})");

    struct MapEntry
    {
        std::string name;
        std::string key;
        std::string value;
    };
    std::vector<MapEntry> entries;
    {
        re2::StringPiece input(schema);
        std::string name;
        std::string key;
        std::string value;
        while (re2::RE2::FindAndConsume(&input, entry_re, &name, &key, &value))
            entries.push_back({name, key, value});
    }

    /// `map_entry` text present but not in the recognized shape: leave it to the strict parser
    /// (which will report the original error) rather than risk an unsound rewrite.
    if (entries.empty())
        return schema;

    re2::RE2::GlobalReplace(&schema, entry_re, ""); /// drop the synthetic entry messages

    for (const auto & entry : entries)
    {
        /// repeated [<qualifier>.]<Name> <field> = <n> [opts]; -> map<K, V> <field> = <n>;
        const re2::RE2 field_re(
            R"(repeated\s+(?:[\w.]+\.)?)" + re2::RE2::QuoteMeta(entry.name)
            + R"(\s+(\w+)\s*=\s*(\d+)\s*(?:\[[^\]]*\])?\s*;)");
        re2::RE2::GlobalReplace(&schema, field_re, "map<" + entry.key + ", " + entry.value + R"(> \1 = \2;)");
    }

    return schema;
}

String makeProtobufDependencyFileName(const String & subject, UInt32 version)
{
    /// Cannot collide with a top-level file name, which is a plain schema id.
    return fmt::format("{}@{}", subject, version);
}

const google::protobuf::Descriptor * findMessageType(const google::protobuf::FileDescriptor & file, const String & name)
{
    for (int i = 0; i < file.message_type_count(); ++i)
    {
        const auto * descriptor = file.message_type(i);
        if (descriptor->name() == name || descriptor->full_name() == name)
            return descriptor;
    }

    String available;
    for (int i = 0; i < file.message_type_count(); ++i)
    {
        if (!available.empty())
            available += ", ";
        available += file.message_type(i)->full_name();
    }

    throw Exception(
        ErrorCodes::INVALID_DATA,
        "Message '{}' is not defined in protobuf schema '{}'. Available top-level messages: {}",
        name,
        file.name(),
        available.empty() ? "<none>" : available);
}

const google::protobuf::FileDescriptor * loadBuiltinProtoInto(
    google::protobuf::DescriptorPool & pool,
    const String & name,
    const String & google_protos_path,
    google::protobuf::io::ErrorCollector * parse_error_collector)
{
    if (const auto * existing = pool.FindFileByName(name))
        return existing;

    String text;
    if (!readBuiltinProtoFile(google_protos_path, name, text))
        return nullptr;

    google::protobuf::FileDescriptorProto file_descriptor;
    file_descriptor.set_name(name);
    parseSchemaText(text, file_descriptor, parse_error_collector);

    /// The dependencies must be in `pool` before the file itself can be built. The well-known
    /// types reference each other (e.g. api.proto imports source_context.proto and type.proto).
    /// Their import paths name files in the same directory, so no renaming is needed.
    for (int i = 0; i < file_descriptor.dependency_size(); ++i)
    {
        const String & dependency_name = file_descriptor.dependency(i);
        if (!loadBuiltinProtoInto(pool, dependency_name, google_protos_path, parse_error_collector))
            throw Exception(
                ErrorCodes::INVALID_DATA,
                "Cannot resolve protobuf import '{}' of the built-in schema '{}': no such file under '{}'",
                dependency_name,
                name,
                google_protos_path);
    }

    BuildErrorCollector build_errors;
    const auto * descriptor = pool.BuildFileCollectingErrors(file_descriptor, &build_errors);
    if (!descriptor)
        throw Exception(
            ErrorCodes::INVALID_DATA, "Failed to build the built-in protobuf schema '{}': {}", name, build_errors.errors);

    return descriptor;
}

const google::protobuf::FileDescriptor * buildFileWithDependencies(
    google::protobuf::DescriptorPool & pool,
    const String & file_name,
    const KafkaSchemaRegistrySchema & schema,
    const KafkaSchemaRegistryReferenceClosure & closure,
    const String & google_protos_path,
    google::protobuf::io::ErrorCollector * parse_error_collector,
    bool collapse_map_entry)
{
    /// The referenced schemas come from the same registry canonical form, so they need the same
    /// rewrite: an expanded map field in an imported file would otherwise be read as a repeated
    /// message instead of a map.
    String text = collapse_map_entry ? collapseProtobufMapEntries(schema.schema) : schema.schema;

    google::protobuf::FileDescriptorProto file_descriptor;
    file_descriptor.set_name(file_name);
    parseSchemaText(text, file_descriptor, parse_error_collector);

    for (int i = 0; i < file_descriptor.dependency_size(); ++i)
    {
        const String import_name = file_descriptor.dependency(i);
        const auto * reference = findReferenceByName(schema.references, import_name);

        if (!reference)
        {
            /// Imports of the well-known types are usually not registered as references: the
            /// producer's client resolves them from its own bundled protobuf. Do the same, from
            /// the .proto sources shipped with the server (the same ones the file-based Protobuf
            /// format uses).
            if (!loadBuiltinProtoInto(pool, import_name, google_protos_path, parse_error_collector))
                throw Exception(
                    ErrorCodes::INVALID_DATA,
                    "Cannot resolve protobuf import '{}' of schema '{}': the schema registry response contained no reference "
                    "with that name, and it is not a built-in protobuf type available under '{}'",
                    import_name,
                    file_name,
                    google_protos_path);
            continue;
        }

        const String dependency_file_name = makeProtobufDependencyFileName(reference->subject, reference->version);
        if (pool.FindFileByName(dependency_file_name) == nullptr)
        {
            const auto * dependency_schema = closure.find(*reference);
            chassert(dependency_schema != nullptr);
            buildFileWithDependencies(
                pool, dependency_file_name, *dependency_schema, closure, google_protos_path, parse_error_collector, collapse_map_entry);
        }

        /// Point the import at the file name the dependency was actually built under.
        file_descriptor.set_dependency(i, dependency_file_name);
    }

    BuildErrorCollector build_errors;
    const auto * descriptor = pool.BuildFileCollectingErrors(file_descriptor, &build_errors);
    if (!descriptor)
        throw Exception(ErrorCodes::INVALID_DATA, "Failed to build protobuf descriptor for '{}': {}", file_name, build_errors.errors);

    return descriptor;
}

}

#endif
