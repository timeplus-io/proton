#pragma once

#include "config.h"

#if USE_PROTOBUF

#    include <Formats/KafkaSchemaRegistry.h>
#    include <Formats/KafkaSchemaRegistryReferences.h>

#    include <google/protobuf/descriptor.h>
#    include <google/protobuf/descriptor.pb.h>
#    include <google/protobuf/io/tokenizer.h>

namespace DB
{

/// Confluent/descriptor-canonicalized protobuf schemas render `map<K,V>` fields in their
/// expanded form: a synthetic nested message carrying `option map_entry = true` plus a
/// `repeated <Entry> field = N;`. The protobuf *source* parser (compiler::Parser) rejects an
/// explicitly-set map_entry option, so such schemas fail to parse even though they are valid
/// descriptors. Collapse them back to `map<K,V>` sugar (keyed on the explicit map_entry marker),
/// which the parser accepts and which builds an identical descriptor.
///
/// This is a no-op when the text contains no `map_entry` option, so schemas that already parse
/// are returned byte-for-byte unchanged.
String collapseProtobufMapEntries(String schema);

/// The file name a referenced schema is registered under in the descriptor pool.
///
/// `DescriptorPool::BuildFile` resolves dependencies by file name and rejects a fully-qualified
/// symbol that is already defined in another file of the same pool, so the name has to identify
/// the content exactly - neither two names for one content (which would build it twice and
/// collide) nor one name for two contents.
///
/// A (subject, version) pair is immutable in the registry, which makes it exactly that: the same
/// dependency is built once however many import paths reach it, and two versions of one
/// dependency get their own files. The import path is deliberately not part of the name, because
/// two parents may reach the same dependency through different paths.
String makeProtobufDependencyFileName(const String & subject, UInt32 version);

/// Finds a top-level message of `file` by its short name ("Order") or fully qualified name
/// ("demo.Order"). Only top-level messages count: Confluent's message-index path always starts at
/// one of them, so a nested or imported message can never be the payload's root.
///
/// Throws INVALID_DATA listing the available top-level messages when nothing matches - the usual
/// cause is a typo in `schema_message_name`.
const google::protobuf::Descriptor * findMessageType(const google::protobuf::FileDescriptor & file, const String & name);

/// Loads `name` and, recursively, its own imports from the .proto sources shipped with the server
/// (`google_protos_path`) into `pool`. Used to resolve the well-known types
/// (google/protobuf/*.proto), which are usually not part of the registry response: the producer's
/// client resolves them from its own bundled protobuf, and so do we - from the same sources the
/// file-based Protobuf format imports them from.
///
/// Returns nullptr when no such file exists under `google_protos_path`.
const google::protobuf::FileDescriptor * loadBuiltinProtoInto(
    google::protobuf::DescriptorPool & pool,
    const String & name,
    const String & google_protos_path,
    google::protobuf::io::ErrorCollector * parse_error_collector);

/// Parses `schema` and builds it into `pool` together with its imports, dependencies first.
///
/// An import is resolved, in order, against:
///   1. `schema.references` looked up in `closure` - the referenced schema is built recursively
///      under makeProtobufDependencyFileName() and the import is rewritten to that name;
///   2. the .proto sources under `google_protos_path` - the well-known types;
///   3. nothing - an INVALID_DATA naming the unresolved import.
///
/// `schema.schema` is fetched by the caller; `closure` must be the full transitive closure of
/// `schema.references`, as returned by resolveKafkaSchemaRegistryReferences().
///
/// Throws INVALID_DATA when a schema cannot be parsed, an import cannot be resolved, or the
/// descriptor cannot be built.
const google::protobuf::FileDescriptor * buildFileWithDependencies(
    google::protobuf::DescriptorPool & pool,
    const String & file_name,
    const KafkaSchemaRegistrySchema & schema,
    const KafkaSchemaRegistryReferenceClosure & closure,
    const String & google_protos_path,
    google::protobuf::io::ErrorCollector * parse_error_collector,
    bool collapse_map_entry);

}

#endif
