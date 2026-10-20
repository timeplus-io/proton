#include <Processors/Formats/Impl/ProtobufRowInputFormat.h>

#if USE_PROTOBUF
#   include <Core/Block.h>
#   include <Formats/FormatFactory.h>
#   include <Formats/ProtobufReader.h>
#   include <Formats/ProtobufSchemas.h>
#   include <Formats/ProtobufSerializer.h>
#   include <IO/WriteBufferFromFile.h>

/// proton: starts
#include <Formats/FormatSettings.h>
#include <Formats/KafkaSchemaRegistry.h>
#include <Formats/KafkaSchemaRegistryForProtobuf.h>
#include <Formats/KafkaSchemaRegistryReferences.h>
#include <IO/VarInt.h>
#include <Processors/Formats/Impl/RawConfluentRowInputFormat.h>
#include <base/defines.h>
#include <Common/LRUCache.h>
#include <Common/SharedLockGuard.h>

#include <google/protobuf/compiler/parser.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/dynamic_message.h>
#include <google/protobuf/io/tokenizer.h>
#include <google/protobuf/message.h>
#include <google/protobuf/util/json_util.h>

#include <exception>
#include <mutex>
#include <shared_mutex>
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>
/// proton: ends

namespace DB
{

/// proton: starts
namespace ErrorCodes
{
extern const int INVALID_DATA;
extern const int INVALID_SETTING_VALUE;
}
/// proton: ends

ProtobufRowInputFormat::ProtobufRowInputFormat(
    ReadBuffer & in_,
    const Block & header_,
    const Params & params_,
    const ProtobufSchemaInfo & schema_info_,
    bool with_length_delimiter_,
    bool flatten_google_wrappers_,
    const String & google_protos_path)
    : IRowInputFormat(header_, in_, params_, ProcessorID::ProtobufRowInputFormatID)
    , descriptor(ProtobufSchemas::instance().getMessageTypeForFormatSchema(
          schema_info_.getSchemaInfo(), ProtobufSchemas::WithEnvelope::No, google_protos_path))
    , with_length_delimiter(with_length_delimiter_)
    , flatten_google_wrappers(flatten_google_wrappers_)
{
}

void ProtobufRowInputFormat::createReaderAndSerializer()
{
    reader = std::make_unique<ProtobufReader>(*in);
    serializer = ProtobufSerializer::create(
        getPort().getHeader().getNames(),
        getPort().getHeader().getDataTypes(),
        missing_column_indices,
        descriptor,
        with_length_delimiter,
        /* with_envelope = */ false,
        flatten_google_wrappers,
        *reader);
}

void ProtobufRowInputFormat::destroyReaderAndSerializer()
{
    serializer = nullptr;
    reader.reset();
}

bool ProtobufRowInputFormat::readRow(MutableColumns & columns, RowReadExtension & row_read_extension)
try
{
    if (!reader)
        createReaderAndSerializer();

    if (reader->eof())
        return false;

    size_t row_num = columns.empty() ? 0 : columns[0]->size();
    if (row_num == 0u)
        serializer->setColumns(columns.data(), columns.size());

    serializer->readRow(row_num);

    row_read_extension.read_columns.clear();
    row_read_extension.read_columns.resize(columns.size(), true);
    for (size_t column_idx : missing_column_indices)
        row_read_extension.read_columns[column_idx] = false;
    return true;
}
catch (...)
{
    destroyReaderAndSerializer();
    throw;
}

void ProtobufRowInputFormat::setReadBuffer(ReadBuffer & in_)
{
    if (reader)
        reader->setReadBuffer(in_);
    IRowInputFormat::setReadBuffer(in_);
}

bool ProtobufRowInputFormat::allowSyncAfterError() const
{
    return true;
}

void ProtobufRowInputFormat::syncAfterError()
{
    reader->endMessage(true);
}

size_t ProtobufRowInputFormat::countRows(size_t max_block_size)
try
{
    if (!reader)
        createReaderAndSerializer();

    size_t num_rows = 0;
    while (!reader->eof() && num_rows < max_block_size)
    {
        reader->startMessage(with_length_delimiter);
        reader->endMessage(false);
        ++num_rows;
    }

    return num_rows;
}
catch (...)
{
    destroyReaderAndSerializer();
    throw;
}

void registerInputFormatProtobuf(FormatFactory & factory)
{
    for (bool with_length_delimiter : {false, true})
    {
        factory.registerInputFormat(
            with_length_delimiter ? "Protobuf" : "ProtobufSingle",
            [with_length_delimiter](ReadBuffer & buf, const Block & sample, IRowInputFormat::Params params, const FormatSettings & settings) -> std::shared_ptr<IInputFormat>
            {
                /// proton: starts
                bool use_schema_registry = !settings.kafka_schema_registry.url.empty();
                if (use_schema_registry)
                {
                    if (!settings.schema.format_schema.empty())
                        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "kafka_schema_registry_url and format_schema cannot be used at the same time");
                        
                    if (with_length_delimiter)
                        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "kafka_schema_registry_url only supported in ProtobufSingle");

                    /// When consume_schema_strategy is 'raw', decode the message by its schema and JSONify to string
                    if (settings.kafka_schema_registry.consume_schema_strategy == FormatSettings::SchemaStrategy::RAW)
                        return std::make_shared<RawConfluentRowInputFormat>(sample, buf, params, settings, "ProtobufSingle");

                    return std::make_shared<ProtobufConfluentRowInputFormat>(buf, sample, std::move(params), settings);
                }
                /// proton: ends
                
                return std::make_shared<ProtobufRowInputFormat>(
                    buf,
                    sample,
                    std::move(params),
                    ProtobufSchemaInfo(settings, "Protobuf", sample, settings.protobuf.use_autogenerated_schema),
                    with_length_delimiter,
                    settings.protobuf.input_flatten_google_wrappers,
                    settings.protobuf.google_protos_path);
        });
        factory.markFormatSupportsSubsetOfColumns(with_length_delimiter ? "Protobuf" : "ProtobufSingle");
    }
}

ProtobufSchemaReader::ProtobufSchemaReader(const FormatSettings & format_settings)
    : schema_info(
          format_settings.schema.format_schema,
          "Protobuf",
          true,
          format_settings.schema.is_server, format_settings.schema.format_schema_path)
    , skip_unsupported_fields(format_settings.protobuf.skip_fields_with_unsupported_types_in_schema_inference)
    , google_protos_path(format_settings.protobuf.google_protos_path)
{
}

NamesAndTypesList ProtobufSchemaReader::readSchema()
{
    auto descriptor = ProtobufSchemas::instance().getMessageTypeForFormatSchema(
        schema_info, ProtobufSchemas::WithEnvelope::No, google_protos_path);
    return protobufSchemaToCHSchema(descriptor.message_descriptor, skip_unsupported_fields);
}

/// proton: starts
using ConfluentSchemaRegistry = ProtobufConfluentRowInputFormat::SchemaRegistryWithCache;

namespace
{
auto & schemaRegistryCache()
{
    static LRUCache<KafkaSchemaRegistry::CacheKey, ConfluentSchemaRegistry, KafkaSchemaRegistry::CacheHasher> schema_registry_cache(/*max_size_=*/1000);
    return schema_registry_cache;
}
}

std::shared_ptr<ConfluentSchemaRegistry> getConfluentSchemaRegistry(const FormatSettings & format_settings)
{
    KafkaSchemaRegistry::CacheKey key {
          format_settings.kafka_schema_registry.url,
          format_settings.kafka_schema_registry.credentials,
          format_settings.kafka_schema_registry.private_key_file,
          format_settings.kafka_schema_registry.certificate_file,
          format_settings.kafka_schema_registry.ca_location,
          format_settings.kafka_schema_registry.skip_cert_check};

    /// The protos path is a server-wide setting, so it is not part of the cache key.
    auto [schema_registry, loaded] = schemaRegistryCache().getOrSet(
        key,
        [&key, &format_settings]()
        {
            return std::make_shared<ConfluentSchemaRegistry>(
                key.base_url,
                key.credentials,
                key.private_key_file,
                key.certificate_file,
                key.ca_location,
                key.skip_cert_check,
                format_settings.protobuf.google_protos_path);
        });
    return schema_registry;
}

class ProtobufConfluentRowInputFormat::SchemaRegistryWithCache : public google::protobuf::io::ErrorCollector
{
public:
    SchemaRegistryWithCache(
        const String & base_url,
        const String & credentials,
        const String & private_key_file,
        const String & certificate_file,
        const String & ca_location,
        bool skip_cert_check,
        const String & google_protos_path_)
        : logger(getLogger("ProtobufConfluentRowInputFormat"))
        , registry(base_url, credentials, private_key_file, certificate_file, ca_location, skip_cert_check)
        , google_protos_path(google_protos_path_)
    {
    }

    /// Overrides google::protobuf::io::ErrorCollector.
    void AddError(int line, google::protobuf::io::ColumnNumber column, const std::string & message) override
    {
        throw Exception(ErrorCodes::INVALID_DATA, "Failed to parse schema, line={}, column={}, message={}", line, column, message);
    }

    /// Get message type from latest subject schema. `message_name` picks a top-level message when
    /// the schema defines more than one; empty means the first one.
    const google::protobuf::Descriptor *
    getMessageType(const String & subject, const String & message_name, bool collapse_map_entry_)
    {
        /// The latest version of a subject may change over time, so it is re-fetched every time;
        /// buildSchema() then short-circuits when that version is already in its pool.
        auto latest = registry.fetchLatestSchemaForSubject(subject);

        try
        {
            return resolveMessageType(latest, message_name, collapse_map_entry_);
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while inferring columns from subject {}", subject));
            throw;
        }
    }

    /// The schema ID of the latest version of `subject` and the full name of the message the
    /// stream consumes: `message_name` in that schema, or its first message when the name is
    /// empty. Both are resolved with a single registry request, so the caller can skip messages
    /// whose schema ID matches but whose message indexes resolve to another top-level message.
    std::pair<UInt32, String> getTargetSchemaAndMessage(const String & subject, const String & message_name, bool collapse_map_entry_)
    {
        auto latest = registry.fetchLatestSchemaForSubject(subject);
        const auto * descriptor = resolveMessageType(latest, message_name, collapse_map_entry_);
        return {latest.id, descriptor->full_name()};
    }

    /// Whether `schema_id` is the id of some registered version of `subject`. Used by
    /// consume_schema_strategy='single' to accept a subject's older schema versions as well.
    bool isSchemaIdOfSubject(const String & subject, UInt32 schema_id) const { return registry.isSchemaIdOfSubject(schema_id, subject); }

    const google::protobuf::Descriptor * getMessageType(uint32_t schema_id, const std::vector<Int64> & indexes, bool collapse_map_entry_)
    {
        if (indexes.empty())
            throw Exception(ErrorCodes::INVALID_DATA, "Empty message indexes in confluent protobuf wire format");

        const auto * fd = getSchema(schema_id, collapse_map_entry_);

        /// Check https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
        /// for how to get the message with the indexes.
        auto mt_count = fd->message_type_count();
        if (indexes[0] < 0 || indexes[0] >= mt_count)
            throw Exception(ErrorCodes::INVALID_DATA, "Invalid message index={} message_type_count={}", indexes[0], mt_count);

        const auto * descriptor = fd->message_type(static_cast<int32_t>(indexes[0]));

        for (int64_t i : std::span(indexes.begin() + 1, indexes.end()))
        {
            auto nested_count = descriptor->nested_type_count();
            if (i < 0 || i >= nested_count)
                throw Exception(
                    ErrorCodes::INVALID_DATA,
                    "Invalid nested message index={} nested_type_count={} descriptor={}",
                    i,
                    nested_count,
                    descriptor->name());
            descriptor = descriptor->nested_type(static_cast<int32_t>(i));
        }

        return descriptor;
    }

private:
    /// Resolves the top-level message named `message_name` (the first message when the name is
    /// empty) in an already fetched schema. Must be called without `mutex` held.
    const google::protobuf::Descriptor *
    resolveMessageType(const KafkaSchemaRegistrySchema & schema, const String & message_name, bool collapse_map_entry_)
    {
        const auto file_name = std::to_string(schema.id);

        /// Resolve the references before taking the mutex: it performs registry requests, and
        /// holding the mutex across them would stall every other reader sharing this cache.
        auto closure = resolveSchemaClosure(schema);
        const auto * fd = buildSchema(file_name, schema, closure, collapse_map_entry_);
        if (message_name.empty())
            return fd->message_type(0);

        return findMessageType(*fd, message_name);
    }

    const google::protobuf::FileDescriptor * getSchema(uint32_t id, bool collapse_map_entry_)
    {
        const auto file_name = std::to_string(id);
        {
            SharedLockGuard lock(mutex);
            if (const auto * pool = findPool(file_name))
                if (const auto * loaded_descriptor = pool->FindFileByName(file_name))
                    return loaded_descriptor;
        }

        /// All registry I/O happens before taking `mutex`: a slow or failing registry then only
        /// delays this schema id instead of every reader sharing this cache.
        auto schema = registry.fetchSchema(id);
        auto closure = resolveSchemaClosure(schema);

        /// Without an import the build cannot fail because of a missing reference, so there is
        /// nothing to look up.
        if (!schema.references.empty() || !schema.schema.contains("import"))
            return buildSchema(file_name, schema, closure, collapse_map_entry_);

        try
        {
            return buildSchema(file_name, schema, closure, collapse_map_entry_);
        }
        catch (const Exception &)
        {
            /// Registries older than Confluent 7.0 do not report `references` on
            /// `GET /schemas/ids/{id}`. This schema has imports, so look up the subject owning
            /// the schema id and retry once.
            auto original_error = std::current_exception();
            auto references = tryFetchReferencesBySchemaId(id, schema.schema);
            if (references.empty())
                std::rethrow_exception(original_error);

            schema.references = std::move(references);
            closure = resolveSchemaClosure(schema);
            return buildSchema(file_name, schema, closure, collapse_map_entry_);
        }
    }

    /// Best-effort lookup of the references of a schema id. An empty result means the references
    /// could not be resolved; the caller reports the original error instead.
    std::vector<KafkaSchemaRegistryReference> tryFetchReferencesBySchemaId(UInt32 id, const String & expected_schema)
    {
        try
        {
            return registry.fetchReferencesBySchemaId(id, expected_schema);
        }
        catch (const Exception & e)
        {
            LOG_WARNING(logger, "Failed to look up the schema references of id {}: {}", id, e.message());
            return {};
        }
    }

    google::protobuf::DescriptorPool * findPool(const String & file_name) TSA_REQUIRES_SHARED(mutex)
    {
        auto it = pools.find(file_name);
        return it == pools.end() ? nullptr : it->second.get();
    }

    google::protobuf::DescriptorPool & getOrCreatePool(const String & file_name) TSA_REQUIRES(mutex)
    {
        auto it = pools.find(file_name);
        if (it == pools.end())
            it = pools.emplace(file_name, std::make_unique<google::protobuf::DescriptorPool>()).first;

        return *it->second;
    }

    /// Resolves the transitive reference closure of `schema`. Must be called without `mutex`
    /// held: it performs one registry request per distinct (subject, version).
    KafkaSchemaRegistryReferenceClosure resolveSchemaClosure(const KafkaSchemaRegistrySchema & schema)
    {
        return resolveKafkaSchemaRegistryReferences(
            schema, [this](const KafkaSchemaRegistryReference & reference) { return fetchDependency(reference); });
    }

    /// Builds `schema` and its already resolved `closure` into the pool of `file_name`. Only the
    /// descriptor pool is touched here, and only under `mutex`; the caller resolves the closure
    /// beforehand, so no registry request is made while the mutex is held.
    ///
    /// Each top-level schema id gets its own pool: a DescriptorPool rejects a fully-qualified
    /// symbol that is already defined in another file of the same pool, and two versions of one
    /// schema - or two schemas importing two versions of a shared dependency - define the same
    /// symbols. Sharing a pool across schema ids would make reading more than one version
    /// impossible.
    const google::protobuf::FileDescriptor * buildSchema(
        const String & file_name,
        const KafkaSchemaRegistrySchema & schema,
        const KafkaSchemaRegistryReferenceClosure & closure,
        bool collapse_map_entry_)
    {
        std::lock_guard lock(mutex);
        auto & pool = getOrCreatePool(file_name);

        /// Just in case we got beaten
        if (const auto * loaded_descriptor = pool.FindFileByName(file_name))
            return loaded_descriptor;

        /// Confluent omits `schemaType` for Avro. Registries that do report it (Apicurio, Redpanda)
        /// let us flag a format/registry mismatch before the schema fails to parse.
        if (!schema.schema_type.empty() && schema.schema_type != "PROTOBUF")
            LOG_WARNING(
                logger,
                "Schema '{}' is registered as a {} schema, but it is read with the Protobuf format. "
                "Set data_format accordingly if the schema cannot be parsed",
                file_name,
                schema.schema_type);

        const auto * descriptor
            = buildFileWithDependencies(pool, file_name, schema, closure, google_protos_path, this, collapse_map_entry_);
        if (descriptor->message_type_count() == 0)
            throw Exception(ErrorCodes::INVALID_DATA, "Schema '{}' contains no protobuf message types", file_name);

        return descriptor;
    }

    /// Fetches a schema referenced by another schema, memoized per (subject, version). The cache
    /// is guarded by its own mutex so that the closure can be resolved without `mutex`.
    KafkaSchemaRegistrySchema fetchDependency(const KafkaSchemaRegistryReference & reference)
    {
        const auto key = fmt::format("{}@{}", reference.subject, reference.version);
        {
            std::lock_guard lock(dependency_cache_mutex);
            if (auto it = dependency_cache.find(key); it != dependency_cache.end())
                return it->second;
        }

        auto schema = registry.fetchSchemaForSubject(reference.subject, reference.version);

        /// Another thread may have fetched and inserted the same dependency meanwhile; either
        /// copy identifies the same immutable (subject, version).
        std::lock_guard lock(dependency_cache_mutex);
        return dependency_cache.emplace(key, std::move(schema)).first->second;
    }

    LoggerPtr logger;
    std::shared_mutex mutex;
    KafkaSchemaRegistry registry;
    /// .proto sources shipped with the server, used to resolve imports of the well-known types.
    String google_protos_path;
    /// One descriptor pool per top-level schema id, keyed by that id. See buildSchema().
    std::unordered_map<String, std::unique_ptr<google::protobuf::DescriptorPool>> pools TSA_GUARDED_BY(mutex);
    /// Referenced schemas, keyed by "<subject>@<version>". Guarded by `dependency_cache_mutex`,
    /// not by `mutex`, so the closure can be resolved without blocking the pools.
    std::mutex dependency_cache_mutex;
    std::unordered_map<String, KafkaSchemaRegistrySchema> dependency_cache TSA_GUARDED_BY(dependency_cache_mutex);
};

/// Decode a Confluent-wire-format protobuf message and return JSON representation.
String protobufConfluentToJson(
    const FormatSettings & format_settings,
    uint32_t schema_id,
    const std::vector<int64_t> & indexes,
    std::string_view payload)
{
    auto registry = getConfluentSchemaRegistry(format_settings);
    const auto * message_descriptor = registry->getMessageType(schema_id, indexes, format_settings.protobuf.collapse_schema_registry_map_entry);

    google::protobuf::DynamicMessageFactory factory;
    const auto * prototype = factory.GetPrototype(message_descriptor);
    if (!prototype)
        throw Exception(ErrorCodes::INVALID_DATA, "Failed to create DynamicMessage prototype for schema_id={}", schema_id);

    std::unique_ptr<google::protobuf::Message> message(prototype->New());
    if (!message->ParseFromArray(payload.data(), static_cast<int>(payload.size())))
        throw Exception(ErrorCodes::INVALID_DATA, "Failed to parse protobuf message for schema_id={}", schema_id);

    google::protobuf::util::JsonPrintOptions json_options;
    json_options.preserve_proto_field_names = true;
    std::string json_output;
    auto status = google::protobuf::util::MessageToJsonString(*message, &json_output, json_options);
    if (!status.ok())
        throw Exception(
            ErrorCodes::INVALID_DATA,
            "Failed to convert protobuf message to JSON for schema_id={}: {}",
            schema_id,
            std::string(status.message()));

    return json_output;
}

ProtobufConfluentRowInputFormat::ProtobufConfluentRowInputFormat(
    ReadBuffer & in_, const Block & header_, Params params_, const FormatSettings & format_settings_)
    : IRowInputFormat(header_, in_, params_, ProcessorID::ProtobufRowInputFormatID)
    , flatten_google_wrappers(format_settings_.protobuf.input_flatten_google_wrappers)
    , collapse_map_entry(format_settings_.protobuf.collapse_schema_registry_map_entry)
    , registry(getConfluentSchemaRegistry(format_settings_))
{
    if (format_settings_.kafka_schema_registry.consume_schema_strategy == FormatSettings::SchemaStrategy::SINGLE)
    {
        target_subject = format_settings_.kafka_schema_registry.subject_name;
        auto [schema_id, message_full_name] = registry->getTargetSchemaAndMessage(
            format_settings_.kafka_schema_registry.subject_name, format_settings_.kafka_schema_registry.message_name, collapse_map_entry);
        target_schema_id = schema_id;
        target_message_full_name = std::move(message_full_name);
    }
}

bool ProtobufConfluentRowInputFormat::readRow(MutableColumns & columns, RowReadExtension & row_read_extension)
{
    if (in->eof())
        return false;

    auto schema_id = KafkaSchemaRegistry::readSchemaId(*in);

    if (target_schema_id.has_value() && target_schema_id.value() != schema_id)
    {
        /// A subject can have more than one registered version: accept every frame whose schema id
        /// belongs to the stream's subject, not only the id of its latest version, so a compatible
        /// schema evolution does not orphan the data written before it. Ids of another subject
        /// still do not match the stream's schema.
        if (!registry->isSchemaIdOfSubject(target_subject, schema_id))
        {
            in->tryIgnore(in->available());
            return false;
        }
    }

    Int64 indexes_count = 0;
    readVarInt(indexes_count, *in);

    /// Protobuf schemas rarely have deeply nested message types; a reasonable
    /// upper bound prevents allocating huge vectors when the producer omits
    /// the message-index array and the raw protobuf payload is misread as VarInts.
    static constexpr Int64 MAX_INDEXES_COUNT = 128;
    if (indexes_count < 0 || indexes_count > MAX_INDEXES_COUNT)
        throw Exception(
            ErrorCodes::INVALID_DATA,
            "Confluent protobuf message index count {} is out of valid range [0, {}]. "
            "The message may be missing the required message-index array in its wire format.",
            indexes_count,
            MAX_INDEXES_COUNT);

    std::vector<Int64> indexes;
    indexes.reserve(indexes_count < 1 ? 1 : indexes_count);

    if (indexes_count < 1)
    {
        indexes.push_back(0);
    }
    else
    {
        for (Int64 i = 0; i < indexes_count; i++)
        {
            Int64 ind = 0;
            readVarInt(ind, *in);
            indexes.push_back(ind);
        }
    }

    const auto & header = getPort().getHeader();

    const auto * message_descriptor = registry->getMessageType(schema_id, indexes, collapse_map_entry);

    /// A schema may define more than one top-level message, and the message indexes of the frame
    /// select which one the payload holds. When they resolve to another message than the one the
    /// stream's columns come from, the payload cannot be decoded into those columns, so skip it
    /// like any other message that does not match the stream's schema.
    if (target_message_full_name.has_value() && message_descriptor->full_name() != *target_message_full_name)
    {
        in->tryIgnore(in->available());
        return false;
    }

    ProtobufReader reader{*in};
    ProtobufSchemas::DescriptorHolder descriptor{/*importer_=*/nullptr, message_descriptor};
    auto serializer = ProtobufSerializer::create(
        header.getNames(),
        header.getDataTypes(),
        missing_column_indices,
        descriptor,
        /*with_length_delimiter=*/false,
        /* with_envelope = */ false,
        flatten_google_wrappers,
        reader);

    size_t row_num = columns.empty() ? 0 : columns[0]->size();
    if (row_num == 0u)
        serializer->setColumns(columns.data(), columns.size());

    serializer->readRow(row_num);

    assert(row_read_extension.read_columns.empty());
    if (!missing_column_indices.empty())
    {
        row_read_extension.read_columns.resize(columns.size(), true);
        for (size_t column_idx : missing_column_indices)
            row_read_extension.read_columns[column_idx] = false;
    }
    return true;
}

ProtobufConfluentSchemaReader::ProtobufConfluentSchemaReader(const FormatSettings & format_settings)
    : registry(getConfluentSchemaRegistry(format_settings))
    , subject(format_settings.kafka_schema_registry.subject_name)
    , message_name(format_settings.kafka_schema_registry.message_name)
    , skip_unsupported_fields(format_settings.protobuf.skip_fields_with_unsupported_types_in_schema_inference)
    , collapse_map_entry(format_settings.protobuf.collapse_schema_registry_map_entry)
{
}

NamesAndTypesList ProtobufConfluentSchemaReader::readSchema()
{
    const auto * const descriptor = registry->getMessageType(subject, message_name, collapse_map_entry);
    return protobufSchemaToCHSchema(descriptor, skip_unsupported_fields);
}

ProtobufSchemaWriter::ProtobufSchemaWriter(std::string_view schema_body_, const FormatSettings & settings_)
    : IExternalSchemaWriter(schema_body_, settings_)
    , schema_info(settings.schema.format_schema, "Protobuf", false, settings.schema.is_server, settings.schema.format_schema_path)
{
}

void ProtobufSchemaWriter::validate()
{
    ProtobufSchemas::instance().validateSchema(schema_body);
}

bool ProtobufSchemaWriter::write(bool replace_if_exist)
{
    bool should_clear_cache{false};

    if (std::filesystem::exists(schema_info.absoluteSchemaPath()))
    {
        if (!replace_if_exist)
            return false;

        /// Need to clear the cache for schema replacement, or there will be some strange errors.
        should_clear_cache = true;
    }

    WriteBufferFromFile write_buffer{schema_info.absoluteSchemaPath()};
    write_buffer.write(schema_body.data(), schema_body.size());
    write_buffer.finalize();

    if (should_clear_cache)
        ProtobufSchemas::instance().clear();

    return true;
}
/// proton: ends

void registerProtobufSchemaReader(FormatFactory & factory)
{
    /// proton: starts
    factory.registerExternalSchemaReader("Protobuf", [](const FormatSettings & settings) -> ExternalSchemaReaderPtr {
        if (!settings.schema.format_schema.empty())
            return std::make_shared<ProtobufSchemaReader>(settings);
        return std::make_shared<ProtobufConfluentSchemaReader>(settings);
    });
    factory.registerFileExtension("pb", "Protobuf");
    factory.registerSchemaFileExtension("proto", "Protobuf");

    factory.registerExternalSchemaWriter("Protobuf", [](std::string_view schema_body, const FormatSettings & settings) {
        return std::make_shared<ProtobufSchemaWriter>(schema_body, settings);
    });

    factory.registerExternalSchemaReader("ProtobufSingle", [](const FormatSettings & settings) -> ExternalSchemaReaderPtr {
        if (!settings.schema.format_schema.empty())
            return std::make_shared<ProtobufSchemaReader>(settings);
        return std::make_shared<ProtobufConfluentSchemaReader>(settings);
    });
    /// proton: ends

    for (const auto & name : {"Protobuf", "ProtobufSingle"})
        factory.registerAdditionalInfoForSchemaCacheGetter(
            name, [](const FormatSettings & settings) { return fmt::format("format_schema={}", settings.schema.format_schema); });
}

}

#else

namespace DB
{
class FormatFactory;
void registerInputFormatProtobuf(FormatFactory &) {}
void registerProtobufSchemaReader(FormatFactory &) {}
}

#endif
