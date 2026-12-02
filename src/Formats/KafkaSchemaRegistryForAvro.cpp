#include <Formats/KafkaSchemaRegistryForAvro.h>

#include <IO/HTTPCommon.h>
#include <Poco/Net/HTTPResponse.h>

#if USE_AVRO

namespace DB
{

namespace ErrorCodes
{
extern const int INCORRECT_DATA;
extern const int RESOURCE_NOT_FOUND;
}

namespace
{
auto & schemaRegistryCache()
{
    static CacheBase<KafkaSchemaRegistry::CacheKey, KafkaSchemaRegistryForAvro, KafkaSchemaRegistry::CacheHasher> schema_registry_cache(
        /*max_size=*/100);
    return schema_registry_cache;
}
}

std::shared_ptr<KafkaSchemaRegistryForAvro> KafkaSchemaRegistryForAvro::getOrCreate(const FormatSettings & format_settings)
{
    const auto & base_url = format_settings.kafka_schema_registry.url.empty() ? format_settings.avro.schema_registry_url
                                                                              : format_settings.kafka_schema_registry.url;

    KafkaSchemaRegistry::CacheKey key{
        base_url,
        format_settings.kafka_schema_registry.credentials,
        format_settings.kafka_schema_registry.private_key_file,
        format_settings.kafka_schema_registry.certificate_file,
        format_settings.kafka_schema_registry.ca_location,
        format_settings.kafka_schema_registry.skip_cert_check};

    auto [schema_registry, loaded] = schemaRegistryCache().getOrSet(key, [&key]() {
        return std::make_shared<KafkaSchemaRegistryForAvro>(
            key.base_url, key.credentials, key.private_key_file, key.certificate_file, key.ca_location, key.skip_cert_check);
    });
    return schema_registry;
}

KafkaSchemaRegistryForAvro::KafkaSchemaRegistryForAvro(
    const std::string & base_url,
    const std::string & credentials,
    const std::string & private_key_file,
    const std::string & certificate_file,
    const std::string & ca_location,
    bool skip_cert_check,
    size_t schema_cache_max_size)
    : registry(base_url, credentials, private_key_file, certificate_file, ca_location, skip_cert_check)
    , schema_cache(schema_cache_max_size)
    , subject_schema_cache(schema_cache_max_size)
{
}

avro::ValidSchema KafkaSchemaRegistryForAvro::getSchema(UInt32 id)
{
    auto [schema, _]
        = schema_cache.getOrSet(id, [this, id]() { return std::make_shared<avro::ValidSchema>(fetchAndCompileSchema(id)); });
    return *schema;
}

std::pair<UInt32, avro::ValidSchema> KafkaSchemaRegistryForAvro::getSchemaForSubject(const String & subject_name, bool force_refresh)
{
    auto cached_schema_id = subject_schema_cache.get(subject_name);

    if (!force_refresh && cached_schema_id)
        return {*cached_schema_id, getSchema(*cached_schema_id)};

    auto schema_and_id = fetchAndCompileSchemaForSubject(subject_name);
    schema_cache.set(schema_and_id.first, std::make_shared<avro::ValidSchema>(std::move(schema_and_id.second)));
    auto schema_id = schema_and_id.first;
    subject_schema_cache.set(subject_name, std::make_shared<UInt32>(schema_id));
    return {schema_id, getSchema(schema_id)};
}

avro::ValidSchema KafkaSchemaRegistryForAvro::fetchAndCompileSchema(UInt32 id)
{
    auto schema = registry.fetchSchema(id);
    try
    {
        return avro::compileJsonSchemaFromString(schema.schema);
    }
    catch (const avro::Exception & e)
    {
        auto ex = Exception::createDeprecated(e.what(), ErrorCodes::INCORRECT_DATA);
        ex.addMessage(fmt::format("while fetching schema id = {}", id));
        throw std::move(ex);
    }
}

std::pair<UInt32, avro::ValidSchema> KafkaSchemaRegistryForAvro::fetchAndCompileSchemaForSubject(const String & subject_name)
{
    try
    {
        auto schema = registry.fetchLatestSchemaForSubject(subject_name);
        auto valid_schema = avro::compileJsonSchemaFromString(schema.schema);
        return {schema.id, std::move(valid_schema)};
    }
    catch (const HTTPException & e)
    {
        if (e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTP_NOT_FOUND)
            throw Exception(ErrorCodes::RESOURCE_NOT_FOUND, "Subject '{}' is not found in Kafka schema registry", subject_name);

        throw;
    }
    catch (const avro::Exception & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "{}: while fetching schema for subject {}", e.what(), subject_name);
    }
}

}

#endif
