#include <Formats/KafkaSchemaRegistry.h>
#include <base/defines.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadHelpers.h>
#include <format>

#include <IO/WriteHelpers.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/HTTPSClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include "Common/HTTPConnectionPool.h"
#include <boost/algorithm/string/predicate.hpp>

#include <algorithm>
#include <cctype>
#include <optional>
#include <sstream>

namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_READ_ALL_DATA;
extern const int INCORRECT_DATA;
extern const int RESOURCE_NOT_FOUND;
}

namespace
{

/// Poco::JSON::Object has no stringify() returning a string, only the stream overload.
String jsonToString(const Poco::JSON::Object::Ptr & object)
{
    std::ostringstream oss;
    object->stringify(oss);
    return oss.str();
}

/// Parses one entry of the `references` array of a schema registry response.
KafkaSchemaRegistryReference parseReference(const Poco::JSON::Object::Ptr & reference)
{
    KafkaSchemaRegistryReference result;

    if (!reference->has("name") || !reference->has("subject") || !reference->has("version"))
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Invalid schema reference in the response of the schema registry: {}", jsonToString(reference));

    result.name = reference->getValue<std::string>("name");
    result.subject = reference->getValue<std::string>("subject");
    result.version = reference->getValue<UInt32>("version");

    if (result.name.empty() || result.subject.empty())
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Invalid schema reference in the response of the schema registry: {}", jsonToString(reference));

    return result;
}

/// Parses the `references` array of a schema registry response. The field is optional, an empty
/// result means the schema has no dependency (or the registry does not report them).
std::vector<KafkaSchemaRegistryReference> parseReferences(const Poco::JSON::Object::Ptr & json_body)
{
    std::vector<KafkaSchemaRegistryReference> references;

    if (!json_body->has("references"))
        return references;

    auto json_references = json_body->getArray("references");
    if (!json_references)
        return references;

    references.reserve(json_references->size());
    for (UInt32 i = 0; i < json_references->size(); ++i)
    {
        auto reference = json_references->getObject(i);
        if (!reference)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid schema reference in the response of the schema registry");

        references.push_back(parseReference(reference));
    }

    return references;
}

/// Confluent omits `schemaType` for Avro schemas, hence an empty result means "unknown".
String parseSchemaType(const Poco::JSON::Object::Ptr & json_body)
{
    if (!json_body->has("schemaType"))
        return {};

    String schema_type = json_body->getValue<std::string>("schemaType");
    std::transform(schema_type.begin(), schema_type.end(), schema_type.begin(), [](unsigned char c) { return std::toupper(c); });
    return schema_type;
}

KafkaSchemaRegistrySchema parseSchema(const Poco::JSON::Object::Ptr & json_body)
{
    KafkaSchemaRegistrySchema result;
    result.schema = json_body->getValue<std::string>("schema");
    result.schema_type = parseSchemaType(json_body);
    result.references = parseReferences(json_body);
    return result;
}

}

KafkaSchemaRegistry::KafkaSchemaRegistry(
    const String & base_url_,
    const String & credentials_,
    const String & private_key_file_,
    const String & certificate_file_,
    const String & ca_location_,
    bool skip_cert_check)
    : base_url(base_url_.ends_with("/") ? base_url_ : base_url_ + "/")
    , private_key_file(private_key_file_)
    , certificate_file(certificate_file_)
    , ca_location(ca_location_)
    , Verification_mode(skip_cert_check ? Poco::Net::Context::VERIFY_NONE : Poco::Net::Context::VERIFY_RELAXED)
    , logger(getLogger("KafkaSchemaRegistry"))
{
    assert(!base_url.empty());

    if (auto pos = credentials_.find(':'); pos == credentials_.npos)
        credentials.setUsername(credentials_);
    else
    {
        credentials.setUsername(credentials_.substr(0, pos));
        credentials.setPassword(credentials_.substr(pos + 1));
    }
}

Poco::Dynamic::Var KafkaSchemaRegistry::getJSON(const String & relative_path) const
{
    /// Do not use a leading "/" here, otherwise the `path` in `base_url` will be removed.
    Poco::URI url(base_url, relative_path);

    auto timeouts = ConnectionTimeouts()
        .withConnectionTimeout(5)
        .withSendTimeout(5)
        .withReceiveTimeout(5);

    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, url.getPathAndQuery(), Poco::Net::HTTPRequest::HTTP_1_1);
    request.setHost(url.getHost());

    if (!credentials.empty())
        credentials.authenticate(request);

    auto session = makeHTTPSession(
        HTTPConnectionGroupType::HTTP,
        url,
        private_key_file,
        certificate_file,
        ca_location,
        Verification_mode,
        timeouts,
        ProxyConfiguration{});
    std::istream * response_body{};
    try
    {
        session->sendRequest(request);

        Poco::Net::HTTPResponse response;
        response_body = receiveResponse(*session, request, response, false);
    }
    catch (const Poco::Exception & e)
    {
        /// We use session data storage as storage for exception text
        /// Depend on it we can deduce to reconnect session or reresolve session host
        session->attachSessionData(e.message());
        throw;
    }
    Poco::JSON::Parser parser;
    return parser.parse(*response_body);
}

KafkaSchemaRegistrySchema KafkaSchemaRegistry::fetchSchema(UInt32 id) const
{
    try
    {
        try
        {
            LOG_TRACE(logger, "Fetching schema id = {}", id);
            auto json_body = getJSON(std::format("schemas/ids/{}", id)).extract<Poco::JSON::Object::Ptr>();
            auto result = parseSchema(json_body);
            result.id = id;
            LOG_TRACE(logger, "Successfully fetched schema id = {}\n{}", id, result.schema);
            return result;
        }
        catch (const Exception &)
        {
            throw;
        }
        catch (const Poco::Exception & e)
        {
            throw Exception(Exception::CreateFromPocoTag{}, e);
        }
    }
    catch (Exception & e)
    {
        e.addMessage(std::format("while fetching schema with id {}", id));
        throw;
    }
}

KafkaSchemaRegistrySchema KafkaSchemaRegistry::fetchSchemaForSubject(const String & subject_name, UInt32 version) const
{
    try
    {
        try
        {
            LOG_TRACE(logger, "Fetching subject = {} version = {}", subject_name, version);
            auto json_body = getJSON(std::format("subjects/{}/versions/{}", subject_name, version)).extract<Poco::JSON::Object::Ptr>();
            auto result = parseSchema(json_body);
            if (json_body->has("id"))
                result.id = json_body->getValue<UInt32>("id");
            LOG_TRACE(logger, "Successfully fetched schema subject = {} version = {} id = {}\n{}", subject_name, version, result.id, result.schema);
            return result;
        }
        catch (const Exception &)
        {
            throw;
        }
        catch (const Poco::Exception & e)
        {
            throw Exception(Exception::CreateFromPocoTag{}, e);
        }
    }
    catch (Exception & e)
    {
        e.addMessage(std::format("while fetching schema for subject {} version {}", subject_name, version));
        throw;
    }
}

KafkaSchemaRegistrySchema KafkaSchemaRegistry::fetchLatestSchemaForSubject(const String & subject_name) const
{
    auto latest_schema_version = fetchLatestSubjectVersion(subject_name);
    try
    {
        try
        {
            LOG_TRACE(logger, "Fetching subject = {} versions = {}", subject_name, latest_schema_version);
            auto json_body
                = getJSON(std::format("subjects/{}/versions/{}", subject_name, latest_schema_version)).extract<Poco::JSON::Object::Ptr>();
            auto result = parseSchema(json_body);
            result.id = json_body->getValue<UInt32>("id");
            LOG_TRACE(
                logger,
                "Successfully fetched schema from subject = {} version = {} id = {}\n{}",
                subject_name,
                latest_schema_version,
                result.id,
                result.schema);
            return result;
        }
        catch (const Exception &)
        {
            throw;
        }
        catch (const Poco::Exception & e)
        {
            throw Exception(Exception::CreateFromPocoTag{}, e);
        }
    }
    catch (Exception & e)
    {
        e.addMessage(std::format("while fetching latest schema for subject {}", subject_name));
        throw;
    }
}

std::vector<KafkaSchemaRegistrySubjectVersion> KafkaSchemaRegistry::fetchSubjectVersionsBySchemaId(UInt32 id) const
{
    std::vector<KafkaSchemaRegistrySubjectVersion> candidates;
    try
    {
        auto versions = getJSON(std::format("schemas/ids/{}/versions", id)).extract<Poco::JSON::Array::Ptr>();
        candidates.reserve(versions->size());
        for (UInt32 i = 0; i < versions->size(); ++i)
        {
            auto candidate = versions->getObject(i);
            if (!candidate || !candidate->has("subject") || !candidate->has("version"))
                continue;

            candidates.push_back({candidate->getValue<std::string>("subject"), candidate->getValue<UInt32>("version")});
        }
    }
    catch (const Exception &)
    {
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(Exception::CreateFromPocoTag{}, e);
    }

    return candidates;
}

bool KafkaSchemaRegistry::isSchemaIdOfSubject(UInt32 id, const String & subject_name) const
{
    /// getOrSet() propagates an exception from the load and caches nothing in that case, so a
    /// registry outage can never be stored as "not a member". It also collapses concurrent lookups
    /// of the same id into one request, and does not hold the cache mutex while loading.
    auto [belongs, _] = subject_schema_ids.getOrSet(KafkaSchemaRegistrySubjectSchemaId{subject_name, id}, [&] {
        return std::make_shared<bool>(fetchSchemaIdBelongsToSubject(id, subject_name));
    });

    return *belongs;
}

bool KafkaSchemaRegistry::fetchSchemaIdBelongsToSubject(UInt32 id, const String & subject_name) const
{
    std::optional<bool> belongs;

    /// One request answers which subjects registered the id. Registries older than Confluent 7.0
    /// do not implement the endpoint, so fall back to listing the subject's versions and
    /// comparing their ids.
    try
    {
        belongs = schemaIdBelongsToSubject(fetchSubjectVersionsBySchemaId(id), subject_name);
    }
    catch (const Poco::Exception &)
    {
        /// Leave `belongs` unset; the per-version lookup below is authoritative anyway. If the
        /// registry itself is unavailable, that lookup fails too and the error is propagated.
    }

    if (!belongs.has_value())
    {
        belongs = false;
        for (auto version : fetchSubjectVersions(subject_name))
        {
            if (fetchSchemaForSubject(subject_name, version).id == id)
            {
                belongs = true;
                break;
            }
        }
    }

    LOG_DEBUG(logger, "Schema id {} belongs to subject '{}': {}", id, subject_name, *belongs);
    return *belongs;
}

bool schemaIdBelongsToSubject(const std::vector<KafkaSchemaRegistrySubjectVersion> & candidates, const String & subject)
{
    return std::any_of(candidates.begin(), candidates.end(), [&subject](const auto & candidate) { return candidate.first == subject; });
}

std::vector<KafkaSchemaRegistryReference> KafkaSchemaRegistry::fetchReferencesBySchemaId(UInt32 id, const String & expected_schema) const
{
    auto candidates = fetchSubjectVersionsBySchemaId(id);
    if (candidates.empty())
        throw Exception(
            ErrorCodes::RESOURCE_NOT_FOUND, "Cannot resolve schema references: no subject is registered for schema id {}", id);

    return selectSubjectOwningSchema(candidates, expected_schema, [this](const String & subject, UInt32 version)
                                     { return fetchSchemaForSubject(subject, version); })
        .references;
}

std::vector<UInt32> KafkaSchemaRegistry::fetchSubjectVersions(const String & subject_name) const
{
    try
    {
        try
        {
            LOG_TRACE(logger, "Fetching subject versions for {}", subject_name);
            auto versions = getJSON(std::format("subjects/{}/versions", subject_name)).extract<Poco::JSON::Array::Ptr>();
            std::vector<UInt32> result;
            result.reserve(versions->size());
            for (UInt32 i = 0; i < versions->size(); ++i)
                result.push_back(versions->getElement<UInt32>(i));
            return result;
        }
        catch (const Exception &)
        {
            throw;
        }
        catch (const Poco::Exception & e)
        {
            throw Exception(Exception::CreateFromPocoTag{}, e);
        }
    }
    catch (Exception & e)
    {
        e.addMessage(std::format("while fetching subject versions for {}", subject_name));
        throw;
    }
}

KafkaSchemaRegistrySchema selectSubjectOwningSchema(
    const std::vector<KafkaSchemaRegistrySubjectVersion> & candidates,
    const String & expected_schema,
    const KafkaSchemaRegistrySubjectFetcher & fetch)
{
    chassert(!candidates.empty());

    std::optional<KafkaSchemaRegistrySchema> first_candidate;
    for (const auto & [subject, version] : candidates)
    {
        auto schema = fetch(subject, version);
        if (expected_schema.empty() || schema.schema == expected_schema)
            return schema;

        if (!first_candidate)
            first_candidate = std::move(schema);
    }

    /// Every candidate holds a different schema text, so the caller's copy cannot be matched to a
    /// subject: fall back to the first candidate, already fetched above.
    return std::move(*first_candidate);
}

UInt32 KafkaSchemaRegistry::fetchLatestSubjectVersion(const String & subject_name) const
{
    auto versions = fetchSubjectVersions(subject_name);
    if (versions.empty())
        throw Exception(ErrorCodes::RESOURCE_NOT_FOUND, "Subject '{}' has no schema versions", subject_name);
    return versions.back();
}

UInt32 KafkaSchemaRegistry::readSchemaId(ReadBuffer & in)
{
    uint8_t magic;
    uint32_t schema_id;

    try
    {
        readBinaryBigEndian(magic, in);
        readBinaryBigEndian(schema_id, in);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::CANNOT_READ_ALL_DATA)
            /// empty or incomplete message without magic byte or schema id
            throw Exception(ErrorCodes::INCORRECT_DATA, "Missing magic byte or schema identifier.");
        else
            throw;
    }

    if (magic != 0x00)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid magic byte before schema identifier."
            " Must be zero byte, found 0x{:x} instead", magic);

    return schema_id;
}

void KafkaSchemaRegistry::writeSchemaId(WriteBuffer & out, UInt32 schema_id)
{
    uint8_t magic = 0x00;
    writeBinaryBigEndian(magic, out);
    writeBinaryBigEndian(schema_id, out);
}

}
