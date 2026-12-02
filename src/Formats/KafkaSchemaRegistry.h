#pragma once

#include <Common/SipHash.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <Common/Logger.h>

#include <Poco/Dynamic/Var.h>
#include <Poco/Net/Context.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/URI.h>

#include <functional>
#include <utility>
#include <vector>

namespace DB
{

/// A schema can depend on other schemas registered under different subjects. A dependency is
/// described by the reference `name` (it's the `import` path for Protobuf schemas), the `subject`
/// it can be fetched from and the `version` of that subject.
struct KafkaSchemaRegistryReference
{
    String name;
    String subject;
    UInt32 version{0};
};

/// A single schema as returned by the schema registry.
struct KafkaSchemaRegistrySchema
{
    /// 0 when the endpoint does not report the schema id.
    UInt32 id{0};
    String schema;
    /// Empty when the registry does not report the schema type (Confluent omits it for Avro).
    String schema_type;
    std::vector<KafkaSchemaRegistryReference> references;
};

/// A subject and a version of it.
using KafkaSchemaRegistrySubjectVersion = std::pair<String, UInt32>;

/// Fetches one (subject, version). Injected so the selection below can be tested without HTTP.
using KafkaSchemaRegistrySubjectFetcher = std::function<KafkaSchemaRegistrySchema(const String & subject, UInt32 version)>;

/// A global schema id is derived from the schema text, so several subjects can share one id, and
/// only the subject owning `expected_schema` has the matching references. Returns the schema of
/// the candidate that owns it, falling back to the first candidate when `expected_schema` is empty
/// or matches none - the caller reports its original error in that case anyway.
///
/// Candidates are fetched in order and the search stops at the first match.
KafkaSchemaRegistrySchema selectSubjectOwningSchema(
    const std::vector<KafkaSchemaRegistrySubjectVersion> & candidates,
    const String & expected_schema,
    const KafkaSchemaRegistrySubjectFetcher & fetch);

/// A helper class helps working with Kafka schema registry.
class KafkaSchemaRegistry final
{
public:
    static UInt32 readSchemaId(ReadBuffer & in);
    static void writeSchemaId(WriteBuffer & out, UInt32 schema_id);

    /// The key type for caching KafkaSchemaRegistry
    struct CacheKey
    {
        String base_url;
        String credentials;
        String private_key_file;
        String certificate_file;
        String ca_location;
        bool skip_cert_check;

        bool operator==(const CacheKey & rhs) const
        {
            return std::tie(base_url, credentials, private_key_file, certificate_file, ca_location, skip_cert_check)
                == std::tie(rhs.base_url, rhs.credentials, rhs.private_key_file, rhs.certificate_file, rhs.ca_location, rhs.skip_cert_check);
        }
    };

    /// The hash function for caching KafkaSchemaRegistry
    struct CacheHasher
    {
        size_t operator()(const CacheKey & k) const
        {
            SipHash s;
            s.update(k.base_url);
            s.update(k.credentials);
            s.update(k.private_key_file);
            s.update(k.certificate_file);
            s.update(k.ca_location);
            s.update(k.skip_cert_check);
            return s.get64();
        }
    };

    /// \param credentials_ is expected to be formatted in "<username>:<password>".
    KafkaSchemaRegistry(
        const String & base_url_,
        const String & credentials_,
        const String & private_key_file_,
        const String & certificate_file_,
        const String & ca_location_,
        bool skip_cert_check);

    /// Fetches a schema by its global id.
    KafkaSchemaRegistrySchema fetchSchema(UInt32 id) const;

    /// Fetches a schema registered under the given subject and version.
    KafkaSchemaRegistrySchema fetchSchemaForSubject(const String & subject_name, UInt32 version) const;

    /// Fetches the latest version of a schema registered under the given subject.
    KafkaSchemaRegistrySchema fetchLatestSchemaForSubject(const String & subject) const;

    /// Fallback for registries which do not report `references` in the response of
    /// `GET /schemas/ids/{id}`. Looks up a subject/version owning the given schema id and reads
    /// the references from there.
    ///
    /// \param expected_schema is used to pick the right subject when several subjects share the
    /// schema id; it may be empty to accept the first candidate.
    std::vector<KafkaSchemaRegistryReference>
    fetchReferencesBySchemaId(UInt32 id, const String & expected_schema = {}) const;

private:
    UInt32 fetchLatestSubjectVersion(const String & subject_name) const;

    /// Performs `GET <base_url>/<relative_path>` with the configured credentials and TLS settings
    /// and returns the parsed JSON body.
    Poco::Dynamic::Var getJSON(const String & relative_path) const;

    Poco::URI base_url;
    Poco::Net::HTTPBasicCredentials credentials;
    String private_key_file;
    String certificate_file;
    String ca_location;
    Poco::Net::Context::VerificationMode Verification_mode;

    LoggerPtr logger;
};

}
