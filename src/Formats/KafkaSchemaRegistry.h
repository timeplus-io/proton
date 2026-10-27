#pragma once

#include <Common/LRUCache.h>
#include <Common/Logger.h>
#include <Common/SipHash.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>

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

/// Key of the isSchemaIdOfSubject() answer cache: a subject and a global schema id.
struct KafkaSchemaRegistrySubjectSchemaId
{
    String subject;
    UInt32 id;

    bool operator==(const KafkaSchemaRegistrySubjectSchemaId & rhs) const = default;
};

struct KafkaSchemaRegistrySubjectSchemaIdHasher
{
    size_t operator()(const KafkaSchemaRegistrySubjectSchemaId & key) const
    {
        SipHash hash;
        hash.update(key.subject);
        hash.update(key.id);
        return hash.get64();
    }
};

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

/// Whether `subject` is one of the subjects which registered a schema id.
bool schemaIdBelongsToSubject(const std::vector<KafkaSchemaRegistrySubjectVersion> & candidates, const String & subject);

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

    /// Fetches all versions of a subject, in ascending order.
    std::vector<UInt32> fetchSubjectVersions(const String & subject_name) const;

    /// Fetches all (subject, version) pairs which registered the given global schema id.
    /// Registries older than Confluent 7.0 do not implement this endpoint and fail instead, see
    /// isSchemaIdOfSubject().
    std::vector<KafkaSchemaRegistrySubjectVersion> fetchSubjectVersionsBySchemaId(UInt32 id) const;

    /// Whether `id` is the id of some registered version of `subject`.
    ///
    /// Schema ids are immutable, so the answer is cached per (subject, id). This lets
    /// `consume_schema_strategy='single'` accept a subject's older versions as well instead of
    /// only its latest one: after a compatible schema evolution, frames produced before the
    /// evolution stay readable. A registry failure is propagated and never turns into a cached
    /// "no", otherwise an outage would silently skip messages.
    bool isSchemaIdOfSubject(UInt32 id, const String & subject_name) const;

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

    /// Uncached lookup behind isSchemaIdOfSubject().
    bool fetchSchemaIdBelongsToSubject(UInt32 id, const String & subject_name) const;

    /// Cached isSchemaIdOfSubject() answers, keyed by (subject, schema id). Schema ids are immutable,
    /// so an evicted answer only costs a re-lookup. The cache is bounded because the ids come from
    /// the wire: a topic can present an unbounded number of distinct ids and memory must not grow
    /// with them.
    mutable LRUCache<KafkaSchemaRegistrySubjectSchemaId, bool, KafkaSchemaRegistrySubjectSchemaIdHasher> subject_schema_ids{
        /*max_size_=*/1000};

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
