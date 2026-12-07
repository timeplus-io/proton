#pragma once

#include <ExternalProtocols/Splunk/Forwarder.h>
#include <IO/ReadBuffer.h>
#include <Common/Exception.h>

#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
extern const int INCORRECT_DATA;
extern const int MSG_SIZE_TOO_LARGE;
extern const int TOO_LARGE_STRING_SIZE;
}

namespace SPLK
{

const std::string_view SOURCE_PREFIX{"source::"};
const std::string_view SOURCETYPE_PREFIX{"sourcetype::"};
const std::string_view HOST_PREFIX{"host::"};

inline void checkPipelineDataSize(uint32_t size, const Forwarder & forwarder)
{
    if (unlikely(size > 32 * 1024 * 1024))
        throw Exception(
            ErrorCodes::MSG_SIZE_TOO_LARGE, "Pipeline data size is too large from forwarder, size={} {}", size, forwarder.string());
}

inline void checkFieldNameSize(uint32_t size, const Forwarder & forwarder)
{
    if (unlikely(size > 4096))
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Field name is too large from forwarder, size={} {}", size, forwarder.string());
}

inline void checkFieldValueSize(uint32_t size, const Forwarder & forwarder)
{
    if (unlikely(size > 16 * 1024 * 1024))
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Field value is too large from forwarder, size={} {}", size, forwarder.string());
}

/// Ensure enough data available for peek
/// \return true if enough data is available or false or throw exception if throw_if_not_enough is true
inline bool ensureEnoughAvailableData(UInt32 size, ReadBuffer & rb, const Forwarder & forwarder, bool throw_if_not_enough)
{
    if (rb.available() >= size)
        return true;

    size_t i = 0;
    while (!rb.hasPendingData() && i < 3)
    {
        rb.next();
        ++i;
    }

    if (rb.available() >= size)
        return true;

    if (throw_if_not_enough)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Not enough data in the read buffer from forwarder, expected size={} read={}, {}",
            size,
            rb.available(),
            forwarder.string());
    else
        return false;
}

inline void removeTrailingNullChar(std::string & v)
{
    if (!v.empty() && v.back() == '\0')
        v.pop_back();
}

inline bool onlyContainsCarriageReturns(const std::string & v)
{
    for (auto ch : v)
    {
        if (ch != '\r' && ch != '\n')
            return false;
    }

    return true;
}

std::string serializeKeyValues(const std::vector<std::pair<std::string_view, std::string_view>> & kvs);

double decodeSubseconds(uint32_t subseconds);

}

}
