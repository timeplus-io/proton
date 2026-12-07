#include <ExternalProtocols/Splunk/ReadUtils.h>
#include <ExternalProtocols/Splunk/S2SCommon.h>
#include <ExternalProtocols/Splunk/readOldPData.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/ZlibInflatingReadBuffer.h>
#include "Common/Exception.h"

namespace DB::SPLK
{

namespace
{

ALWAYS_INLINE void readKeyValue(ReadBuffer & rb, UInt32 key_length, UInt32 value_length, EventPtr event, const Forwarder & forwarder)
{
    checkFieldNameSize(key_length, forwarder);
    checkFieldValueSize(value_length, forwarder);

    /// Layout:
    /// [key-len][key][value-len][value]
    /// For key, there are 2 cases
    /// 1) key-len > 5, we need some guess work here
    ///    [keyn-len (4-bytes)][field-type-mask (4-bytes)][...bytes-to-ignore...][field-type (4-bytes)]\0[value-len][value]
    /// 2) key-len <= 5 (ctrl-fields)
    ///    [keyn-len][key][value-len][value]

    UInt32 field_type_mask = key_length > 5 ? readBinaryBigEndianUInt32(rb.position()) : 0;
    UInt32 field_type_masked = readBinaryBigEndianUInt32(rb.position() + key_length - 4 - 1);
    UInt32 field_type = field_type_masked ^ field_type_mask;

    std::string value;
    value.resize(value_length);

    switch (field_type)
    {
        case 1601331575:
        {
            rb.ignore(key_length + 4); /// Ignore key and value length

            /// raw
            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);
            event->_raw.swap(value);
            break;
        }
        case 723321864:
        {
            rb.ignore(key_length + 4);

            /// _time
            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);
            event->_time = std::stoul(value);
            break;
        }
        case 824770572:
        {
            rb.ignore(key_length + 4);

            /// index
            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);
            event->index.swap(value);
            break;
        }
        case 84543253:
        {
            rb.ignore(key_length + 4);

            /// host::
            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);
            event->host = value.substr(HOST_PREFIX.size());
            break;
        }
        case 941037316:
        {
            rb.ignore(key_length + 4);

            /// source::
            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);
            event->source = value.substr(SOURCE_PREFIX.size());
            break;
        }
        case 958137348:
        {
            rb.ignore(key_length + 4);

            /// sourcetype::
            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);
            event->sourcetype = value.substr(SOURCETYPE_PREFIX.size());
            break;
        }
        case 824916566:
        {
            rb.ignore(key_length + 4);

            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);
            event->ctrl_fields.emplace_back("__s2s_eventId", std::move(value));
            break;
        }
        case 724964929:
        {
            rb.ignore(key_length + 4);

            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);
            event->ctrl_fields.emplace_back("__s2s_capabilities", std::move(value));
            break;
        }
        default:
        {
            std::string key;
            key.resize(key_length);
            rb.readStrict(key.data(), key.size());
            removeTrailingNullChar(key);

            rb.ignore(4); /// Skip value length

            rb.readStrict(value.data(), value.size());
            removeTrailingNullChar(value);

            event->ctrl_fields.emplace_back(std::move(key), std::move(value));
        }
    }
}

EventPtr doReadOldPData(ReadBuffer & rb, UInt32 num_keys, UInt32 remaining_bytes, const Forwarder & forwarder)
{
    auto event = std::make_shared<Event>();

    for (UInt32 i = 0; i < num_keys; ++i)
    {
        UInt32 key_length = 0;

        DB::readBinaryBigEndian(key_length, rb);
        ensureEnoughAvailableData(key_length + 4, rb, forwarder, true);
        UInt32 value_length = readBinaryBigEndianUInt32(rb.position() + key_length);

        readKeyValue(rb, key_length, value_length, event, forwarder);

        if (remaining_bytes < 4 + key_length + 4 + value_length)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Invalid key/value length: forwarder={} key_length={} value_length={} remaining={}",
                forwarder.string(),
                key_length,
                value_length,
                remaining_bytes);

        remaining_bytes -= (4 + key_length + 4 + value_length);
    }

    if (remaining_bytes > 0)
        /// May be there is trailing "_raw\0"
        /// Discard them
        rb.ignore(remaining_bytes);

    return event;
}

EventPtr doReadOldPDataCompressed(ReadBuffer & rb, UInt32 num_keys, const Forwarder & forwarder)
{
    auto event = std::make_shared<Event>();

    for (UInt32 i = 0; i < num_keys; ++i)
    {
        UInt32 key_length = 0;
        DB::readBinary(key_length, rb);

        UInt32 value_length = readBinaryUInt32(rb.position() + key_length);
        ensureEnoughAvailableData(key_length + 4, rb, forwarder, true);

        readKeyValue(rb, key_length, value_length, event, forwarder);
    }

    return event;
}

}

EventPtr readOldPData(ReadBuffer & rb, const Forwarder & forwarder)
{
    UInt32 payload_size = 0;
    DB::readBinaryBigEndian(payload_size, rb);
    checkPipelineDataSize(payload_size, forwarder);

    UInt32 remaining_bytes = payload_size;

    UInt32 n = 0; /// Can be number of kvs or compressed data length if it is compressed pData
    DB::readBinaryBigEndian(n, rb);
    remaining_bytes -= 4;

    ensureEnoughAvailableData(2, rb, forwarder, /*throw_if_not_enough=*/true);

    const auto * pos = rb.position();
    /// Check / guess zlib header
    /// 0x78 CM=8 (Deflate), CINFO=7 (32KB window size).
    /// 0x9c : FCHECK=28 (valid checksum), FDICT=0 (no preset dictionary), FLEVEL=2 (default compression).
    if (static_cast<UInt8>(*pos) == 0x78 && static_cast<UInt8>(*(pos + 1)) == 0x9c)
    {
        /// Wait for this packet data available in the buffer since we want avoid a data copy and we need
        /// peek those bytes for some guess work
        if (rb.available() >= n)
        {
            /// All data is available, don't need copy
            ///
            /// zlib deflate
            /// 'n' is the compressed data size
            ZlibInflatingReadBuffer zrb{std::make_unique<ReadBufferFromMemory>(rb.position(), n), CompressionMethod::Zlib};

            /// Read number of key-values
            DB::readBinary(n, zrb);

            auto event = doReadOldPDataCompressed(zrb, n, forwarder);

            /// Skip all compressed data since we already handled it
            rb.ignore(remaining_bytes);

            return event;
        }
        else
        {
            /// Need a copy of the data
            checkFieldValueSize(n, forwarder);

            std::string data;
            data.resize(n);
            rb.readStrict(data.data(), data.size());
            if (remaining_bytes > n)
                rb.ignore(remaining_bytes - n);

            /// zlib deflate
            ZlibInflatingReadBuffer zrb{std::make_unique<ReadBufferFromMemory>(data.data(), data.size()), CompressionMethod::Zlib};

            /// Read number of key-values
            DB::readBinary(n, zrb);
            return doReadOldPDataCompressed(zrb, n, forwarder);
        }
    }
    else
    {
        /// Uncompressed
        return doReadOldPData(rb, n, remaining_bytes, forwarder);
    }
}

}
