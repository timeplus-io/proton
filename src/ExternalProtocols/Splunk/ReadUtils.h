#pragma once

#include <IO/ReadHelpers.h>
#include <Common/Exception.h>

#include <bit>

namespace DB
{

namespace ErrorCodes
{
extern const int INCORRECT_DATA;
}

}

namespace DB::SPLK
{

inline uint32_t readBinaryUInt32(const char * pos)
{
    uint32_t v = 0;
    std::memcpy(reinterpret_cast<void *>(&v), pos, sizeof(v));
    return v;
}

inline uint32_t readBinaryBigEndianUInt32(const char * pos)
{
    uint32_t v = readBinaryUInt32(pos);
    DB::transformEndianness<std::endian::big>(v);
    return v;
}

/// Base 128 encoded integer (unsigned LEB128, at most 5 bytes for 32 bits)
inline uint32_t readLEB128(ReadBuffer & rb)
{
    uint32_t result = 0;

    for (size_t i = 0; i < 5; ++i)
    {
        char ch = 0;
        rb.readStrict(ch);

        const auto byte = static_cast<uint8_t>(ch);
        const uint32_t digit = byte & 0x7F;

        /// 4 digits already consumed 28 bits, only 4 bits remain in a 32-bit value
        if (i == 4 && digit > 0x0F)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Corrupted LEB128 value, it overflows 32 bits");

        result |= digit << (7 * i);

        if (byte < 0x80)
            return result;
    }

    throw Exception(ErrorCodes::INCORRECT_DATA, "Corrupted LEB128 value, too many continuation bytes");
}

inline double readDoubleLE(const char * pos)
{
    double d = 0.0;
    std::memcpy(reinterpret_cast<char *>(&d), pos, sizeof(d));
    transformEndianness<std::endian::little>(d);

    return d;
}

}
