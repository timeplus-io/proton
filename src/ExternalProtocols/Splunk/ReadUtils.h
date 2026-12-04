#pragma once

#include <IO/ReadHelpers.h>

#include <bit>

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

/// Base 128 encoded integer
inline uint32_t readLEB128(ReadBuffer & rb)
{
    uint32_t s = 0;
    uint32_t r = 1;
    char ch = 0;

    do
    {
        rb.readStrict(ch);
        s += static_cast<uint32_t>((static_cast<uint8_t>(ch) & 0x7F)) * r;
        r *= 128;
    } while (static_cast<uint8_t>(ch) >= 0x80);

    return s;
}

inline double readDoubleLE(const char * pos)
{
    double d = 0.0;
    std::memcpy(reinterpret_cast<char *>(&d), pos, sizeof(d));
    transformEndianness<std::endian::little>(d);

    return d;
}

}
