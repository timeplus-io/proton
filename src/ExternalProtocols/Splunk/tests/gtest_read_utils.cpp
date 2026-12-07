#include <ExternalProtocols/Splunk/ReadUtils.h>

#include <IO/ReadBufferFromMemory.h>
#include <Common/Exception.h>

#include <gtest/gtest.h>

#include <initializer_list>
#include <limits>
#include <string>

namespace
{

std::string encode(std::initializer_list<uint8_t> bytes)
{
    std::string encoded;
    encoded.reserve(bytes.size());
    for (auto byte : bytes)
        encoded.push_back(static_cast<char>(byte));
    return encoded;
}

uint32_t decode(std::initializer_list<uint8_t> bytes)
{
    const auto encoded = encode(bytes);
    DB::ReadBufferFromMemory in(encoded.data(), encoded.size());
    return DB::SPLK::readLEB128(in);
}

/// Returns the error code thrown while decoding, 0 if decoding succeeded
int decodeErrorCode(std::initializer_list<uint8_t> bytes)
{
    try
    {
        decode(bytes);
    }
    catch (const DB::Exception & e)
    {
        return e.code();
    }
    return 0;
}

}

TEST(ReadLEB128, SingleByteValues)
{
    EXPECT_EQ(decode({0x00}), 0u);
    EXPECT_EQ(decode({0x01}), 1u);
    EXPECT_EQ(decode({0x7F}), 127u);
}

TEST(ReadLEB128, MultiByteValues)
{
    EXPECT_EQ(decode({0x80, 0x01}), 128u);
    EXPECT_EQ(decode({0xAC, 0x02}), 300u);
    EXPECT_EQ(decode({0x80, 0x80, 0x01}), 16384u);
    EXPECT_EQ(decode({0x80, 0x80, 0x80, 0x01}), 2097152u);
    EXPECT_EQ(decode({0x80, 0x80, 0x80, 0x80, 0x01}), 268435456u);
}

TEST(ReadLEB128, MaxUInt32)
{
    /// The 5th byte holds only the top 4 bits of a 32-bit value
    EXPECT_EQ(decode({0xFF, 0xFF, 0xFF, 0xFF, 0x0F}), std::numeric_limits<uint32_t>::max());
}

TEST(ReadLEB128, RejectsValueOverflowing32Bits)
{
    EXPECT_EQ(decodeErrorCode({0xFF, 0xFF, 0xFF, 0xFF, 0x7F}), DB::ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(decodeErrorCode({0xFF, 0xFF, 0xFF, 0xFF, 0x10}), DB::ErrorCodes::INCORRECT_DATA);
}

TEST(ReadLEB128, RejectsUnterminatedValue)
{
    /// Continuation flag set on the 5th byte: a 6th byte would not fit in 32 bits
    EXPECT_EQ(decodeErrorCode({0x80, 0x80, 0x80, 0x80, 0x80}), DB::ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(decodeErrorCode({0x80, 0x80, 0x80, 0x80, 0x81}), DB::ErrorCodes::INCORRECT_DATA);

    /// Truncated input is rejected instead of looping
    EXPECT_THROW(decode({0x80}), DB::Exception);
}

TEST(ReadLEB128, ReadsConsecutiveValues)
{
    const auto encoded = encode({0xAC, 0x02, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F});
    DB::ReadBufferFromMemory in(encoded.data(), encoded.size());

    EXPECT_EQ(DB::SPLK::readLEB128(in), 300u);
    EXPECT_EQ(DB::SPLK::readLEB128(in), 0u);
    EXPECT_EQ(DB::SPLK::readLEB128(in), std::numeric_limits<uint32_t>::max());
    EXPECT_TRUE(in.eof());
}
