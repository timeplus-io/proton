#include <ExternalProtocols/Splunk/S2SCommon.h>

#include <IO/WriteHelpers.h>

#include <cmath>
#include <cstring>

namespace DB::SPLK
{

/// Layout : [serialized bytes in big endian - 4 bytes]
///          [num of key-value pairs in big endian - 4 bytes]
///          [key-length + 1][key + '\0'][value-length + 1][value + '\0']
///          [0 - 4 bytes]
///          [5 - 4 bytes in big endian] -- length of '_raw' + 1
std::string serializeKeyValues(const std::vector<std::pair<std::string_view, std::string_view>> & kvs)
{
    std::string data;
    data.reserve(512);
    {
        DB::WriteBufferFromString wb{data};

        UInt32 payload_size = 0;
        /// Reserve the first 4 bytes for total serialized payload size, we will revisit it later
        DB::writeBinaryBigEndian(payload_size, wb);

        /// Write number of key-values
        DB::writeBinaryBigEndian(static_cast<UInt32>(kvs.size()), wb);
        payload_size += 4;

        for (const auto & [k, v] : kvs)
        {
            /// Write key
            auto key_size = static_cast<UInt32>(k.size() + 1);
            DB::writeBinaryBigEndian(key_size, wb);
            wb.write(k.data(), k.size());
            wb.write('\0');
            payload_size += 4 + key_size;

            /// Write value
            auto value_size = static_cast<UInt32>(v.size() + 1);
            DB::writeBinaryBigEndian(value_size, wb);
            wb.write(v.data(), v.size());
            wb.write('\0');
            payload_size += 4 + value_size;
        }

        UInt32 terminate_kvs_mark = 0;
        DB::writeBinaryBigEndian(terminate_kvs_mark, wb);
        payload_size += 4;

        std::string_view raw{"_raw"};
        auto raw_size = static_cast<UInt32>(raw.size() + 1);
        DB::writeBinaryBigEndian(raw_size, wb);
        wb.write(raw.data(), raw.size());
        wb.write('\0');
        payload_size += 4 + raw_size;

        /// Fix the total serialized bytes
        DB::transformEndianness<std::endian::big>(payload_size);
        std::memcpy(data.data(), reinterpret_cast<const char *>(&payload_size), 4);
    }

    return data;
}

double decodeSubseconds(uint32_t subseconds)
{
    if (subseconds < 1)
        return 0.0;

    int shift_count = 0;
    uint32_t numerator = subseconds;

    // Loop calculates the number of '0's needed immediately after "0."
    while (!(numerator & 1))
    {
        numerator >>= 1;
        shift_count++;
    }

    // 'value' is the integer part that forms the decimal digits (e.g., 127 for e=255)
    uint32_t value = (subseconds >> 1);

    auto power_of_10 = [](int k) {
        if (k <= 0)
            return 1.0;

        // Use std::pow for convenience, but a simple loop can be faster for small, known k.
        // For maximum efficiency with small k, one might use a switch/case or a loop.
        double result = 1.0;
        for (int i = 0; i < k; ++i)
            result *= 10.0;

        return result;
    };

    /// Calculates the number of decimal digits in a non-negative integer.
    auto count_digits = [](uint32_t n) {
        if (n == 0)
            return 1;

        // Mathematically, the number of digits is floor(log10(n)) + 1.
        // This is the fastest method for uint64_t.
        return static_cast<int>(std::floor(std::log10(n))) + 1;
    };

    // Calculate the number of digits in 'value' (e.g., 3 for 127)
    int num_digits = count_digits(value);

    // The total exponent for the denominator is the sum of:
    // a) The leading decimal zeros (shift_count)
    // b) The number of digits in the integer value itself (num_digits)
    int total_exponent = shift_count + num_digits;

    // 4. Calculate Divisor (10 ^ total_exponent)
    // This correctly places the decimal point.
    double divisor = power_of_10(total_exponent);

    // 5. Final Result
    // Result = 127 / 1000 = 0.127 (for e=255)
    // Result = 5 / 100 = 0.05 (for e=10)
    return static_cast<double>(value) / divisor;
}
}
