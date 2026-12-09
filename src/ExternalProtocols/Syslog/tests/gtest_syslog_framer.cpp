/// Generate octet-count framed streams, verify correct extraction
/// Generate newline-framed streams, verify correct splitting

#include <ExternalProtocols/Syslog/SyslogFramer.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <random>
#include <sstream>
#include <vector>

using namespace DB;
using namespace DB::Syslog;

namespace
{

/// Test case for octet-count framing
struct OctetCountTestCase
{
    String description;
    String framed_data;
    std::vector<String> expected_messages;
};

/// Generate octet-count framed test cases
std::vector<OctetCountTestCase> generateOctetCountTestCases()
{
    std::vector<OctetCountTestCase> cases;

    /// Single simple message
    cases.push_back({
        "Single simple message",
        "13 Hello, World!",
        {"Hello, World!"}
    });

    /// Single syslog-like message
    /// Note: "<34>1 2023-01-01T00:00:00Z host app - - - msg" is 45 bytes
    cases.push_back({
        "Single syslog message",
        "45 <34>1 2023-01-01T00:00:00Z host app - - - msg",
        {"<34>1 2023-01-01T00:00:00Z host app - - - msg"}
    });

    /// Multiple messages in sequence
    cases.push_back({
        "Multiple messages",
        "5 Hello6 World!",
        {"Hello", "World!"}
    });

    /// Message with newlines (should be preserved)
    cases.push_back({
        "Message with embedded newlines",
        "12 Line1\nLine2\n",
        {"Line1\nLine2\n"}
    });

    /// Empty message (edge case)
    cases.push_back({
        "Zero-length message",
        "0 ",
        {""}
    });

    /// Large count value
    cases.push_back({
        "Larger message",
        "100 " + String(100, 'X'),
        {String(100, 'X')}
    });

    return cases;
}

/// Test case for newline framing
struct NewlineTestCase
{
    String description;
    String framed_data;
    std::vector<String> expected_messages;
};

/// Generate newline-framed test cases
std::vector<NewlineTestCase> generateNewlineTestCases()
{
    std::vector<NewlineTestCase> cases;

    /// Single message with newline
    cases.push_back({
        "Single message",
        "Hello, World!\n",
        {"Hello, World!"}
    });

    /// Multiple messages
    cases.push_back({
        "Multiple messages",
        "Message 1\nMessage 2\nMessage 3\n",
        {"Message 1", "Message 2", "Message 3"}
    });

    /// Syslog-like messages
    cases.push_back({
        "Syslog messages",
        "<34>Oct 11 22:14:15 host app: msg1\n<35>Oct 11 22:14:16 host app: msg2\n",
        {"<34>Oct 11 22:14:15 host app: msg1", "<35>Oct 11 22:14:16 host app: msg2"}
    });

    /// Empty lines (should produce empty messages)
    cases.push_back({
        "Empty lines",
        "\n\n",
        {"", ""}
    });

    /// Message with spaces
    cases.push_back({
        "Message with spaces",
        "  spaced message  \n",
        {"  spaced message  "}
    });

    return cases;
}

/// Generate random messages for property testing
class MessageGenerator
{
public:
    explicit MessageGenerator(unsigned int seed = 42) : rng(seed) {}

    /// Generate a random printable string of given length
    String generateMessage(size_t length)
    {
        static const char charset[] =
            "abcdefghijklmnopqrstuvwxyz"
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
            "0123456789"
            " !@#$%^&*()_+-=[]{}|;':\",./<>?";

        String result;
        result.reserve(length);
        std::uniform_int_distribution<size_t> dist(0, sizeof(charset) - 2);

        for (size_t i = 0; i < length; ++i)
            result += charset[dist(rng)];

        return result;
    }

    /// Generate a random message length
    size_t generateLength(size_t min_len, size_t max_len)
    {
        std::uniform_int_distribution<size_t> dist(min_len, max_len);
        return dist(rng);
    }

private:
    std::mt19937 rng;
};

}

/// Parameterized test for octet-count framing
class OctetCountFramerTest : public ::testing::TestWithParam<OctetCountTestCase>
{
};

TEST_P(OctetCountFramerTest, ExtractMessages)
{
    const auto & test_case = GetParam();
    SyslogFramer framer;

    ReadBufferFromString buffer(test_case.framed_data);
    std::vector<String> extracted_messages;

    while (!buffer.eof())
    {
        FrameResult result = framer.extractMessage(buffer);
        if (result.complete)
            extracted_messages.push_back(result.message);
        else
            break;
    }

    ASSERT_EQ(extracted_messages.size(), test_case.expected_messages.size())
        << "Message count mismatch for: " << test_case.description;

    for (size_t i = 0; i < extracted_messages.size(); ++i)
    {
        EXPECT_EQ(extracted_messages[i], test_case.expected_messages[i])
            << "Message " << i << " mismatch for: " << test_case.description;
    }
}

INSTANTIATE_TEST_SUITE_P(
    OctetCountFraming,
    OctetCountFramerTest,
    ::testing::ValuesIn(generateOctetCountTestCases())
);

/// Parameterized test for newline framing
class NewlineFramerTest : public ::testing::TestWithParam<NewlineTestCase>
{
};

TEST_P(NewlineFramerTest, ExtractMessages)
{
    const auto & test_case = GetParam();
    SyslogFramer framer;

    ReadBufferFromString buffer(test_case.framed_data);
    std::vector<String> extracted_messages;

    while (!buffer.eof())
    {
        FrameResult result = framer.extractMessage(buffer);
        if (result.complete)
            extracted_messages.push_back(result.message);
        else
            break;
    }

    ASSERT_EQ(extracted_messages.size(), test_case.expected_messages.size())
        << "Message count mismatch for: " << test_case.description;

    for (size_t i = 0; i < extracted_messages.size(); ++i)
    {
        EXPECT_EQ(extracted_messages[i], test_case.expected_messages[i])
            << "Message " << i << " mismatch for: " << test_case.description;
    }
}

INSTANTIATE_TEST_SUITE_P(
    NewlineFraming,
    NewlineFramerTest,
    ::testing::ValuesIn(generateNewlineTestCases())
);

/// Property test: For any sequence of messages with octet-count framing,
/// the framer extracts exactly those messages with correct content
TEST(SyslogFramerProperty, OctetCountRoundTrip)
{
    MessageGenerator gen(12345);
    SyslogFramer framer;

    /// Run 100+ iterations as required by testing strategy
    for (int iteration = 0; iteration < 100; ++iteration)
    {
        /// Generate random messages
        size_t num_messages = gen.generateLength(1, 10);
        std::vector<String> original_messages;
        String framed_stream;

        for (size_t i = 0; i < num_messages; ++i)
        {
            size_t msg_len = gen.generateLength(1, 500);
            String msg = gen.generateMessage(msg_len);
            original_messages.push_back(msg);

            /// Frame with octet-count
            framed_stream += std::to_string(msg.size()) + " " + msg;
        }

        /// Extract messages
        ReadBufferFromString buffer(framed_stream);
        std::vector<String> extracted_messages;

        while (!buffer.eof())
        {
            FrameResult result = framer.extractMessage(buffer);
            if (result.complete)
                extracted_messages.push_back(result.message);
            else
                break;
        }

        /// Verify
        ASSERT_EQ(extracted_messages.size(), original_messages.size())
            << "Iteration " << iteration << ": message count mismatch";

        for (size_t i = 0; i < original_messages.size(); ++i)
        {
            EXPECT_EQ(extracted_messages[i], original_messages[i])
                << "Iteration " << iteration << ", message " << i << ": content mismatch";
        }
    }
}

/// Property test: For any sequence of messages with newline framing,
/// the framer extracts exactly those messages split at newline boundaries
TEST(SyslogFramerProperty, NewlineRoundTrip)
{
    MessageGenerator gen(54321);
    SyslogFramer framer;

    /// Run 100+ iterations as required by testing strategy
    for (int iteration = 0; iteration < 100; ++iteration)
    {
        /// Generate random messages (without newlines in content)
        /// Messages start with '<' to look like syslog (avoids octet-count detection)
        size_t num_messages = gen.generateLength(1, 10);
        std::vector<String> original_messages;
        String framed_stream;

        for (size_t i = 0; i < num_messages; ++i)
        {
            size_t msg_len = gen.generateLength(1, 500);
            String msg = "<" + gen.generateMessage(msg_len);  /// Prefix with '<' like syslog

            /// Remove any newlines from generated message
            std::replace(msg.begin(), msg.end(), '\n', ' ');

            original_messages.push_back(msg);
            framed_stream += msg + "\n";
        }

        /// Extract messages
        ReadBufferFromString buffer(framed_stream);
        std::vector<String> extracted_messages;

        while (!buffer.eof())
        {
            FrameResult result = framer.extractMessage(buffer);
            if (result.complete)
                extracted_messages.push_back(result.message);
            else
                break;
        }

        /// Verify
        ASSERT_EQ(extracted_messages.size(), original_messages.size())
            << "Iteration " << iteration << ": message count mismatch";

        for (size_t i = 0; i < original_messages.size(); ++i)
        {
            EXPECT_EQ(extracted_messages[i], original_messages[i])
                << "Iteration " << iteration << ", message " << i << ": content mismatch";
        }
    }
}

/// Test hasOctetCountPrefix detection
TEST(SyslogFramer, HasOctetCountPrefix)
{
    SyslogFramer framer;

    /// Should detect octet-count prefix
    {
        String data = "123 message";
        ReadBufferFromString buffer(data);
        EXPECT_TRUE(framer.hasOctetCountPrefix(buffer));
    }

    /// Should not detect for non-digit start
    {
        String data = "<34>syslog message\n";
        ReadBufferFromString buffer(data);
        EXPECT_FALSE(framer.hasOctetCountPrefix(buffer));
    }

    /// Should not detect for empty buffer
    {
        String data = "";
        ReadBufferFromString buffer(data);
        EXPECT_FALSE(framer.hasOctetCountPrefix(buffer));
    }

    /// Should detect single digit
    {
        String data = "5 hello";
        ReadBufferFromString buffer(data);
        EXPECT_TRUE(framer.hasOctetCountPrefix(buffer));
    }
}

/// Test incomplete message handling
TEST(SyslogFramer, IncompleteMessages)
{
    SyslogFramer framer;

    /// Incomplete octet-count (not enough data)
    {
        String data = "100 short";  /// Says 100 bytes but only has 5
        ReadBufferFromString buffer(data);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_FALSE(result.complete);
    }

    /// Incomplete newline (no terminator)
    {
        String data = "message without newline";
        ReadBufferFromString buffer(data);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_FALSE(result.complete);
    }

    /// Incomplete octet-count prefix
    {
        String data = "123";  /// No space after count
        ReadBufferFromString buffer(data);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_FALSE(result.complete);
    }
}

/// Test message size limits
TEST(SyslogFramer, MessageSizeLimits)
{
    /// Create framer with small limit
    SyslogFramer framer(100);

    /// Newline-framed message exceeding limit should be truncated
    {
        String long_message = String(200, 'X') + "\n";
        ReadBufferFromString buffer(long_message);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_TRUE(result.complete);
        EXPECT_EQ(result.message.size(), 100u);  /// Truncated to limit
    }
}

/// Test edge cases
TEST(SyslogFramer, EdgeCases)
{
    SyslogFramer framer;

    /// Empty buffer
    {
        String data = "";
        ReadBufferFromString buffer(data);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_FALSE(result.complete);
    }

    /// Just a newline
    {
        String data = "\n";
        ReadBufferFromString buffer(data);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_TRUE(result.complete);
        EXPECT_EQ(result.message, "");
    }

    /// Octet-count with zero length
    {
        String data = "0 ";
        ReadBufferFromString buffer(data);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_TRUE(result.complete);
        EXPECT_EQ(result.message, "");
    }

    /// Mixed framing in sequence (octet-count then newline-like content)
    {
        String data = "5 Hello";  /// Octet-count framed
        ReadBufferFromString buffer(data);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_TRUE(result.complete);
        EXPECT_EQ(result.message, "Hello");
    }
}

namespace
{

/// ReadBuffer that exposes at most `chunk_size` bytes per refill, simulating how a
/// socket delivers a stream in arbitrarily sized pieces.
class ChunkedReadBuffer final : public ReadBuffer
{
public:
    ChunkedReadBuffer(String data_, size_t chunk_size_)
        : ReadBuffer(nullptr, 0)
        , data(std::move(data_))
        , chunk_size(std::max<size_t>(1, chunk_size_))
    {
    }

private:
    bool nextImpl() override
    {
        if (offset >= data.size())
            return false;

        size_t n = std::min(chunk_size, data.size() - offset);
        BufferBase::set(data.data() + offset, n, 0);
        offset += n;
        return true;
    }

    String data;
    size_t chunk_size;
    size_t offset = 0;
};

}

/// Octet-count frames whose prefix and/or payload span several buffer refills
TEST(SyslogFramer, OctetCountFrameSplitAcrossChunks)
{
    SyslogFramer framer(64);
    String payload = "hello world, split across many reads";
    String stream = std::to_string(payload.size()) + " " + payload;

    for (size_t chunk_size : {1, 2, 3, 5, 8, 16, 64})
    {
        ChunkedReadBuffer buffer(stream, chunk_size);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_TRUE(result.complete) << "chunk_size=" << chunk_size;
        EXPECT_EQ(result.message, payload) << "chunk_size=" << chunk_size;
    }
}

/// All parts of the framing (digits, separator, payload) can be split, including
/// zero-length frames followed by more frames
TEST(SyslogFramer, MultipleOctetCountFramesAcrossChunks)
{
    SyslogFramer framer(64);
    std::vector<String> messages = {"hello", "", "world!", "a slightly longer message"};
    String stream;
    for (const auto & message : messages)
        stream += std::to_string(message.size()) + " " + message;

    for (size_t chunk_size : {1, 3, 7, 32})
    {
        ChunkedReadBuffer buffer(stream, chunk_size);
        std::vector<String> extracted;

        while (!buffer.eof())
        {
            FrameResult result = framer.extractMessage(buffer);
            if (!result.complete)
                break;
            extracted.push_back(result.message);
        }

        EXPECT_EQ(extracted, messages) << "chunk_size=" << chunk_size;
    }
}

/// Oversized octet-count frames must be skipped even when their payload spans
/// refills, and the following frame must still be extracted
TEST(SyslogFramer, OversizedOctetCountFrameAcrossChunks)
{
    SyslogFramer framer(8);
    /// 10-byte oversize frame followed by a valid 5-byte frame
    String stream = "10 0123456789" + String("5 hello\n");

    for (size_t chunk_size : {1, 2, 4, 8})
    {
        ChunkedReadBuffer buffer(stream, chunk_size);

        FrameResult skipped = framer.extractMessage(buffer);
        EXPECT_FALSE(skipped.complete) << "chunk_size=" << chunk_size;

        FrameResult next = framer.extractMessage(buffer);
        EXPECT_TRUE(next.complete) << "chunk_size=" << chunk_size;
        EXPECT_EQ(next.message, "hello") << "chunk_size=" << chunk_size;
    }
}

/// A newline-framed message that starts with digits must not be mistaken for an
/// octet-count frame when the leading digit run is split from its delimiter
TEST(SyslogFramer, NewlineMessageStartingWithDigitsAcrossChunks)
{
    SyslogFramer framer(64);
    String message = "2023-01-01T00:00:00Z host app: hello";

    for (size_t chunk_size : {4, 5, 6, 8})
    {
        ChunkedReadBuffer buffer(message + "\n", chunk_size);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_TRUE(result.complete) << "chunk_size=" << chunk_size;
        EXPECT_EQ(result.message, message) << "chunk_size=" << chunk_size;
    }
}

/// More than 10 leading digits can never be an octet count, even when split
TEST(SyslogFramer, LongDigitRunIsTreatedAsNewline)
{
    SyslogFramer framer(1024);
    String message = "1234567890123 is not an octet count";

    for (size_t chunk_size : {5, 10, 11, 16})
    {
        ChunkedReadBuffer buffer(message + "\n", chunk_size);
        FrameResult result = framer.extractMessage(buffer);
        ASSERT_TRUE(result.complete) << "chunk_size=" << chunk_size;
        EXPECT_EQ(result.message, message) << "chunk_size=" << chunk_size;
    }
}

/// Incomplete frames at EOF must return incomplete instead of hanging or
/// misreporting a message
TEST(SyslogFramer, IncompleteOctetFrameAcrossChunks)
{
    SyslogFramer framer(64);

    /// Prefix says 100 bytes, only 5 are present
    {
        ChunkedReadBuffer buffer("100 short", 3);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_FALSE(result.complete);
    }

    /// EOF in the middle of the digit run
    {
        ChunkedReadBuffer buffer("12", 1);
        FrameResult result = framer.extractMessage(buffer);
        EXPECT_FALSE(result.complete);
    }
}


/// ============================================================================
/// Property 9: UDP Packet Splitting
/// ============================================================================

namespace
{

/// Simulates the UDP packet splitting logic
class UDPPacketSplitter
{
public:
    static std::vector<String> splitOnNewlines(const char * data, size_t size)
    {
        std::vector<String> messages;
        const char * start = data;
        const char * end = data + size;
        const char * current = start;

        while (current < end)
        {
            const char * newline = static_cast<const char *>(memchr(current, '\n', end - current));
            if (newline)
            {
                size_t msg_len = newline - current;
                if (msg_len > 0)
                    messages.emplace_back(current, msg_len);
                current = newline + 1;
            }
            else
            {
                size_t msg_len = end - current;
                if (msg_len > 0)
                    messages.emplace_back(current, msg_len);
                break;
            }
        }
        return messages;
    }

    static std::vector<String> singleMessage(const char * data, size_t size)
    {
        std::vector<String> messages;
        if (size > 0)
            messages.emplace_back(data, size);
        return messages;
    }
};

}

TEST(UDPSplitting, BasicSplitting)
{
    String data = "<34>Oct 11 22:14:15 host app: msg1\n<35>Oct 11 22:14:16 host app: msg2";
    auto messages = UDPPacketSplitter::splitOnNewlines(data.data(), data.size());

    ASSERT_EQ(messages.size(), 2u);
    EXPECT_EQ(messages[0], "<34>Oct 11 22:14:15 host app: msg1");
    EXPECT_EQ(messages[1], "<35>Oct 11 22:14:16 host app: msg2");
}

TEST(UDPSplitting, TrailingNewline)
{
    String data = "msg1\nmsg2\n";
    auto messages = UDPPacketSplitter::splitOnNewlines(data.data(), data.size());

    ASSERT_EQ(messages.size(), 2u);
    EXPECT_EQ(messages[0], "msg1");
    EXPECT_EQ(messages[1], "msg2");
}

TEST(UDPSplitting, SingleMessageMode)
{
    String data = "msg1\nmsg2\nmsg3";
    auto messages = UDPPacketSplitter::singleMessage(data.data(), data.size());

    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0], data);
}

TEST(UDPSplitting, EmptyPacket)
{
    String empty;
    auto messages = UDPPacketSplitter::splitOnNewlines(empty.data(), 0);
    EXPECT_TRUE(messages.empty());
}

TEST(UDPSplitting, OnlyNewlines)
{
    String data = "\n\n\n";
    auto messages = UDPPacketSplitter::splitOnNewlines(data.data(), data.size());
    EXPECT_TRUE(messages.empty());
}
