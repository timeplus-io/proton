#include <ExternalProtocols/Syslog/SyslogFramer.h>

#include <IO/ReadBufferFromMemory.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <ranges>
#include <span>
#include <string_view>

namespace DB::Syslog
{

SyslogFramer::SyslogFramer(size_t max_message_size_) : max_message_size(max_message_size_)
{
}

FrameResult SyslogFramer::extractMessage(ReadBuffer & buffer)
{
    /// Ensure we have data before attempting to frame
    if (!buffer.hasPendingData() && !buffer.next())
        return FrameResult{};

    /// Try octet-count framing first (RFC 5425/6587)
    /// Only use octet-count if it looks like a valid prefix
    if (hasOctetCountPrefix(buffer))
    {
        FrameResult result = extractOctetCountFramed(buffer);
        /// If we saw an octet-count prefix, never fall back to newline framing on the same buffer:
        /// either we return the complete frame or signal incomplete so caller waits for more data.
        return result;
    }

    /// Fall back to newline framing
    return extractNewlineFramed(buffer);
}

bool SyslogFramer::hasOctetCountPrefix(ReadBuffer & buffer)
{
    /// Octet-count framing starts with digits followed by a space
    /// We need to peek at the buffer without consuming data
    if (!buffer.hasPendingData() && !buffer.next())
        return false;

    /// Create span view for type-safe iteration
    std::span<const char> buf_view(buffer.position(), buffer.buffer().end());

    /// Count leading digits
    auto non_digit_it = std::ranges::find_if_not(buf_view, [](char c) { return std::isdigit(static_cast<unsigned char>(c)); });

    size_t digits = static_cast<size_t>(std::distance(buf_view.begin(), non_digit_it));

    /// Too many digits - not octet-count
    if (digits > 10)
        return false;

    /// If we saw digits but ran out of buffered bytes, treat as partial prefix
    /// so the caller keeps using octet-count mode when more data arrives.
    if (digits > 0 && non_digit_it == buf_view.end())
        return true;

    /// Must have at least one digit followed by a space to confirm prefix
    return digits > 0 && *non_digit_it == ' ';
}

bool SyslogFramer::parseOctetCount(ReadBuffer & buffer, size_t & count, size_t & prefix_length)
{
    /// Peek the length prefix (<digits><SP>) without advancing the buffer cursor.
    count = 0;
    prefix_length = 0;

    std::span<const char> buf_view(buffer.position(), buffer.buffer().end());

    /// Find end of digit sequence
    auto non_digit_it = std::ranges::find_if_not(buf_view, [](char c) { return std::isdigit(static_cast<unsigned char>(c)); });

    size_t digit_count = static_cast<size_t>(std::distance(buf_view.begin(), non_digit_it));

    /// Validate: need 1-10 digits followed by space
    if (digit_count == 0 || digit_count > 10)
        return false;

    if (non_digit_it == buf_view.end() || *non_digit_it != ' ')
        return false;

    /// Parse the count using from_chars for safety and efficiency
    auto [ptr, ec] = std::from_chars(buf_view.data(), buf_view.data() + digit_count, count);
    if (ec != std::errc{} || ptr != buf_view.data() + digit_count)
        return false;

    /// Account for digits + space separator
    prefix_length = digit_count + 1;
    return true;
}

FrameResult SyslogFramer::extractOctetCountFramed(ReadBuffer & buffer)
{
    FrameResult result;

    if (!buffer.hasPendingData() && !buffer.next())
        return result;

    size_t prefix_length = 0;
    size_t count = 0;
    if (!parseOctetCount(buffer, count, prefix_length))
        return FrameResult{};

    /// Validate message size
    if (count > max_message_size)
    {
        /// Message too large - skip the whole frame once we have it
        if (buffer.available() >= prefix_length + count)
            buffer.tryIgnore(prefix_length + count);
        return FrameResult{};
    }

    /// Check if we have enough data for the complete message
    size_t available = buffer.available();
    if (available < prefix_length + count)
    {
        /// Not enough data yet - need to wait for more
        return FrameResult{};
    }

    /// Advance past the prefix now that we know the frame is complete
    buffer.position() += prefix_length;

    /// Read the message
    result.message.resize(count);
    size_t bytes_read = buffer.read(result.message.data(), count);

    if (bytes_read == count)
    {
        result.complete = true;
        result.bytes_consumed = prefix_length + count;
    }

    return result;
}

FrameResult SyslogFramer::extractNewlineFramed(ReadBuffer & buffer)
{
    FrameResult result;
    String message;
    message.reserve(1024); /// Reasonable initial size
    size_t total_bytes_consumed = 0; /// Track actual bytes consumed from buffer

    while (true)
    {
        /// Ensure we have data in the buffer, triggering network I/O if needed
        if (!buffer.hasPendingData())
        {
            if (!buffer.next())
                break; /// EOF or no more data available
        }

        /// Create a span view over the available buffer for type-safe operations
        std::span<const char> buf_view(buffer.position(), buffer.buffer().end());

        /// Search for newline using ranges - cleaner than raw pointer arithmetic
        auto newline_it = std::ranges::find(buf_view, '\n');

        if (newline_it != buf_view.end())
        {
            /// Found newline in current buffer
            size_t chunk_size = static_cast<size_t>(std::distance(buf_view.begin(), newline_it));
            std::string_view chunk(buf_view.data(), chunk_size);

            /// Check if adding this chunk would exceed max size
            if (message.size() + chunk.size() > max_message_size)
            {
                /// Truncate to max size and skip rest until newline
                size_t remaining = max_message_size - message.size();
                message.append(chunk.data(), remaining);
                buffer.position() += chunk.size() + 1; /// Skip past newline
                total_bytes_consumed += chunk.size() + 1;
                result.message = std::move(message);
                result.complete = true;
                result.bytes_consumed = total_bytes_consumed;
                return result;
            }

            /// Append chunk and consume newline
            message.append(chunk);
            buffer.position() += chunk.size() + 1; /// Skip past newline
            total_bytes_consumed += chunk.size() + 1;

            result.message = std::move(message);
            result.complete = true;
            result.bytes_consumed = total_bytes_consumed;
            return result;
        }

        /// No newline in current buffer - append available data and continue
        std::string_view available_view(buf_view.data(), buf_view.size());

        /// Check message size limit before appending
        if (message.size() + available_view.size() > max_message_size)
        {
            /// Would exceed max size - truncate and skip until newline
            size_t remaining = max_message_size - message.size();
            message.append(available_view.data(), remaining);
            buffer.position() += buf_view.size();
            total_bytes_consumed += buf_view.size();

            /// Skip remaining data until we find newline
            while (!buffer.eof())
            {
                if (!buffer.hasPendingData() && !buffer.next())
                    break;

                std::span<const char> skip_view(buffer.position(), buffer.buffer().end());
                auto skip_newline = std::ranges::find(skip_view, '\n');

                if (skip_newline != skip_view.end())
                {
                    size_t skip_bytes = static_cast<size_t>(std::distance(skip_view.begin(), skip_newline)) + 1;
                    buffer.position() += skip_bytes;
                    total_bytes_consumed += skip_bytes;
                    break;
                }
                buffer.position() += skip_view.size();
                total_bytes_consumed += skip_view.size();
            }

            result.message = std::move(message);
            result.complete = true;
            result.bytes_consumed = total_bytes_consumed;
            return result;
        }

        /// Append all available data and trigger next read
        message.append(available_view);
        buffer.position() += buf_view.size();
        total_bytes_consumed += buf_view.size();
    }

    /// Reached EOF without finding newline - incomplete message
    /// Don't return partial data, caller should wait for more data or handle EOF
    return FrameResult{};
}

}
