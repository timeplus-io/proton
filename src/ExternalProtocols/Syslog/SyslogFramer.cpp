#include <ExternalProtocols/Syslog/SyslogFramer.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <span>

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

    /// Try octet-count framing first (RFC 5425/6587).
    /// Only use octet-count if it looks like a valid prefix. If the prefix cannot be
    /// validated within the current buffer (e.g. its digits are split across reads),
    /// extractOctetCountFramed reads more data and falls back to newline framing if
    /// the consumed digits turn out not to be an octet-count prefix.
    if (hasOctetCountPrefix(buffer))
        return extractOctetCountFramed(buffer);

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

FrameResult SyslogFramer::extractOctetCountFramed(ReadBuffer & buffer)
{
    FrameResult result;

    /// Ensure we have data before attempting to frame
    if (!buffer.hasPendingData() && !buffer.next())
        return result;

    /// Octet-count framing starts with a digit; anything else is newline-framed.
    if (!std::isdigit(static_cast<unsigned char>(*buffer.position())))
        return extractNewlineFramed(buffer);

    /// Read the length prefix (<digits><SP>).
    ///
    /// The prefix can be split between buffer refills (e.g. "12" then "3 message"),
    /// so consume digits as they arrive and remember them: if the first non-digit
    /// is not the SP separator, the bytes consumed so far actually belong to a
    /// newline-framed message.
    String digits;
    digits.reserve(11);

    while (true)
    {
        std::span<const char> buf_view(buffer.position(), buffer.buffer().end());
        auto non_digit_it = std::ranges::find_if_not(buf_view, [](char c) { return std::isdigit(static_cast<unsigned char>(c)); });
        size_t digits_here = static_cast<size_t>(std::distance(buf_view.begin(), non_digit_it));

        /// More than 10 digits can never be a valid octet count, so this must be
        /// newline-framed data that happens to start with digits. Leave the digits
        /// in the current chunk for newline framing and prepend the consumed ones.
        if (digits.size() + digits_here > 10)
            return extractNewlineFramedImpl(buffer, std::move(digits));

        if (digits_here > 0)
        {
            digits.append(buf_view.data(), digits_here);
            buffer.position() += digits_here;
        }

        if (non_digit_it != buf_view.end())
        {
            /// Digits must be followed by a single space.
            if (*non_digit_it == ' ')
            {
                buffer.position() += 1; /// Consume the separator
                break;
            }

            /// Not an octet-count prefix; the consumed digits are the beginning
            /// of a newline-framed message.
            return extractNewlineFramedImpl(buffer, std::move(digits));
        }

        /// Ran out of buffered data in the middle of the digit run. All buffered
        /// bytes have been consumed, so it is safe to read more.
        if (!buffer.next())
            return result; /// EOF in the middle of the prefix
    }

    size_t count = 0;
    auto [ptr, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), count);
    if (ec != std::errc{} || ptr != digits.data() + digits.size())
        return result; /// Unreachable for 1-10 ASCII digits; malformed framing

    /// Validate message size
    if (count > max_message_size)
    {
        /// Message too large - discard the whole frame. Skipping incrementally
        /// handles payloads that span several buffer refills, and leaves the
        /// stream positioned at the start of the next frame.
        const size_t skipped = buffer.tryIgnore(count);
        if (skipped == count)
            result.bytes_consumed = digits.size() + 1 + count;
        return result;
    }

    /// Read the message. buffer.read() pulls more data as needed, so a frame that
    /// spans multiple network reads is handled correctly.
    result.message.resize(count);
    size_t bytes_read = buffer.read(result.message.data(), count);

    if (bytes_read == count)
    {
        result.complete = true;
        result.bytes_consumed = digits.size() + 1 + count;
    }

    return result;
}

FrameResult SyslogFramer::extractNewlineFramed(ReadBuffer & buffer)
{
    return extractNewlineFramedImpl(buffer, String{});
}

FrameResult SyslogFramer::extractNewlineFramedImpl(ReadBuffer & buffer, String && initial) const
{
    FrameResult result;

    String message = std::move(initial);
    const size_t initial_size = message.size();
    message.reserve(std::max<size_t>(1024, initial_size)); /// Reasonable initial size

    /// Track actual bytes consumed from the buffer, including already-consumed prefix bytes
    size_t total_bytes_consumed = initial_size;
    bool skipping_oversized_line = false;

    /// The prepended prefix may already exceed the limit (e.g. max_message_size < 10)
    if (initial_size > max_message_size)
    {
        message.resize(max_message_size);
        skipping_oversized_line = true;
    }

    while (true)
    {
        if (skipping_oversized_line)
        {
            /// Already truncated - discard the rest of the line
            if (!buffer.hasPendingData() && !buffer.next())
                break; /// EOF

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
            continue;
        }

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

            /// Check if adding this chunk would exceed max size
            if (message.size() + chunk_size > max_message_size)
            {
                /// Truncate to max size and skip rest until newline
                size_t remaining = max_message_size - message.size();
                message.append(buf_view.data(), remaining);
                buffer.position() += chunk_size + 1; /// Skip past newline
                total_bytes_consumed += chunk_size + 1;
                result.message = std::move(message);
                result.complete = true;
                result.bytes_consumed = total_bytes_consumed;
                return result;
            }

            /// Append chunk and consume newline
            message.append(buf_view.data(), chunk_size);
            buffer.position() += chunk_size + 1; /// Skip past newline
            total_bytes_consumed += chunk_size + 1;

            result.message = std::move(message);
            result.complete = true;
            result.bytes_consumed = total_bytes_consumed;
            return result;
        }

        /// No newline in current buffer - append available data and continue
        /// Check message size limit before appending
        if (message.size() + buf_view.size() > max_message_size)
        {
            /// Would exceed max size - truncate and skip until newline
            size_t remaining = max_message_size - message.size();
            message.append(buf_view.data(), remaining);
            buffer.position() += buf_view.size();
            total_bytes_consumed += buf_view.size();

            skipping_oversized_line = true;
            continue;
        }

        /// Append all available data and trigger next read
        message.append(buf_view.data(), buf_view.size());
        buffer.position() += buf_view.size();
        total_bytes_consumed += buf_view.size();
    }

    if (skipping_oversized_line)
    {
        /// EOF while discarding the rest of an oversized line: still return the
        /// truncated message, matching the in-line truncation cases above.
        result.message = std::move(message);
        result.complete = true;
        result.bytes_consumed = total_bytes_consumed;
        return result;
    }

    /// Reached EOF without finding newline - incomplete message
    /// Don't return partial data, caller should wait for more data or handle EOF
    return FrameResult{};
}

}
