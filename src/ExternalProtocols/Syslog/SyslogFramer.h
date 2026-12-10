#pragma once

#include <Core/Types.h>
#include <IO/ReadBuffer.h>

namespace DB::Syslog
{

/// Message framing result
struct FrameResult
{
    String message;
    bool complete = false;
    size_t bytes_consumed = 0;
};

/// Handles message framing for TCP syslog streams
/// Supports both octet-count framing (RFC 5425/6587) and newline-delimited framing
///
/// Octet-count framing format: <length> <SP> <message>
/// Example: "123 <message of 123 bytes>"
///
/// Newline framing: messages are delimited by LF ('\n') characters
class SyslogFramer final
{
public:
    /// Maximum message size to prevent memory exhaustion (default 64KB)
    static constexpr size_t DEFAULT_MAX_MESSAGE_SIZE = 65536;

    /// \param max_message_size Maximum allowed message size in bytes
    explicit SyslogFramer(size_t max_message_size = DEFAULT_MAX_MESSAGE_SIZE);

    /// Extract next complete message from buffer
    /// Returns empty optional if no complete message available
    /// \param buffer ReadBuffer to extract from
    /// \return FrameResult with extracted message or empty if incomplete
    FrameResult extractMessage(ReadBuffer & buffer);

    /// Check if buffer starts with octet-count prefix (digits followed by space)
    /// Does not consume any data from the buffer
    /// \param buffer ReadBuffer to check
    /// \return true if buffer appears to start with octet-count framing
    bool hasOctetCountPrefix(ReadBuffer & buffer);

    /// Extract message using octet-count framing (RFC 5425/6587)
    /// Format: <length> <SP> <message>
    /// \param buffer ReadBuffer to extract from
    /// \return FrameResult with extracted message or empty if incomplete
    FrameResult extractOctetCountFramed(ReadBuffer & buffer);

    /// Extract message using newline delimiter
    /// \param buffer ReadBuffer to extract from
    /// \return FrameResult with extracted message or empty if incomplete
    FrameResult extractNewlineFramed(ReadBuffer & buffer);

    size_t getMaxMessageSize() const { return max_message_size; }

private:
    /// Newline framing with already-consumed bytes prepended to the message.
    /// Used when a digit run that looked like an octet-count prefix turns out to
    /// be the beginning of a newline-framed message.
    FrameResult extractNewlineFramedImpl(ReadBuffer & buffer, String && initial) const;

    size_t max_message_size;
};

}
