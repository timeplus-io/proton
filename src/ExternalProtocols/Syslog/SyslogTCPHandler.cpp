#include <ExternalProtocols/Syslog/SyslogTCPHandler.h>

#include <IO/ReadBufferFromPocoSocket.h>
#include <Server/IServer.h>
#include <Server/TCPServer.h>
#include <Storages/ExternalStream/Syslog/Syslog.h>
#include <base/scope_guard.h>

#include <Poco/Net/IPAddress.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/SocketAddress.h>

#include <Common/CurrentMetrics.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <Common/re2.h>

#if USE_SSL
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/X509Certificate.h>

#include <openssl/x509v3.h>
#endif

namespace CurrentMetrics
{
extern const Metric SyslogTCPConnection;
}

namespace DB::Syslog
{

#if USE_SSL
namespace
{

std::optional<bool> matchClientCertificateSubjectAltNames(X509 * certificate, const re2::RE2 & pattern)
{
    if (!certificate)
        return std::nullopt;

    STACK_OF(GENERAL_NAME) * san_names
        = static_cast<STACK_OF(GENERAL_NAME) *>(X509_get_ext_d2i(certificate, NID_subject_alt_name, nullptr, nullptr));
    if (!san_names)
        return std::nullopt;

    SCOPE_EXIT({ GENERAL_NAMES_free(san_names); });

    /// NOTE: Avoid sk_GENERAL_NAME_* macros because OpenSSL headers can trigger
    /// -Wused-but-marked-unused under clang-19 + -Weverything -Werror.
    const auto * san_stack = reinterpret_cast<const OPENSSL_STACK *>(san_names);
    const int san_count = OPENSSL_sk_num(san_stack);
    bool has_supported_san = false;
    for (int i = 0; i < san_count; ++i)
    {
        const auto * san = reinterpret_cast<const GENERAL_NAME *>(OPENSSL_sk_value(san_stack, i));
        if (!san)
            continue;

        if (san->type == GEN_DNS)
        {
            const unsigned char * data = ASN1_STRING_get0_data(san->d.dNSName);
            if (!data)
                continue;

            const int length = ASN1_STRING_length(san->d.dNSName);
            if (length > 0)
            {
                has_supported_san = true;
                if (re2::RE2::FullMatch(re2::StringPiece(reinterpret_cast<const char *>(data), length), pattern))
                    return true;
            }
        }
        else if (san->type == GEN_IPADD)
        {
            const unsigned char * data = ASN1_STRING_get0_data(san->d.iPAddress);
            if (!data)
                continue;

            const int length = ASN1_STRING_length(san->d.iPAddress);
            try
            {
                Poco::Net::IPAddress ip(data, static_cast<poco_socklen_t>(length));
                has_supported_san = true;
                if (re2::RE2::FullMatch(ip.toString(), pattern))
                    return true;
            }
            catch (...)
            {
            }
        }
    }

    if (!has_supported_san)
        return std::nullopt;

    return false;
}

bool matchClientCertificateCommonName(X509 * certificate, const re2::RE2 & pattern)
{
    if (!certificate)
        return false;

    X509_NAME * subject = X509_get_subject_name(certificate);
    if (!subject)
        return false;

    std::array<char, 256> buffer{};
    int length = X509_NAME_get_text_by_NID(subject, NID_commonName, buffer.data(), static_cast<int>(buffer.size()));
    if (length > 0)
        return re2::RE2::FullMatch(re2::StringPiece(buffer.data(), length), pattern);
    return false;
}

bool matchClientCertificateIdentity(const SyslogInputConfigPtr & config, const Poco::Net::X509Certificate & certificate)
{
    if (!config->tls_client_common_name_pattern)
        return true;

    const auto & pattern = *config->tls_client_common_name_pattern;

    X509 * raw_cert = const_cast<X509 *>(certificate.certificate());
    if (auto san_match = matchClientCertificateSubjectAltNames(raw_cert, pattern))
        return *san_match;

    return matchClientCertificateCommonName(raw_cert, pattern);
}

}
#endif

SyslogTCPHandler::SyslogTCPHandler(
    IServer & server_,
    TCPServer & tcp_server_,
    const Poco::Net::StreamSocket & socket_,
    SyslogInputConfigPtr config_,
    std::shared_ptr<SyslogHandler> handler_)
    : Poco::Net::TCPServerConnection(socket_)
    , server(server_)
    , tcp_server(tcp_server_)
    , config(std::move(config_))
    , handler(std::move(handler_))
    , metric_increment(CurrentMetrics::SyslogTCPConnection)
    , log(&Poco::Logger::get("SyslogTCPHandler"))
{
    chassert(handler);
    /// Extract source IP and port from socket
    try
    {
        auto peer_addr = socket().peerAddress();
        source_ip = peer_addr.host().toString();
        source_port = peer_addr.port();
    }
    catch (...)
    {
        source_ip = "unknown";
        source_port = 0;
    }
}

SyslogTCPHandler::~SyslogTCPHandler()
{
    try
    {
        if (in)
            in.reset();
    }
    catch (...)
    {
        /// Ignore exceptions during cleanup
    }
}

void SyslogTCPHandler::run()
{
    setThreadName("SyslogTCPHndlr");

    LOG_INFO(log, "Syslog TCP connection from {}:{}", source_ip, source_port);

    /// Check IP allow/deny lists before processing any messages
    if (!handler->isIPAllowed(source_ip) || handler->isIPDenied(source_ip))
    {
        LOG_WARNING(log, "Syslog TCP connection rejected by IP policy: {}:{}", source_ip, source_port);
        return;
    }

    /// Check per-IP connection limit
    if (!handler->tryAcquireConnection(source_ip))
    {
        LOG_WARNING(log, "Syslog TCP connection rejected - per-IP limit exceeded: {}:{}", source_ip, source_port);
        return;
    }

    /// Ensure connection is released when handler exits
    SCOPE_EXIT({ handler->releaseConnection(source_ip); });

    try
    {
        const bool tls_active = !config->tls_cert_file.empty() && !config->tls_key_file.empty();

        /// Configure socket
        socket().setNoDelay(true);

        /// Set receive timeout if configured
        if (config->tcp_idle_timeout > 0)
        {
            Poco::Timespan timeout(config->tcp_idle_timeout, 0);  /// seconds, microseconds
            socket().setReceiveTimeout(timeout);
        }

#if USE_SSL
        if (tls_active)
        {
            auto secure_socket = std::make_unique<Poco::Net::SecureStreamSocket>(socket());
            /// If a TCP idle timeout is configured, socket() already has it.
            /// Save and restore it, because we only want a short timeout for handshake.
            const auto prev_receive_timeout = secure_socket->getReceiveTimeout();
            const auto prev_send_timeout = secure_socket->getSendTimeout();

            if (config->tls_handshake_timeout_ms > 0)
            {
                Poco::Timespan hs_timeout(
                    static_cast<long>(config->tls_handshake_timeout_ms / 1000),
                    static_cast<long>((config->tls_handshake_timeout_ms % 1000) * 1000));
                secure_socket->setReceiveTimeout(hs_timeout);
                secure_socket->setSendTimeout(hs_timeout);
            }
            try
            {
                secure_socket->completeHandshake();
            }
            catch (const Poco::Exception & e)
            {
                LOG_WARNING(log, "TLS handshake failed for syslog TCP connection from {}:{}: {}", source_ip, source_port, e.displayText());
                return;
            }
            secure_socket->setReceiveTimeout(prev_receive_timeout);
            secure_socket->setSendTimeout(prev_send_timeout);

            if (config->tls_require_client_auth)
            {
                if (!secure_socket->havePeerCertificate())
                {
                    LOG_WARNING(log, "Syslog TLS connection rejected: client certificate required for {}:{}", source_ip, source_port);
                    return;
                }

                try
                {
                    auto peer_cert = secure_socket->peerCertificate();
                    if (config->tls_client_common_name_pattern && !matchClientCertificateIdentity(config, peer_cert))
                    {
                        LOG_WARNING(
                            log,
                            "Syslog TLS connection rejected: client certificate identity does not match regex for {}:{}",
                            source_ip,
                            source_port);
                        return;
                    }
                }
                catch (const Poco::Exception & e)
                {
                    LOG_WARNING(
                        log,
                        "Failed to validate client certificate for syslog TLS connection from {}:{}: {}",
                        source_ip,
                        source_port,
                        e.displayText());
                    return;
                }
            }

            tls_socket = std::move(secure_socket);
        }
#else
        (void)tls_active;
#endif

#if USE_SSL
        Poco::Net::StreamSocket & active_socket = tls_socket ? static_cast<Poco::Net::StreamSocket &>(*tls_socket) : socket();
#else
        Poco::Net::StreamSocket & active_socket = socket();
#endif
        in = std::make_shared<ReadBufferFromPocoSocket>(active_socket, config->read_buffer_size);

        /// Default poll interval (1 second)
        constexpr UInt64 default_poll_interval_us = 1000000;
        UInt64 timeout_us = config->tcp_idle_timeout > 0
            ? std::min<UInt64>(default_poll_interval_us, config->tcp_idle_timeout * 1000000ULL)
            : default_poll_interval_us;

        Stopwatch idle_time;
        Stopwatch connection_time; /// Track total connection lifespan

        /// Main message processing loop
        while (tcp_server.isOpen() && !server.isCancelled())
        {
            /// Check max connection lifespan (prevents TCP pinning)
            if (config->tcp_max_lifespan > 0 && static_cast<UInt64>(connection_time.elapsedSeconds()) > config->tcp_max_lifespan)
            {
                LOG_INFO(
                    log,
                    "Closing syslog TCP connection from {}:{} - max lifespan reached ({} seconds)",
                    source_ip,
                    source_port,
                    connection_time.elapsedSeconds());
                break;
            }

            /// Poll for data with timeout
            bool has_data = static_cast<ReadBufferFromPocoSocket &>(*in).poll(timeout_us);

            if (!has_data)
            {
                /// Check idle timeout
                if (config->tcp_idle_timeout > 0 &&
                    static_cast<UInt64>(idle_time.elapsedSeconds()) > config->tcp_idle_timeout)
                {
                    LOG_DEBUG(log, "Closing idle syslog TCP connection from {}:{} after {} seconds",
                             source_ip, source_port, idle_time.elapsedSeconds());
                    break;
                }
                continue;
            }

            /// Reset idle timer when we receive data
            idle_time.restart();

            /// Check for EOF (client disconnected)
            if (in->eof())
            {
                LOG_DEBUG(log, "Syslog TCP client disconnected: {}:{}", source_ip, source_port);
                break;
            }

            /// Process available messages
            handler->handleTCP(*in, source_ip, source_port);
        }
    }
    catch (const Poco::TimeoutException &)
    {
        LOG_DEBUG(log, "Syslog TCP connection timeout from {}:{}", source_ip, source_port);
    }
    catch (const Poco::Net::NetException & e)
    {
        LOG_DEBUG(log, "Syslog TCP network error from {}:{}: {}", source_ip, source_port, e.displayText());
    }
    catch (const Exception & e)
    {
        LOG_WARNING(log, "Syslog TCP handler error from {}:{}: {}", source_ip, source_port, e.displayText());
    }
    catch (...)
    {
        LOG_WARNING(log, "Syslog TCP handler unknown error from {}:{}", source_ip, source_port);
    }

    LOG_INFO(log, "Syslog TCP connection closed: {}:{}", source_ip, source_port);
}

}
