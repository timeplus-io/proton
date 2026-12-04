#include <ExternalProtocols/Splunk/EventBreaker.h>
#include <ExternalProtocols/Splunk/EventSink.h>
#include <ExternalProtocols/Splunk/S2SHandlerV4.h>

#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <Interpreters/Session.h>
#include <Server/SplunkS2STCPHandler.h>
#include <Server/TCPServer.h>
#include <base/scope_guard.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <Cluster/Base/Concurrent/BlockingQueue.h>

namespace DB
{

namespace ErrorCodes
{
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int CANNOT_READ_ALL_DATA;
}

SplunkS2STCPHandler::SplunkS2STCPHandler(
    IServer & server_, TCPServer & tcp_server_, const Poco::Net::StreamSocket & socket_, SPLK::S2SV4InputConfigPtr config_)
    : Poco::Net::TCPServerConnection(socket_), server(server_), tcp_server(tcp_server_), config(std::move(config_))
{
}

SplunkS2STCPHandler::~SplunkS2STCPHandler()
{
    try
    {
        if (out)
            out->finalize();
    }
    catch (...)
    {
    }
}

void SplunkS2STCPHandler::run()
{
    setThreadName("SplkS2SHandler");
    ThreadStatus thread_status;

    socket().setNoDelay(true);

    in = std::make_shared<ReadBufferFromPocoSocket>(socket(), config->receive_buffer_size);
    out = std::make_shared<WriteBufferFromPocoSocket>(socket());

    session = std::make_shared<Session>(server.context(), ClientInfo::Interface::TCP);
    SCOPE_EXIT({ session.reset(); });

    /// Build the S2S processing pipeline
    /// S2SHandler (protocol parsing) -> EventBreaker -> EventSink or
    /// S2SHandler (protocol parsing) -> EventSink
    auto broken_events_q = std::make_shared<cluster::BlockingQueue<SPLK::Events>>(1000);
    auto unbroken_events_q = std::make_shared<cluster::BlockingQueue<SPLK::EventPtr>>(1000);

    /// The pipe order defined here is important because it relates to the teardown sequence
    SPLK::EventSink event_sink_pipe{config, broken_events_q, logger};
    SPLK::EventBreaker event_breaker_pipe{config, unbroken_events_q, broken_events_q, logger};
    SPLK::S2SHandlerV4 s2s_handler{config, in, out, unbroken_events_q, broken_events_q, logger};

    UInt64 poll_interval_us = 500 * 1000; /// Half a second

    try
    {
        /// First finish the handshake
        do
        {
            static_cast<ReadBufferFromPocoSocket &>(*in).poll(poll_interval_us);
            try
            {
                if (!in->eof())
                    s2s_handler.handshake();

                break;
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::CANNOT_READ_ALL_DATA)
                    LOG_INFO(logger, "Trying handshake...");
                else
                    throw;
            }
        } while (tcp_server.isOpen() && !server.isCancelled() && !in->eof());

        while (tcp_server.isOpen())
        {
            Stopwatch idle_time;

            while (tcp_server.isOpen() && !server.isCancelled() && !static_cast<ReadBufferFromPocoSocket &>(*in).poll(poll_interval_us))
            {
                if (idle_time.elapsedSeconds() > config->idle_connection_timeout)
                {
                    LOG_INFO(logger, "Closing idle Splunk S2S connection for forwarder: {}", s2s_handler.getForwarder().string());
                    return;
                }
            }

            /// If we need to shut down, or client disconnects.
            if (!tcp_server.isOpen() || server.isCancelled() || in->eof())
            {
                LOG_INFO(logger, "Shutdown Splunk S2S connection, eof={}", in->eof());
                break;
            }

            s2s_handler.handle();
        }
    }
    catch (...)
    {
        tryLogCurrentException(logger, "Failed to handle Splunk S2S stream");
    }
}

}
