#include <Server/Datadog/DatadogAgentHandler.h>

#include <Bootstrap/Globals.h>
#include <Formats/FormatFactory.h>
#include <IO/HTTPCommon.h>
#include <IO/ZstdInflatingReadBuffer.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/Session.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Storages/ExternalStream/Datadog/DatadogAgent.h>
#include <Storages/IStorage.h>
#include <Common/ThreadStatus.h>
#include <Common/setThreadName.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Logger.h>

#include <sstream>


namespace DB
{

namespace ErrorCodes
{
extern const int NO_SUCH_COLUMN_IN_STREAM;
}

DatadogAgentHandler::DatadogAgentHandler(IServer & server_, LoggerPtr & logger_) : server(static_cast<ExternalStream::DatadogAgent &>(server_)), logger(logger_)
{
    insert_context = Context::createCopy(Globals::getGlobalContext().getGlobalContext());
    insert_context->makeQueryContext();
}

DatadogAgentHandler::~DatadogAgentHandler() = default;

void DatadogAgentHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    setThreadName("DDAHandler");
    ThreadStatus thread_status;

    session = std::make_unique<Session>(server.context(), ClientInfo::Interface::HTTP);
    SCOPE_EXIT({ session.reset(); });

    LOG_DEBUG(logger, "request: {}", request.getURI());
    response.setContentType("application/json; charset=UTF-8");

    if (request.getMethod() != HTTPRequest::HTTP_POST)
    {
        sendResponse(response, HTTPStatus::HTTP_METHOD_NOT_ALLOWED);
        return;
    }

    auto content_encoding = request.get("Content-Encoding", "");
    auto & stream = request.getStream();
    auto input_maybe_compressed
        = wrapReadBufferWithCompressionMethod(wrapReadBufferReference(stream), chooseCompressionMethod({}, content_encoding));

    try
    {
        Block block = parseToBlock(*input_maybe_compressed);
        if (size_t rows = block.rows(); rows > 0)
        {
            InterpreterInsertQuery interpreter(insert_query, insert_context);
            BlockIO io = interpreter.execute();
            PushingPipelineExecutor executor(io.pipeline);
            executor.start();
            executor.push(std::move(block));
            executor.finish();
            LOG_DEBUG(logger, "Ingested {} rows", rows);
        }
        else
        {
            LOG_WARNING(logger, "Invalid request, no data ingested");
        }

        sendResponse(response, HTTPStatus::HTTP_OK);
    }
    catch (const DDAException & ex)
    {
        sendErrorResponse(response, ex);
    }
    catch (...)
    {
        sendErrorResponse(
            response, DDAException{HTTPStatus::HTTP_INTERNAL_SERVER_ERROR, "Unknown error occurred while processing the request.", 8});
    }
}

void DatadogAgentHandler::sendResponse(HTTPServerResponse & response, HTTPStatus status)
{
    std::stringstream ss;
    Poco::JSON::Object obj{Poco::JSON_PRESERVE_KEY_ORDER};
    obj.set("text", "Success");
    obj.set("code", 0);
    obj.stringify(ss, 0);

    response.setStatusAndReason(status);
    response.setContentType("application/json; charset=UTF-8");
    response.setContentLength(ss.view().size());
    response.send()->write(ss.view());
}

void DatadogAgentHandler::sendErrorResponse(HTTPServerResponse & response, const DDAException & ex)
{
    std::stringstream ss;
    Poco::JSON::Object obj{Poco::JSON_PRESERVE_KEY_ORDER};
    obj.set("text", ex.message());
    obj.set("code", ex.code());
    obj.stringify(ss, 0);

    response.setStatusAndReason(ex.httpStatus());
    response.setContentLength(ss.view().size());
    response.send()->write(ss.view());
}

void DatadogAgentHandler::prepareInsertQuery(const StoragePtr & storage, const std::vector<std::string> & columns)
{
    auto sample_block = storage->getInMemoryMetadataPtr()->getSampleBlockNonMaterialized(/*skip_tp_sn=*/true);
    std::unique_ptr<ASTInsertQuery> insert = std::make_unique<ASTInsertQuery>();
    insert->columns = std::make_shared<ASTExpressionList>(',');

    header.reserve(columns.size());
    dda_column_positions.reserve(columns.size());

    for (const auto & dda_column : columns)
    {
        if (auto * col = sample_block.findByName(dda_column); col)
        {
            dda_column_positions.push_back(static_cast<int>(header.columns()));
            header.insert(std::move(*col));
            insert->columns->children.push_back(std::make_shared<ASTIdentifier>(dda_column));
        }
        else
        {
            dda_column_positions.push_back(-1);
        }
    }

    if (dda_column_positions.empty())
        throw Exception(
            ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
            "There are no columns in target stream {} to hold Datadog Process data",
            storage->getStorageID().getFullTableName());

    insert->table_id = storage->getStorageID();
    insert_query.reset(insert.release());
}
}
