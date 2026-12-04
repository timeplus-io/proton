#include <Server/SplunkHECHandler.h>


#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <Formats/FormatSettings.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/Session.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/IServer.h>
#include <Storages/ExternalStream/ExternalStreamTypes.h>
#include <Storages/ExternalStream/Splunk/SplunkHEC.h>
#include <Storages/ExternalStream/StorageExternalStream.h>
#include <Storages/IStorage.h>
#include <Common/Exception.h>
#include <Common/ThreadStatus.h>
#include <Common/setThreadName.h>

#include <Poco/JSON/Object.h>

#include <limits>
#include <memory>
#include <ranges>
#include <sstream>
#include <fmt/ranges.h>


namespace DB
{

namespace ErrorCodes
{
extern const int AUTHENTICATION_FAILED;
}

SplunkHECHandler::SplunkHECHandler(IServer & server_, bool is_raw_)
    : server(static_cast<ExternalStream::SplunkHEC &>(server_)), is_raw(is_raw_), default_settings(server.context()->getSettingsRef())
{
}

SplunkHECHandler::~SplunkHECHandler() = default;

void SplunkHECHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    setThreadName("SplkHECHandler");
    ThreadStatus thread_status;

    session = std::make_unique<Session>(server.context(), ClientInfo::Interface::HTTP);
    SCOPE_EXIT({ session.reset(); });

    response.setContentType("application/json; charset=UTF-8");

    if (request.getMethod() != HTTPRequest::HTTP_POST)
    {
        sendResponse(
            response, HTTPStatus::HTTP_METHOD_NOT_ALLOWED, {.text = "The requested URL was not found on this server.", .code = 404});
        return;
    }

    try
    {
        HTMLForm url_params{default_settings, request};
        auto storage = getHECStream(request, url_params);

        /// Handle content compression
        auto content_encoding = request.get("Content-Encoding", "");
        auto wrapped_buffer = wrapReadBufferWithCompressionMethod(
            wrapReadBufferReference(request.getStream()), chooseCompressionMethod({}, content_encoding));

        ingestData(*wrapped_buffer, storage, url_params);
        sendResponse(response, HTTPStatus::HTTP_OK, {.text = "Success", .code = 0});
    }
    catch (const SplunkException & ex)
    {
        sendErrorResponse(response, ex);
    }
    catch (...)
    {
        sendResponse(
            response, HTTPStatus::HTTP_INTERNAL_SERVER_ERROR, {.text = "Unknown error occurred while processing the request.", .code = 8});
    }
}

StoragePtr SplunkHECHandler::getHECStream(const HTTPServerRequest & request, const HTMLForm & params)
{
    String scheme;
    String token = params.get("token", "");

    if (token.empty())
    {
        if (!request.hasCredentials())
            throw SplunkException(HTTPStatus::HTTP_UNAUTHORIZED, "Token is required", 2);

        request.getCredentials(scheme, token);

        /// Token specification can be either Splunk <token> or <token> as Cribl.
        if (token.empty())
            std::swap(scheme, token);

        if (!scheme.empty() && scheme != "Splunk")
            throw SplunkException(HTTPStatus::HTTP_UNAUTHORIZED, "Invalid authorization", 3);
    }

    chassert(!token.empty());
    auto storage = server.getTargetStream(token, session->sessionContext());
    if (!storage)
        throw SplunkException(HTTPStatus::HTTP_FORBIDDEN, "Invalid token", 4);

    return storage;
}

std::vector<std::pair<String, String>> SplunkHECHandler::getDefaultFieldValues(const HTMLForm & url_params)
{
    std::vector<std::pair<String, String>> default_values;
    for (const auto & field : {"host", "source", "sourcetype"})
    {
        if (auto iter = url_params.find(field); iter != url_params.end())
            default_values.emplace_back(field, iter->second);
    }

    if (auto iter = url_params.find("index"); iter != url_params.end())
        default_values.emplace_back("_index", iter->second);

    if (auto iter = url_params.find("time"); iter != url_params.end())
        default_values.emplace_back("_tp_time", iter->second);

    return default_values;
}

void SplunkHECHandler::ingestRawData(ReadBuffer & stream, const StoragePtr & storage, const HTMLForm & url_params)
{
    auto context = session->makeQueryContext();
    CurrentThread::QueryScope query_scope{context};

    const auto & storage_id = storage->getStorageID();
    auto default_values = getDefaultFieldValues(url_params);

    String event_raw;
    readStringUntilEOF(event_raw, stream);

    auto sample_block = storage->getInMemoryMetadataPtr()->getSampleBlockNonMaterialized(/*skip_tp_sn=*/true);

    ColumnsWithTypeAndName columns_with_types;
    std::vector<String> values;

    for (const auto & [col_name, col_value] : default_values)
    {
        if (auto * col = sample_block.findByName(col_name))
        {
            columns_with_types.emplace_back(nullptr, col->type, col->name);
            values.push_back(col_value);
        }
    }

    auto raw_col = sample_block.findByName("_raw");
    if (!raw_col)
        throw SplunkException(HTTPStatus::HTTP_BAD_REQUEST, "Target stream is missing required '_raw' column", 6);
    columns_with_types.emplace_back(nullptr, raw_col->type, raw_col->name);
    values.push_back(std::move(event_raw));

    Block block(columns_with_types);
    MutableColumns columns = block.mutateColumns();
    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (isDateTime64(columns_with_types[i].type))
        {
            const auto & dt64_type = assert_cast<const DataTypeDateTime64 &>(*columns_with_types[i].type);
            UInt32 scale = dt64_type.getScale();

            DateTime64 dt64_value;
            ReadBufferFromString rb(values[i]);
            try
            {
                readDateTime64Text(dt64_value, scale, rb, dt64_type.getTimeZone());
            }
            catch (...)
            {
                throw SplunkException(HTTPStatus::HTTP_BAD_REQUEST, fmt::format("Invalid time value: {}", values[i]), 6);
            }
            if (!rb.eof())
                throw SplunkException(HTTPStatus::HTTP_BAD_REQUEST, fmt::format("Invalid time value: {}", values[i]), 6);

            columns[i]->insert(DecimalField<DateTime64>(dt64_value, scale));
        }
        else
        {
            columns[i]->insert(values[i]);
        }
    }
    block.setColumns(std::move(columns));

    auto insert = std::make_unique<ASTInsertQuery>();
    insert->table_id = storage_id;
    insert->columns = std::make_shared<ASTExpressionList>(',');
    for (size_t i = 0; i < block.columns(); ++i)
        insert->columns->children.push_back(std::make_shared<ASTIdentifier>(block.getByPosition(i).name));

    InterpreterInsertQuery interpreter(ASTPtr(insert.release()), context);
    BlockIO io = interpreter.execute();

    PushingPipelineExecutor executor(io.pipeline);
    executor.start();
    executor.push(std::move(block));
    executor.finish();
}

void SplunkHECHandler::ingestData(ReadBuffer & stream, const StoragePtr & storage, const HTMLForm & url_params)
{
    try
    {
        if (is_raw)
        {
            ingestRawData(stream, storage, url_params);
            return;
        }

        auto context = session->makeQueryContext();
        context->setSetting("input_format_allow_errors_num", std::numeric_limits<UInt64>::max());
        CurrentThread::QueryScope query_scope{context};

        const auto & storage_id = storage->getStorageID();

        String query_settings;
        if (auto default_values = getDefaultFieldValues(url_params); !default_values.empty())
        {
            query_settings = fmt::format(
                "SETTINGS insert_default_values={{{}}}",
                fmt::join(
                    default_values
                        | std::views::transform([](const auto & pair) { return fmt::format("'{}': '{}'", pair.first, pair.second); }),
                    ", "));
        }
        auto query = fmt::format("INSERT INTO {} {} FORMAT SplunkJSONEvent ", storage_id.getFullTableName(), query_settings);

        ReadBufferFromString query_buf(query);
        auto in = std::make_unique<ConcatReadBuffer>(query_buf, stream);

        String dummy_string;
        WriteBufferFromString out(dummy_string);

        executeQuery(*in, out, /*allow_into_outfile=*/false, context, {});
    }
    catch (const Exception & ex)
    {
        if (isParseError(ex.code()))
            throw SplunkException(HTTPStatus::HTTP_BAD_REQUEST, "Invalid data format", 6);

        throw SplunkException(HTTPStatus::HTTP_INTERNAL_SERVER_ERROR, ex.displayText(), 8);
    }
}

void SplunkHECHandler::sendResponse(HTTPServerResponse & response, HTTPStatus status, const ResponseBody & body)
{
    std::stringstream ss;
    Poco::JSON::Object obj{Poco::JSON_PRESERVE_KEY_ORDER};
    obj.set("text", body.text);
    obj.set("code", body.code);
    obj.stringify(ss, 0);

    response.setStatusAndReason(status);
    response.setContentLength(ss.view().size());
    response.send()->write(ss.view());
}

void SplunkHECHandler::sendErrorResponse(HTTPServerResponse & response, const SplunkException & ex)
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

}
