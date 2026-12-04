#include <Server/ElasticHTTPHandler.h>

#include <Core/Block.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Formats/FormatSettings.h>
#include <IO/CompressionMethod.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/Session.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/IServer.h>
#include <Storages/ExternalStream/Elastic/ElasticHTTP.h>
#include <Storages/ExternalStream/ExternalStreamTypes.h>
#include <Storages/IStorage.h>
#include <base/UUID.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/URI.h>

#include <memory>
#include <sstream>
#include <fmt/ranges.h>

namespace DB
{
namespace
{

ASTPtr makeInsertAST(const StorageID & storage_id, const std::vector<String> & column_names)
{
    auto insert = std::make_unique<ASTInsertQuery>();
    insert->table_id = storage_id;
    insert->columns = std::make_shared<ASTExpressionList>(',');
    for (const auto & col : column_names)
        insert->columns->children.push_back(std::make_shared<ASTIdentifier>(col));
    return ASTPtr(insert.release());
}

Block makeStringBlock(const std::vector<String> & column_names)
{
    ColumnsWithTypeAndName cols;
    auto string_type = std::make_shared<DataTypeString>();
    for (const auto & name : column_names)
        cols.emplace_back(nullptr, string_type, name);
    return Block(cols);
}

void pushBlock(Block block, const ASTPtr & insert_ast, const ContextPtr & context)
{
    if (block.rows() == 0)
        return;

    InterpreterInsertQuery interpreter(insert_ast, context);
    BlockIO io = interpreter.execute();

    PushingPipelineExecutor executor(io.pipeline);
    executor.start();
    executor.push(std::move(block));
    executor.finish();
}

}

ElasticHTTPHandler::ElasticHTTPHandler(IServer & server_, std::optional<std::string> default_index_from_path_)
    : server(static_cast<ExternalStream::ElasticHTTP &>(server_))
    , default_index_from_path(std::move(default_index_from_path_))
    , logger(getLogger("ElasticHTTPHandler"))
{
    const auto & storage_id = server.getTargetStorageID();
    insert_ast = makeInsertAST(storage_id, {"_index", "_id", "_raw"});
    insert_ast_without_id = makeInsertAST(storage_id, {"_index", "_raw"});
}

ElasticHTTPHandler::~ElasticHTTPHandler() = default;

/// Request format:
/// Case-1: POST|PUT /_bulk
/// { "index" : { "_index" : "test", "_id" : "2" } }
/// { "field1" : "value3", "field2" : "value4" }
///
/// Case-2: POST|PUT /{index}/_bulk
/// { "index" : {} }
/// { "field1" : "value1", "field2" : "value2" }
///
/// Response format:
/// - Success:
///    {"took": 30, "errors": false, "items": [ {"index": {"status": 200}}] }
/// - Failure:
///    {"took": 30, "errors": true, "items": [ {"index": {"status": 500, "error": {"type":"illegal_argument_exception", "reason":"Unsupported bulk action 'update'"} }}] }
void ElasticHTTPHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    Stopwatch watch;
    try
    {
        setThreadName("ElasticHandler");
        ThreadStatus thread_status;

        session = std::make_unique<Session>(server.context(), ClientInfo::Interface::HTTP);
        SCOPE_EXIT({ session.reset(); });

        response.set("X-Elastic-Product", "Elasticsearch");
        response.setContentType("application/json; charset=UTF-8");

        if (request.getMethod() != HTTPRequest::HTTP_POST && request.getMethod() != HTTPRequest::HTTP_PUT)
        {
            LOG_ERROR(logger, "Unsupported HTTP method: {}", request.getMethod());
            sendResponse(
                response,
                HTTPStatus::HTTP_METHOD_NOT_ALLOWED,
                "{\"took\": 0, \"errors\": true, \"items\": [], \"error_message\": \"Only POST and PUT methods are allowed\"}");
            return;
        }

        // Handle content compression
        auto content_encoding = request.get("Content-Encoding", "");
        auto wrapped_buffer = wrapReadBufferWithCompressionMethod(
            wrapReadBufferReference(request.getStream()), chooseCompressionMethod({}, content_encoding));

        auto [errors, items_resp] = processBulk(*wrapped_buffer);

        sendResponse(
            response,
            HTTPStatus::HTTP_OK,
            fmt::format(
                "{{\"took\": {}, \"errors\": {}, \"items\": [{}]}}", watch.elapsedMilliseconds(), errors ? "true" : "false", items_resp));
    }
    catch (...)
    {
        auto err_msg = getCurrentExceptionMessage(false);
        sendResponse(
            response,
            HTTPStatus::HTTP_INTERNAL_SERVER_ERROR,
            fmt::format(
                "{{\"took\": {}, \"errors\": true, \"items\": [], \"error_message\": {}}}",
                watch.elapsedMilliseconds(),
                doubleQuoteString(err_msg)));
    }
}

std::pair<bool, std::string> ElasticHTTPHandler::processBulk(ReadBuffer & stream)
{
    /// Bulk format: action line then source line; handle index/create only
    std::string action_line, source_line;
    std::string current_index;
    std::vector<std::string> items_vec;
    bool errors = false;

    auto set_ok = [&](std::string_view action) { items_vec.push_back(fmt::format(R"({{"{}":{{"status":200}}}})", action)); };

    auto set_and_log_error = [&](std::string_view action, std::string_view fmt_str, const auto &... args) {
        auto err_msg = fmt::format(fmt::runtime(fmt_str), args...);
        LOG_ERROR(logger, "Failed to {}: {}", action, err_msg);
        items_vec.push_back(fmt::format(
            R"({{"{}":{{"status":500,"error":{{"type":"illegal_argument_exception", "reason":{}}}}}}})",
            action,
            doubleQuoteString(err_msg)));
        errors = true;
    };

    Block with_id_block = makeStringBlock({"_index", "_id", "_raw"});
    MutableColumns with_id_cols = with_id_block.mutateColumns();

    Block without_id_block = makeStringBlock({"_index", "_raw"});
    MutableColumns without_id_cols = without_id_block.mutateColumns();

    Poco::JSON::Parser parser;
    while (!stream.eof())
    {
        action_line.clear();
        source_line.clear();

        readStringUntilNewlineInto(action_line, stream);
        if (!stream.eof())
            assertChar('\n', stream);

        if (action_line.empty())
            continue;

        auto action_line_obj = parser.parse(action_line).extract<Poco::JSON::Object::Ptr>();
        if (action_line_obj->size() == 0)
            continue;

        const auto & [action_type, action_info] = *action_line_obj->begin();
        if (action_type == "index" || action_type == "create")
        {
            readStringUntilNewlineInto(source_line, stream);
            if (source_line.empty())
            {
                set_and_log_error(action_type, "Missing source line for bulk action: {}", action_line);
                continue;
            }

            auto action_info_obj = action_info.extract<Poco::JSON::Object::Ptr>();
            current_index = action_info_obj->optValue<std::string>("_index", default_index_from_path.value_or(""));

            std::optional<std::string> current_id;
            if (action_info_obj->has("_id"))
                current_id = action_info_obj->getValue<std::string>("_id");
            else if (!server.hasDefaultID())
                current_id = toString(UUIDHelpers::generateV4());

            if (current_id.has_value())
            {
                with_id_cols[0]->insert(current_index);
                with_id_cols[1]->insert(*current_id);
                with_id_cols[2]->insert(source_line);
                set_ok(action_type);
            }
            else
            {
                without_id_cols[0]->insert(current_index);
                without_id_cols[1]->insert(source_line);
                set_ok(action_type);
            }
        }
        else if (action_type == "update")
        {
            readStringUntilNewlineInto(source_line, stream);
            set_and_log_error(action_type, "Unsupported bulk action 'update'");
            continue;
        }
        else if (action_type == "delete")
        {
            set_and_log_error(action_type, "Unsupported bulk action 'delete'");
            continue;
        }
        else
        {
            set_and_log_error(action_type, "Unknown bulk action: {}", action_line);
            continue;
        }
    }

    auto context = session->makeQueryContext();
    CurrentThread::QueryScope query_scope{context};

    with_id_block.setColumns(std::move(with_id_cols));
    pushBlock(std::move(with_id_block), insert_ast, context);

    without_id_block.setColumns(std::move(without_id_cols));
    pushBlock(std::move(without_id_block), insert_ast_without_id, context);

    return {errors, fmt::format("{}", fmt::join(items_vec, ","))};
}

void ElasticHTTPHandler::sendResponse(HTTPServerResponse & response, HTTPStatus status, const std::string & body)
{
    response.setStatusAndReason(status);
    response.setContentLength(body.size());
    auto & ostr = *response.send();
    ostr.write(body.data(), body.size());
}

}
