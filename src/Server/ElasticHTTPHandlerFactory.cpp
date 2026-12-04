#include <Server/ElasticHTTPHandlerFactory.h>

#include <Server/ElasticHTTPHandler.h>
#include <Server/ElasticSimpleHandler.h>
#include <Server/HTTPHandlerRequestFilter.h>

namespace DB
{

std::unique_ptr<HTTPRequestHandler> ElasticHTTPRequestHandlerFactory::createRequestHandler(const HTTPServerRequest & request)
{
    const auto & uri = request.getURI();
    const auto & end = find_first_symbols<'?'>(uri.data(), uri.data() + uri.size());
    std::string_view endpoint(uri.data(), end - uri.data());

    // Accept /_bulk
    if (endpoint == "/_bulk")
        return std::make_unique<ElasticHTTPHandler>(server, std::nullopt);

    // Accept /{index}/_bulk — extract the index between leading '/' and '/_bulk'
    auto bulk_pos = endpoint.find("/_bulk");
    if (endpoint.front() == '/' && bulk_pos != std::string_view::npos)
    {
        std::string index(endpoint.substr(1, bulk_pos - 1));
        return std::make_unique<ElasticHTTPHandler>(server, std::move(index));
    }

    // Accept minimal compatibility endpoints used by Beats
    /// TODO: more endpoints: _template, _ilm, etc.
    /// Accept root endpoint for health check
    if (endpoint == "/")
    {
        return std::make_unique<ElasticSimpleHandler>(
            server,
            R"({"name":"proton","cluster_name":"timeplus","cluster_uuid":"_na_","version":{"number":"3.0.1","build_flavor":"default","build_type":"tar","build_hash":"","build_date":"","build_snapshot":false,"lucene_version":"8.7.0","minimum_wire_compatibility_version":"6.8.0","minimum_index_compatibility_version":"6.0.0-beta1"},"tagline":"You Know, for Search"})",
            "application/json; charset=UTF-8");
    }

    if (endpoint == "/ping" || endpoint == "/_ping")
        return std::make_unique<ElasticSimpleHandler>(server, "Ok.\n", "text/plain; charset=UTF-8");

    if (endpoint == "/_license")
    {
        return std::make_unique<ElasticSimpleHandler>(
            server, R"({"license":{"status":"active","type":"basic","uid":""}})", "application/json; charset=UTF-8");
    }

    return nullptr;
}

}
