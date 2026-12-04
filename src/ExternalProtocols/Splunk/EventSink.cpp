#include <ExternalProtocols/Splunk/EventSink.h>

#include <Bootstrap/Globals.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Storages/IStorage.h>
#include <Common/timeScale.h>

namespace CurrentMetrics
{
extern const Metric LocalThread;
extern const Metric LocalThreadActive;
}

namespace DB
{

namespace ErrorCodes
{
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int CANNOT_READ_ALL_DATA;
}

namespace SPLK
{

EventSink::EventSink(SPLK::S2SV4InputConfigPtr config_, cluster::BlockingQueuePtr<Events> broken_events_q_, LoggerPtr logger_)
    : config(std::move(config_))
    , broken_events_q(std::move(broken_events_q_))
    , sink_worker(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, 1)
    , logger(std::move(logger_))
{
    insert_context = Context::createCopy(Globals::getGlobalContext().getGlobalContext());
    insert_context->makeQueryContext();

    /// insert_context->setSetting("enable_light_ingest", false);

    StorageID sink_stream(config->target_stream_db, config->target_stream);
    auto target_storage = DatabaseCatalog::instance().getTable(sink_stream, insert_context);
    auto sample_block = target_storage->getInMemoryMetadataPtr()->getSampleBlockNonMaterialized(/*skip_tp_sn=*/true);

    /// Please note that, we rely on the column name order in splk_columns
    /// _raw => 0
    /// _index => 1
    /// host => 2
    /// source => 3
    /// sourcetype => 4
    /// fields => 5
    /// _tp_time => 6
    std::vector<std::string> splk_columns{"_raw", "_index", "host", "source", "sourcetype", "fields", ProtonConsts::RESERVED_EVENT_TIME};

    std::unique_ptr<ASTInsertQuery> insert = std::make_unique<ASTInsertQuery>();
    insert->columns = std::make_shared<ASTExpressionList>(',');

    header.reserve(splk_columns.size());
    splk_column_positions.reserve(splk_columns.size());

    for (const auto & splk_column : splk_columns)
    {
        if (auto * col = sample_block.findByName(splk_column); col)
        {
            splk_column_positions.push_back(static_cast<int>(header.columns()));
            header.insert(std::move(*col));

            insert->columns->children.push_back(std::make_shared<ASTIdentifier>(splk_column));
        }
        else
        {
            splk_column_positions.push_back(-1);
        }
    }

    if (splk_column_positions.empty())
        throw Exception(
            ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
            "There are no columns in target stream {} to hold Splunk S2S data",
            sink_stream.getFullTableName());

    sink_stream.uuid = target_storage->getStorageID().uuid;
    insert->table_id = sink_stream;
    insert_query.reset(insert.release());

    sink_worker.scheduleOrThrowOnError([this] { sinkEvents(); });
}

EventSink::~EventSink()
{
    shutdown();
}

void EventSink::shutdown()
{
    if (is_shutdown.test_and_set())
        return;

    sink_worker.wait();
}

void EventSink::sinkEvents()
{
    while (!is_shutdown.test(std::memory_order_relaxed))
    {
        auto maybe_events = broken_events_q->take(/*timeout_ms=*/500);
        if (maybe_events)
            doSinkEvents(std::move(maybe_events.value()));
    }
}

void EventSink::doSinkEvents(SPLK::Events events)
{
    try
    {
        auto block = prepareBlock(events);

        InterpreterInsertQuery interpreter(insert_query, insert_context);
        BlockIO io = interpreter.execute();

        PushingPipelineExecutor executor(io.pipeline);

        executor.start();
        executor.push(block);
        executor.finish();
    }
    catch (const Exception & e)
    {
        tryLogCurrentException(logger, e.displayText());
    }
}

Block EventSink::prepareBlock(const SPLK::Events & events) const
{
    Block block = header.cloneEmpty();
    auto columns = block.mutateColumns();

    for (const auto & event : events)
    {
        if (event->_raw.empty() && (event->fields.empty() || splk_column_positions[fields_idx] < 0))
            continue;

        if (splk_column_positions[raw_idx] >= 0)
            columns[splk_column_positions[raw_idx]]->insert(event->_raw);

        if (splk_column_positions[index_idx] >= 0)
            columns[splk_column_positions[index_idx]]->insert(event->index);

        if (splk_column_positions[host_idx] >= 0)
            columns[splk_column_positions[host_idx]]->insert(event->host);

        if (splk_column_positions[source_idx] >= 0)
            columns[splk_column_positions[source_idx]]->insert(event->source);

        if (splk_column_positions[sourcetype_idx] >= 0)
            columns[splk_column_positions[sourcetype_idx]]->insert(event->sourcetype);

        if (splk_column_positions[fields_idx] >= 0)
        {
            DB::Map m;
            m.reserve(event->fields.size());

            for (auto & [k, v] : event->fields)
            {
                DB::Tuple kv;
                kv.reserve(2);
                kv.push_back(std::move(k));
                kv.push_back(std::move(v.front()));

                m.push_back(std::move(kv));
            }

            columns[splk_column_positions[fields_idx]]->insert(m);
        }

        if (splk_column_positions[time_idx] >= 0)
            /// FIXME, honor scale
            columns[splk_column_positions[time_idx]]->insert(
                event->_time > 0 ? DecimalField{DateTime64{static_cast<Int64>(event->_time * 1000)}, 3} : nowSubsecond(3));
    }

    block.setColumns(std::move(columns));
    return block;
}

}

}
