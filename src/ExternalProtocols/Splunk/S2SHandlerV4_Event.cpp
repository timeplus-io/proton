#include <ExternalProtocols/Splunk/BreakEvent.h>
#include <ExternalProtocols/Splunk/MetaEvent.h>
#include <ExternalProtocols/Splunk/ReadUtils.h>
#include <ExternalProtocols/Splunk/S2SCommon.h>
#include <ExternalProtocols/Splunk/S2SHandlerV4.h>

#include <base/scope_guard.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
extern const int UNEXPECTED_PACKET_FROM_CLIENT;
extern const int UNKNOWN_TYPE;
}

namespace SPLK
{

namespace
{
const uint32_t RAW_FLAG = 1;
const uint32_t SOURCE_METADATA_FLAG = 2;
const uint32_t EVENT_ID_FLAG = 4;
const uint32_t TIME_FLAG = 8;
const uint32_t BROKEN_FLAG = 64;
const uint32_t LAST_EVENT_FLAG = 512;
const uint32_t DOUBLES_FLAG = 65536;

const uint32_t KEEP_TOP_CTRL = 1;
const uint32_t KEEP_CTRL = 2;
const uint32_t DROP_CTRL = 4;

std::string_view METRIC_NAME{"metric_name:"};

std::vector<std::string_view> PREDEFINED_KVS
    = {"_subsecond", "date_second", "date_minute", "date_hour",    "date_year",  "date_month", "date_mday", "date_wday", "date_zone",
       "sunday",     "monday",      "tuesday",     "wednesday",    "thursday",   "friday",     "saturday",  "january",   "february",
       "march",      "april",       "may",         "june",         "july",       "august",     "september", "october",   "november",
       "december",   "local",       "punct",       "timestartpos", "timeendpos", "_indextime", "-60",       "-120",      "-180",
       "-240",       "-300",        "-360",        "-420",         "-480",       "-540",       "-600",      "-660",      "meta",
       "truncated",  "timestamp",   "invalid",     "none",         "eet",        "elt",        "ert",       "iet",       "ilt",
       "usz",        "nev",         "nh",          "ns",           "nst",        "nstr",       "null",      "false",     "true"};
}

/// High Level Layout
/// [opcode] [base128-encoded-channel] [flags] [...optional meta fields...]
/// [based128-encoded-number-of-fields]
/// [field-name-type][field-name][field-value-type][field-value]
/// [field-name-type][field-name][field-value-type][field-value]
/// ...
EventPtr S2SHandlerV4::readEvent(ReadBuffer & in) const
{
    auto channel_id = readLEB128(in);
    auto channel_it = channels.find(channel_id);
    if (channel_it == channels.end())
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Unknown channel=0x{:0x} from forwarder={}", channel_id, forwarder.name);

    auto channel = *channel_it->second;

    auto event = std::make_shared<Event>();
    event->meta_fields.channel = channel_id;

    auto flags = readLEB128(in);
    event->meta_fields.flags = flags;

    if (flags & SOURCE_METADATA_FLAG)
    {
        readLEB128(in);
        readLEB128(in);

        event->meta_fields.broken_event_count = readLEB128(in);
    }

    if (flags & EVENT_ID_FLAG)
        event->meta_fields.event_id = readLEB128(in);

    if (flags & TIME_FLAG)
        event->_time = static_cast<double>(readLEB128(in));

    event->meta_fields.is_broken = flags & BROKEN_FLAG;

    bool extract_metrics = config->extract_metrics && event->meta_fields.is_broken && (flags & DOUBLES_FLAG);
    bool collect_breaker_fields = !event->meta_fields.is_broken || config->extract_metrics;

    std::unordered_set<std::string> metric_name_exprs;
    std::vector<std::string> metric_values;

    std::vector<MetaEvent> meta_events;
    std::vector<MetricMetaEvent> metric_meta_events;

    auto num_fields = readLEB128(in);
    for (UInt32 i = 0; i < num_fields; ++i)
    {
        auto field_type_category = readLEB128(in);
        field_type_category &= static_cast<UInt32>(0xffffffbf);

        UInt32 ctrl_flag = KEEP_TOP_CTRL;

        bool is_metric = false;
        UInt32 field_name_length = 0;
        std::string field_name;

        /// field name
        auto field_name_type_category = field_type_category & 3;
        switch (field_name_type_category)
        {
            case 0:
            {
                field_name_length = readLEB128(in);
                checkFieldNameSize(field_name_length, forwarder);

                ensureEnoughAvailableData(field_name_length, in, forwarder, true);
                auto field_type_mask = field_name_length > 4 ? readBinaryBigEndianUInt32(in.position()) : 0;
                auto field_type_masked = readBinaryBigEndianUInt32(in.position() + (field_name_length > 4 ? field_name_length - 4 : 0));

                auto field_name_type = field_type_mask ^ field_type_masked;
                switch (field_name_type)
                {
                    case 84543253:
                    {
                        field_name = "host";
                        break;
                    }
                    case 824770572:
                    {
                        field_name = "index";
                        break;
                    }
                    case 941037316:
                    {
                        field_name = "source";
                        break;
                    }
                    case 958137348:
                    {
                        field_name = "sourcetype";
                        break;
                    }
                    default:
                    {
                        if (config->drop_control_fields)
                        {
                            ctrl_flag = DROP_CTRL;
                            break;
                        }

                        ctrl_flag = KEEP_CTRL;
                        switch (field_name_type)
                        {
                            case 756026645:
                                [[fallthrough]];
                            case 1007419656:
                                [[fallthrough]];
                            case 253104919:
                                [[fallthrough]];
                            case 739246348:
                                [[fallthrough]];
                            case 1600680046:
                                [[fallthrough]];
                            case 1601070692:
                                [[fallthrough]];
                            case 789648668:
                                [[fallthrough]];
                            case 723393801:
                                ctrl_flag = DROP_CTRL;
                                break;
                            case 805833227:
                                field_name = "_cooked";
                                break;
                            case 940710925:
                                field_name = "_guid";
                                break;
                            case 906431235:
                                field_name = "_ingLatChained";
                                break;
                            case 805634325:
                                field_name = "_ingLatColor";
                                break;
                            case 387715586:
                                field_name = "_savedHost";
                                break;
                            case 253498114:
                                field_name = "_savedPort";
                                break;
                            case 806555431:
                                field_name = "crcSalt";
                                break;
                            case 454563081:
                                field_name = "interval";
                                break;
                            default:
                            {
                                field_name = std::string_view{in.position(), field_name_length};
                                break;
                            }
                        }
                    }
                }

                in.ignore(field_name_length);

                break;
            }
            case 1:
            {
                /// Header index in channel
                auto header_index = readLEB128(in);
                if (header_index < channel->headers.size())
                    field_name = channel->headers[header_index];
                break;
            }
            case 2:
            {
                /// Predefined key
                auto predefined_key_index = readLEB128(in);
                if (PREDEFINED_KVS.size() > predefined_key_index)
                    field_name = PREDEFINED_KVS[predefined_key_index];

                break;
            }
            case 3:
            {
                /// Metrics
                field_name_length = readLEB128(in);
                checkFieldNameSize(field_name_length, forwarder);
                field_name.resize(field_name_length);
                in.readStrict(field_name.data(), field_name_length);

                if (config->extract_metrics && field_name.starts_with(METRIC_NAME))
                {
                    is_metric = true;
                    field_name = field_name.substr(METRIC_NAME.length());

                    /// Wrap field_name with single quotes like fmt::format('{}', field_name)
                    if (!metric_name_exprs.contains(field_name))
                    {
                        metric_name_exprs.insert(field_name);
                        metric_values.push_back(field_name);
                    }
                }
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::UNKNOWN_TYPE, "Unknown field name type : 0x{:x}", field_name_type_category);
            }
        }

        /// field value
        auto field_value_type_category = (field_type_category >> 2) & 15;

        UInt32 field_value_length = 0;

        /// FIXME uint32 value
        /// std::optional<UInt32> field_value_uint32;
        std::optional<std::string> field_value_string;

        switch (field_value_type_category)
        {
            case 0:
                [[fallthrough]];
            case 10:
            {
                /// field_value_uint32 = readLEB128(*in);
                field_value_string.emplace(fmt::format("{}", readLEB128(in)));
                break;
            }
            case 1:
            {
                /// ctrl message
                field_value_length = readLEB128(in);
                checkFieldValueSize(field_name_length, forwarder);

                if (ctrl_flag & 3)
                {
                    field_value_string.emplace();
                    field_value_string->resize(field_value_length);
                    in.readStrict(field_value_string->data(), field_value_length);
                }
                else
                {
                    in.ignore(field_value_length);
                }

                break;
            }
            case 2:
            {
                /// Predefined key
                auto predefined_key_index = readLEB128(in);
                if (PREDEFINED_KVS.size() > predefined_key_index)
                    field_value_string = PREDEFINED_KVS[predefined_key_index];

                break;
            }
            case 3:
                [[fallthrough]];
            case 4:
                [[fallthrough]];
            case 5:
                [[fallthrough]];
            case 6:
                [[fallthrough]];
            case 7:
                [[fallthrough]];
            case 8:
                [[fallthrough]];
            case 9:
            {
                auto raw_offset = readLEB128(in);
                checkFieldValueSize(raw_offset, forwarder);
                auto length = readLEB128(in);
                checkFieldValueSize(length, forwarder);
                meta_events.emplace_back(field_name, raw_offset, length, ctrl_flag);
                break;
            }
            case 12:
            {
                /// Metric
                auto offset = readLEB128(in);

                bool is_integer = (field_type_category >> 6) == 0;
                if (is_integer)
                {
                    metric_meta_events.emplace_back(field_name, "int", offset, ctrl_flag, /*precision=*/0, /*scale=*/0, is_metric);
                }
                else
                {
                    auto precision = readLEB128(in);
                    auto scale = readLEB128(in);
                    metric_meta_events.emplace_back(field_name, "float", offset, ctrl_flag, precision, scale, is_metric);
                }

                break;
            }
            default:
            {
                throw Exception(ErrorCodes::UNKNOWN_TYPE, "Unknown field value type=0x{:x}", field_value_type_category);
            }
        }

        if ((ctrl_flag & 0x3) && field_value_string)
        {
            if (ctrl_flag & KEEP_TOP_CTRL)
            {
                auto field_iter = event->fields.find(field_name);
                if (field_iter != event->fields.end())
                {
                    if (!is_metric)
                        field_iter->second.push_back(std::move(field_value_string.value()));
                }
                else
                {
                    event->fields.emplace(field_name, std::vector{std::move(field_value_string.value())});
                }

                if (collect_breaker_fields && ((!is_metric && field_name_type_category == 3) || field_name_type_category == 1))
                    event->meta_fields.breaker_fields.push_back(field_name);
            }
            else
            {
                event->ctrl_fields.emplace_back(field_name, std::move(field_value_string.value()));
            }
        }
    }

    /// Revise meta fields
    if (auto iter = event->fields.find("index"); iter != event->fields.end())
    {
        event->index.swap(iter->second.front());
        event->fields.erase(iter);
    }

    if (auto iter = event->fields.find("source"); iter != event->fields.end())
    {
        event->source.swap(iter->second.front());
        event->fields.erase(iter);
    }
    else
    {
        event->source = channel->source;
    }

    if (auto iter = event->fields.find("sourcetype"); iter != event->fields.end())
    {
        event->sourcetype.swap(iter->second.front());
        event->fields.erase(iter);
    }
    else
    {
        event->sourcetype = channel->sourcetype;
    }

    if (auto iter = event->fields.find("host"); iter != event->fields.end())
    {
        event->host.swap(iter->second.front());
        event->fields.erase(iter);
    }
    else
    {
        event->host = channel->host;
    }

    if (flags & DOUBLES_FLAG)
        parseMetrics(in, metric_meta_events, event, /*read_sequentially=*/false);

    if (flags & RAW_FLAG)
    {
        auto raw_length = readLEB128(in);
        checkFieldValueSize(raw_length, forwarder);
        event->_raw.resize(raw_length);
        in.readStrict(event->_raw.data(), raw_length);

        for (auto & meta_event : meta_events)
        {
            chassert(meta_event.raw_offset + meta_event.length < event->_raw.size());

            if (meta_event.flag & KEEP_TOP_CTRL)
            {
                if (extract_metrics)
                    event->meta_fields.breaker_fields.push_back(meta_event.key);

                event->fields.emplace(std::move(meta_event.key), std::vector{event->_raw.substr(meta_event.raw_offset, meta_event.length)});
            }
            else if (meta_event.flag & KEEP_CTRL)
            {
                event->ctrl_fields.emplace_back(std::move(meta_event.key), event->_raw.substr(meta_event.raw_offset, meta_event.length));
            }
        }
    }

    if (auto iter = event->fields.find("_subsecond"); iter != event->fields.end())
    {
        event->_time += decodeSubseconds(static_cast<UInt32>(std::stoul(iter->second.front())));
        event->fields.erase(iter);
    }

    /// FIXME handle metric exprs

    if (flags & LAST_EVENT_FLAG)
        event->meta_fields.last_event = true;

    return event;
}

/// [doubles payload bytes] [double] [double] [double] ... [may have trailing bytes]
/// MetricMetaEvent.offset is an index to the [double] payloads
void S2SHandlerV4::parseMetrics(
    ReadBuffer & in,
    const std::vector<MetricMetaEvent> & metric_meta_events,
    const DB::SPLK::EventPtr & event,
    bool read_sequentially) const
{
    auto doubles_payload_length = readLEB128(in);

    if (doubles_payload_length < metric_meta_events.size() * 8)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Not enough double payload to decode: doubles_payload_length={} metric_meta_events={}",
            doubles_payload_length,
            metric_meta_events.size());

    if (read_sequentially)
        return parseMetricsSequentially(in, metric_meta_events, doubles_payload_length, event);

    if (in.available() < doubles_payload_length)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Not enough data available in read buffer to parse metric double metrics, expected doubles_payload_length={} "
            "available_bytes={}",
            doubles_payload_length,
            in.available());

    SCOPE_EXIT({ in.ignore(doubles_payload_length); });

    const auto * doubles_payload_start_pos = in.position();

    for (const auto & metric_meta_event : metric_meta_events)
    {
        if (metric_meta_event.flag & DROP_CTRL)
            continue;

        if (metric_meta_event.offset + 8 > doubles_payload_length)
            continue;

        auto metric = readDoubleLE(doubles_payload_start_pos + metric_meta_event.offset);
        addMetric(metric_meta_event, metric, event);
    }
}


void S2SHandlerV4::parseMetricsSequentially(
    ReadBuffer & in,
    const std::vector<MetricMetaEvent> & metric_meta_events,
    UInt32 doubles_payload_length,
    const DB::SPLK::EventPtr & event) const
{
    chassert(doubles_payload_length >= metric_meta_events.size() * 8);

    for (const auto & metric_meta_event : metric_meta_events)
    {
        double metric = 0.0;
        DB::readBinaryLittleEndian(metric, in);
        addMetric(metric_meta_event, metric, event);
    }

    in.ignore(doubles_payload_length - metric_meta_events.size() * 8);
}

void S2SHandlerV4::addMetric(const MetricMetaEvent & metric_meta_event, double metric, const EventPtr & event)
{
    /// if (metric_meta_event.type == "float")
    {
        /// Handle precision
        /// metric = std::stod(fmt::format("{:.{}f}", metric, std::min<UInt32>(metric_meta_event.precision, 100)));
    }

    if (metric_meta_event.flag & KEEP_TOP_CTRL)
    {
        if (auto iter = event->fields.find(metric_meta_event.key); iter != event->fields.end())
        {
            if (!metric_meta_event.is_metric)
                iter->second.push_back(fmt::format("{}", metric));
        }
        else
        {
            event->fields.emplace(metric_meta_event.key, std::vector{fmt::format("{}", metric)});
        }
    }
    else
    {
        event->ctrl_fields.emplace_back(metric_meta_event.key, fmt::format("{}", metric));
    }
}

void S2SHandlerV4::bufferEvent(EventPtr event)
{
    auto now_ms = MonotonicMilliseconds::now();
    if (event->meta_fields.is_broken)
    {
        broken_events.events.push_back(std::move(event));
        if (broken_events.first_event_ts == 0)
            broken_events.first_event_ts = now_ms;

        flushBufferedEvents(/*force=*/false);
    }
    else if (!event->_raw.empty())
    {
        auto added = unbroken_events_q->add(std::move(event), /*timeout_ms=*/10'000);
        if (!added)
            LOG_ERROR(logger, "Unbroken events queue is full");
    }
}

}

}
