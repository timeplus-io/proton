#include <ExternalProtocols/Splunk/parseTimezone.h>
#include <ExternalProtocols/Splunk/timezone.h>
#include <Common/Exception.h>

#include <charconv>

namespace DB
{

namespace ErrorCodes
{
extern const int UNKNOWN_PACKET_FROM_CLIENT;
extern const int INVALID_INTEGER_STRING;
}

namespace SPLK
{

//### SERIALIZED TIMEZONE FORMAT 1.0        // Header
//Y-28378 NW 4C 4D 54                       // Timezone rule definition section
//Y-25200 YW 50 44 54
//Y-28800 NW 50 53 54
//Y-25200 YW 50 57 54
//Y-25200 YG 50 50 54
//Y-28800 NG 50 53 54
//Y-25200 YW 50 44 54
//Y-28800 NW 50 53 54
//@-5756400 2                                // Transition table
//@9972000 1
//@25693200 2
//@41421600 1
//@57747600 2
//@73476000 1
//@89197200 2
//@104925600 1
//@120646800 2
//@126698400 1
//@954669600 1
//@972810000 2
//@986119200 1
//...
//@1004259600 2
//@1018173600 1
//@1035709200 2
//@1049623200 1
//@1067158800 2
//@1081072800 1
//@1099213200 2
//@1112522400 1
//@1130662800 2
//@1143972000 1
//@1162112400 2
//@1173607200 1
//@1194166800 2
//@1205056800 1
//@2688631200 6
//@2709190800 7
//...
//@2709190800 7
//F                    // Termination
//$
std::vector<TimezoneInfo> parseTimezone(const std::string & tz_packet)
{
    std::string_view tz_prefix = "### SERIALIZED TIMEZONE FORMAT 1.0";
    if (!tz_packet.starts_with(tz_prefix))
        throw Exception(
            ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT,
            "Unknown timezone packet '{}'",
            std::string_view{tz_packet.data(), tz_packet.size() > tz_prefix.size() ? tz_prefix.size() : tz_packet.size()});

    auto tz_info = std::string_view{tz_packet.data() + tz_prefix.size() + 1, tz_packet.size() - tz_prefix.size() - 1};

    size_t offset = 0;
    if (tz_info[offset] == 'C')
    {
        /// Skip bytes between ['C' ... 'Y')
        while (offset < tz_info.size() && tz_info[++offset] != 'Y')
            ;
    }

    auto substr_until = [&](size_t & current_pos, char sentinel) {
        auto pos = tz_info.find_first_of(sentinel, current_pos);
        if (pos != std::string_view::npos)
        {
            auto result = tz_info.substr(current_pos, pos - current_pos);
            current_pos = pos + 1;
            return result;
        }
        else
        {
            auto result = tz_info.substr(current_pos);
            current_pos = tz_info.size();
            return result;
        }
    };

    std::vector<TimezoneInfo> timezones;

    /// Rule section: Fixed offset + Abbreviation + Letters
    /// Y<offset_seconds> <DST flag + mode> <3-byte abbreviation hex>
    /// Y-28378 - UTC offset in seconds (here: −28378 seconds = −07:52:58
    /// NW - Mode code. N* -> No DST, Y* -> DST applies
    /// 4C 4D 54 - ASCII hex for abbreviation (here: 0x4C -> L, 0x4D -> M, 0x54 -> T)
    /// Example
    /// Y-28378 NW 4C 4D 54
    /// Y-25200 YW 50 44 54
    /// Y-28800 NW 50 53 54
    while (offset < tz_info.size() && tz_info[offset] == 'Y')
    {
        ++offset;

        /// [tz offset] [tz type] [tz transition type] [tz abbreviation]
        /// Y-28378 NW 4C 4D 54
        /// Y-25200 YW 50 44 54
        auto tz_offset = substr_until(offset, ' ');
        std::string tz_type = tz_info[offset++] == 'Y' ? "DST" : "Standard";
        std::string tz_transition_type;
        if (tz_info[offset] == 'S')
        {
            tz_transition_type = "Standard";
        }
        else if (tz_info[offset] == 'W')
        {
            tz_transition_type = "Wall";
        }
        else
        {
            tz_transition_type = "UT";
        }

        offset += 2;

        std::string tz_abbr;
        tz_abbr.reserve(3);

        /// 4C 4D 54
        while (tz_info[offset] != 'Y' && tz_info[offset] != '@')
        {
            auto hex_abbr = tz_info.substr(offset, 2);

            int32_t abbr_i = 0;
            auto res = std::from_chars(hex_abbr.data(), hex_abbr.data() + hex_abbr.size(), abbr_i, 16);
            if (res.ec != std::errc())
                throw Exception(ErrorCodes::INVALID_INTEGER_STRING, "Failed to parse timezone 'abbr', '{}'", hex_abbr);

            if (!(abbr_i >= 32 && abbr_i <= 126))
                break;

            tz_abbr += static_cast<char>(abbr_i);

            offset += 3;
        }

        timezones.emplace_back(TimezoneInfo{
            .offset = std::string{tz_offset}, .type = tz_type, .transition_type = tz_transition_type, .abbreviation = std::move(tz_abbr)});
    }

    std::vector<TimezoneInfo> tz_transitions;

    /// Transition sections
    /// Format: @<unix_time> <rule_index>
    /// Meaning
    /// - At time <unix_time> (seconds since Unix epoch),
    /// - Switch to rule <rule_index> (from the earlier block)
    /// @-5756400 2
    /// This is how TZif stores
    /// - transition_times[]
    /// - transition_types[] (indexes into type table)
    while (offset < tz_info.size() && tz_info[offset] == '@')
    {
        ++offset;

        auto since_v = substr_until(offset, ' ');
        auto index_v = substr_until(offset, '\n');

        int64_t since_i = 0;
        if (auto res = std::from_chars(since_v.data(), since_v.data() + since_v.size(), since_i); res.ec != std::errc())
            throw Exception(ErrorCodes::INVALID_INTEGER_STRING, "Failed to parse timezone 'since', '{}'", since_v);

        uint32_t index = 0;
        if (auto res = std::from_chars(index_v.data(), index_v.data() + index_v.size(), index); res.ec != std::errc())
            throw Exception(ErrorCodes::INVALID_INTEGER_STRING, "Failed to parse timezone 'index', '{}'", index_v);

        chassert(index < timezones.size());
        if (index < timezones.size())
        {
            timezones[index].since = since_i;
            tz_transitions.push_back(timezones[index]);
        }
    }

    if (tz_transitions.empty() && !timezones.empty())
        tz_transitions.emplace_back(std::move(timezones[0]));

    return tz_transitions;
}

}

}
