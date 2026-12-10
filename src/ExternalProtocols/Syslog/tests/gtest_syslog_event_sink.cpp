#include <ExternalProtocols/Syslog/EventSink.h>

#include <Columns/ColumnString.h>

#include <gtest/gtest.h>

using namespace DB;

TEST(SyslogEventSink, InsertStringOrDefaultInsertsEmptyWhenExcluded)
{
    MutableColumnPtr col = ColumnString::create();

    DB::Syslog::EventSink::insertStringOrDefault(col, /*include_value=*/false, std::string_view{"crit"});

    const auto & col_str = assert_cast<const ColumnString &>(*col);
    ASSERT_EQ(col_str.size(), 1u);
    auto data = col_str.getDataAt(0);
    EXPECT_EQ(data.size, 0u);
}

TEST(SyslogEventSink, InsertStringOrDefaultInsertsValueWhenIncluded)
{
    MutableColumnPtr col = ColumnString::create();

    DB::Syslog::EventSink::insertStringOrDefault(col, /*include_value=*/true, std::string_view{"crit"});

    const auto & col_str = assert_cast<const ColumnString &>(*col);
    ASSERT_EQ(col_str.size(), 1u);
    auto data = col_str.getDataAt(0);
    EXPECT_EQ(std::string_view(reinterpret_cast<const char *>(data.data), data.size), "crit");
}
