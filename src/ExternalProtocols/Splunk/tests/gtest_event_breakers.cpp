#include <ExternalProtocols/Splunk/BreakEvent.h>

#include <gtest/gtest.h>

TEST(Breakers, Regex)
{
    std::string e1 = "12-01-2025 23:38:57.644 -0800 ERROR Event A\n"
                     "12-01-2025 23:38:57.644 -0800 INFO  Event B\n"
                     "12-01-2025 23:38:57.645 -0800 ERROR Event C\n";

    std::string e2 = "12-01-2025 23:38:57.644 -0800 ERROR Event A\r\n"
                     "12-01-2025 23:38:57.644 -0800 INFO  Event B\r\n"
                     "12-01-2025 23:38:57.645 -0800 ERROR Event C\r\n";

    std::string e3 = "12-01-2025 23:38:57.644 -0800 ERROR TcpOutputFd ... peer\n"
                     "12-01-2025 23:38:57.650 -0800 FATAL ExceptionHandler - Caught Exception:\n"
                     " stack trace 0: module::func1\n"
                     " stack trace 1: module::func2\r\n"
                     "12-01-2025 23:38:58.000 -0800 INFO  SystemState - Reconnected to server\n";

    std::string e4 = "12-01-2025 23:38:57.644 -0800 ERROR TcpOutputFd ... peer\n\n\n\n"
                     "12-01-2025 23:38:58.000 -0800 INFO  SystemState - Reconnected to server\n";

    std::string e5 = "12-01-2025 23:38:57.644 -0800 ERROR TcpOutputFd ... peer\n"
                     "12-01-2025 23:38:58.000 -0800 INFO  SystemState - Reconnected to server";

    std::string e6 = "12-01-2025 23:38:57.644 -0800 ERROR TcpOutputFd ... peer\r\n\r\n\r\n\r\n"
                     "12-01-2025 23:38:58.000 -0800 INFO  SystemState - Reconnected to server\n";

    struct TestCase
    {
        std::vector<std::string> regexes;
        std::string raw;
        bool avoid_break_line_starts_with_space;
        size_t force_break_event_size;

        size_t expected_events;
        bool has_left_over;
    };

    std::vector<TestCase> test_cases = {
        {
            .regexes = {R"(\r?\n)", R"([\r\n]+)", R"([\n\r]+)"},
            .raw = e1,
            .avoid_break_line_starts_with_space = true,
            .force_break_event_size = 10000,
            .expected_events = 3,
            .has_left_over = false,
        },
        {
            .regexes = {R"(\r?\n)", R"([\r\n]+)", R"([\n\r]+)"},
            .raw = e2,
            .avoid_break_line_starts_with_space = true,
            .force_break_event_size = 10000,
            .expected_events = 3,
            .has_left_over = false,
        },
        {
            .regexes = {R"(\r?\n)", R"([\r\n]+)", R"([\n\r]+)"},
            .raw = e3,
            .avoid_break_line_starts_with_space = true,
            .force_break_event_size = 10000,
            .expected_events = 3,
            .has_left_over = false,
        },
        {
            .regexes = {R"(\r?\n)", R"([\r\n]+)", R"([\n\r]+)"},
            .raw = e4,
            .avoid_break_line_starts_with_space = true,
            .force_break_event_size = 10000,
            .expected_events = 2,
            .has_left_over = false,
        },
        {
            .regexes = {R"(\r?\n)", R"([\r\n]+)", R"([\n\r]+)"},
            .raw = e5,
            .avoid_break_line_starts_with_space = true,
            .force_break_event_size = 10000,
            .expected_events = 1,
            .has_left_over = true,
        },
        {
            .regexes = {R"(\r?\n)", R"([\r\n]+)", R"([\n\r]+)"},
            .raw = e5,
            .avoid_break_line_starts_with_space = true,
            .force_break_event_size = 20,
            .expected_events = 2,
            .has_left_over = false,
        },
        {
            .regexes = {R"(\r?\n)", R"([\r\n]+)", R"([\n\r]+)"},
            .raw = e6,
            .avoid_break_line_starts_with_space = true,
            .force_break_event_size = 10000,
            .expected_events = 2,
            .has_left_over = false,
        },
    };

    for (const auto & test_case : test_cases)
    {
        for (const auto & regex : test_case.regexes)
        {
            re2::RE2 event_breaker{regex};
            auto unbroken_event = std::make_shared<DB::SPLK::Event>();
            unbroken_event->_raw = test_case.raw;

            auto events = DB::SPLK::breakEvents(
                unbroken_event, test_case.avoid_break_line_starts_with_space, test_case.force_break_event_size, event_breaker);

            ASSERT_EQ(events.size(), test_case.expected_events);
            if (test_case.has_left_over)
                ASSERT_TRUE(unbroken_event != nullptr);
            else
                ASSERT_TRUE(unbroken_event == nullptr);
        }
    }
}

TEST(Breakers, RegexConcat)
{
    std::string e1 = "12-01-2025 23:38:57.644 -0800 ERROR TcpOutputFd ... peer\n"
                     "12-01-2025 23:38:58.000 -0800 INFO  SystemState - Reconnected t";

    std::string e2 = "o server\n12-01-2025 23:38:58.644 -0800 INFO TcpOutputFd ... good\n";


    re2::RE2 event_breaker{R"(\r?\n)"};
    auto unbroken_event = std::make_shared<DB::SPLK::Event>();
    unbroken_event->_raw = e1;

    auto events = DB::SPLK::breakEvents(unbroken_event, /*avoid_break_line_starts_with_space=*/true, 10000, event_breaker);
    ASSERT_EQ(events.size(), 1);
    ASSERT_EQ(events.front()->_raw, "12-01-2025 23:38:57.644 -0800 ERROR TcpOutputFd ... peer\n");
    ASSERT_TRUE(unbroken_event != nullptr);
    ASSERT_EQ(unbroken_event->_raw, "12-01-2025 23:38:58.000 -0800 INFO  SystemState - Reconnected t");

    unbroken_event->_raw += e2;
    events = DB::SPLK::breakEvents(unbroken_event, /*avoid_break_line_starts_with_space=*/true, 10000, event_breaker);
    ASSERT_EQ(events.size(), 2);
    ASSERT_EQ(events.front()->_raw, "12-01-2025 23:38:58.000 -0800 INFO  SystemState - Reconnected to server\n");
    ASSERT_EQ(events.back()->_raw, "12-01-2025 23:38:58.644 -0800 INFO TcpOutputFd ... good\n");

    ASSERT_TRUE(unbroken_event == nullptr);
}
