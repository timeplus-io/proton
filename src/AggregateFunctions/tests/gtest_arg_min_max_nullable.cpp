#include "config.h"

/// arg_min/arg_max are compiled out of sanitizer and macOS builds; force the header-only templates in for this TU.
#undef USE_ARG_MIN_MAX_FUNCS
#define USE_ARG_MIN_MAX_FUNCS 1

#include <AggregateFunctions/AggregateFunctionArgMinMax.h>
#include <AggregateFunctions/Streaming/HelpersArgMinMax.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Common/Arena.h>

#include <gtest/gtest.h>

namespace DB::ErrorCodes
{
extern const int CORRUPTED_DATA;
}

namespace
{
using namespace DB;

template <template <typename> typename MinMaxData>
using ArgMinMaxStringByInt64
    = AggregateFunctionArgMinMax<AggregateFunctionArgMinMaxData<SingleValueDataString, MinMaxData<SingleValueDataFixed<Int64>>>>;
using ArgMaxUInt64ByUInt64 = AggregateFunctionArgMinMax<
    AggregateFunctionArgMinMaxData<SingleValueDataFixed<UInt64>, AggregateFunctionMaxData<SingleValueDataFixed<UInt64>>>>;
template <bool maximum>
using RetractArgMinMaxStringByInt64
    = Streaming::AggregateFunctionArgMinMax<Streaming::AggregateFunctionArgMinMaxData<String, Int64, maximum>>;

using Rows = std::vector<std::pair<Field, Field>>;

const Field null;

DataTypePtr argType()
{
    return makeNullable(std::make_shared<DataTypeString>());
}

DataTypePtr valType(bool nullable)
{
    DataTypePtr type = std::make_shared<DataTypeInt64>();
    return nullable ? makeNullable(type) : type;
}

template <typename BaseFunction, typename... Args>
AggregateFunctionPtr nullAdapter(bool nullable_val, Args &&... args)
{
    auto func = BaseFunction(removeNullable(argType()), valType(false), std::forward<Args>(args)...)
                    .getOwnNullAdapter(nullptr, {argType(), valType(nullable_val)}, {}, {});
    EXPECT_TRUE(func);
    return func;
}

AggregateFunctionPtr argMax(bool nullable_val)
{
    return nullAdapter<ArgMinMaxStringByInt64<AggregateFunctionMaxData>>(nullable_val);
}

AggregateFunctionPtr argMin(bool nullable_val)
{
    return nullAdapter<ArgMinMaxStringByInt64<AggregateFunctionMinData>>(nullable_val);
}

AggregateFunctionPtr retractArgMax(bool nullable_val)
{
    return nullAdapter<RetractArgMinMaxStringByInt64<true>>(nullable_val, /*max_size=*/100);
}

AggregateFunctionPtr retractArgMin(bool nullable_val)
{
    return nullAdapter<RetractArgMinMaxStringByInt64<false>>(nullable_val, /*max_size=*/100);
}

/// Rows for a retract test, `val` counts towards the extremum of arg_max and away from it for arg_min.
Rows retractRows(bool maximum, std::initializer_list<std::pair<Field, Int64>> rows)
{
    Rows res;
    for (const auto & [arg, val] : rows)
        res.emplace_back(arg, maximum ? val : -val);
    return res;
}

struct State
{
    AggregateFunctionPtr func;
    Arena arena;
    AggregateDataPtr place;

    explicit State(AggregateFunctionPtr func_) : func(std::move(func_)), place(arena.alignedAlloc(func->sizeOfData(), func->alignOfData()))
    {
        func->create(place);
    }

    ~State() { func->destroy(place); }

    template <typename Apply>
    void apply(const Rows & rows, Apply && fn)
    {
        auto arg_col = func->getArgumentTypes()[0]->createColumn();
        auto val_col = func->getArgumentTypes()[1]->createColumn();
        for (const auto & [arg, val] : rows)
        {
            arg_col->insert(arg);
            val_col->insert(val);
        }

        const IColumn * columns[] = {arg_col.get(), val_col.get()};
        for (size_t i = 0; i < rows.size(); ++i)
            fn(columns, i);
    }

    State & add(const Rows & rows)
    {
        apply(rows, [this](const IColumn ** columns, size_t i) { func->add(place, columns, i, &arena); });
        return *this;
    }

    State & negate(const Rows & rows)
    {
        apply(rows, [this](const IColumn ** columns, size_t i) { func->negate(place, columns, i, &arena); });
        return *this;
    }

    State & merge(const State & rhs)
    {
        func->merge(place, rhs.place, &arena);
        return *this;
    }

    String serialize() const
    {
        WriteBufferFromOwnString out;
        func->serialize(place, out);
        return out.str();
    }

    State & deserialize(const String & data)
    {
        ReadBufferFromString in(data);
        func->deserialize(place, in, std::nullopt, &arena);
        return *this;
    }

    Field result()
    {
        auto col = func->getResultType()->createColumn();
        func->insertResultInto(place, *col, &arena);
        return (*col)[0];
    }

    Field resultAfterRoundTrip() { return State(func).deserialize(serialize()).result(); }
};

/// State of a Generic arg holding `arg` with no val, which used to be written for a NULL val.
String argWithoutVal(const String & arg)
{
    WriteBufferFromOwnString out;
    writeBinary(true, out);
    argType()->getDefaultSerialization()->serializeBinary(Field(arg), out, {});
    writeBinary(false, out);
    return out.str();
}
}

TEST(ArgMinMaxNullable, NullArgAtExtremum)
{
    for (bool nullable_val : {false, true})
    {
        EXPECT_EQ(State(argMax(nullable_val)).add({{"a", 1}, {null, 2}}).result(), null);
        EXPECT_EQ(State(argMax(nullable_val)).add({{"a", 1}, {null, 2}}).resultAfterRoundTrip(), null);
        EXPECT_EQ(State(argMin(nullable_val)).add({{"a", 2}, {null, 1}}).resultAfterRoundTrip(), null);
        EXPECT_EQ(State(argMax(nullable_val)).add({{null, 1}, {"b", 2}}).resultAfterRoundTrip(), Field("b"));
        EXPECT_EQ(State(argMin(nullable_val)).add({{null, 2}, {"b", 1}}).resultAfterRoundTrip(), Field("b"));
    }
}

TEST(ArgMinMaxNullable, NullValIsSkipped)
{
    for (const auto & func : {argMax(true), argMin(true)})
    {
        EXPECT_EQ(State(func).add({{"a", null}}).result(), null);
        EXPECT_EQ(State(func).add({{"a", null}}).resultAfterRoundTrip(), null);
        EXPECT_EQ(State(func).add({{"a", null}, {"b", null}}).result(), null);
        EXPECT_EQ(State(func).add({{"a", null}, {"b", 1}}).result(), Field("b"));
        EXPECT_EQ(State(func).add({{"b", 1}, {"a", null}}).result(), Field("b"));
        EXPECT_EQ(State(func).add({{"a", null}, {null, 1}, {"c", null}}).resultAfterRoundTrip(), null);
    }
}

TEST(ArgMinMaxNullable, MergeAgreesWithAdd)
{
    for (const auto & func : {argMax(true), argMin(true)})
    {
        State skipped(func);
        skipped.add({{"a", null}});

        EXPECT_EQ(State(func).merge(skipped).result(), null);
        EXPECT_EQ(State(func).add({{"b", 1}}).merge(skipped).result(), Field("b"));
        EXPECT_EQ(skipped.merge(State(func).add({{null, 1}})).result(), null);
    }
}

TEST(ArgMinMaxNullable, StateWrittenBeforeNullValWasSkippedStillLoads)
{
    for (const auto & func : {argMax(true), argMin(true)})
    {
        const auto legacy = argWithoutVal("a");

        EXPECT_EQ(State(func).deserialize(legacy).result(), Field("a"));
        EXPECT_EQ(State(func).deserialize(legacy).add({{"b", 1}}).result(), Field("b"));
        EXPECT_EQ(State(func).deserialize(legacy).add({{null, 1}}).result(), null);
        EXPECT_EQ(State(func).deserialize(legacy).add({{"b", null}}).result(), Field("a"));
        EXPECT_EQ(State(func).deserialize(legacy).merge(State(func).add({{"b", 1}})).result(), Field("b"));
        EXPECT_EQ(State(func).deserialize(legacy).merge(State(func).add({{null, 1}})).result(), null);
        EXPECT_EQ(State(func).add({{"b", 1}}).merge(State(func).deserialize(legacy)).result(), Field("b"));
        EXPECT_EQ(State(func).merge(State(func).deserialize(legacy)).result(), null);
    }
}

TEST(ArgMinMaxNullable, InconsistentStateIsStillRejected)
{
    auto expect_corrupted = [](AggregateFunctionPtr func, const String & data) {
        try
        {
            State(func).deserialize(data);
            FAIL() << "inconsistent state must be rejected";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
        }
    };

    WriteBufferFromOwnString out;
    writeBinary(true, out);
    writeBinary(UInt64(5), out);
    writeBinary(false, out);
    DataTypePtr type = std::make_shared<DataTypeUInt64>();
    expect_corrupted(std::make_shared<ArgMaxUInt64ByUInt64>(type, type), out.str());
}

/// Changelog queries append `_tp_delta` to the arguments the null adapter sees.
TEST(ArgMinMaxNullable, RetractNullAdapterAcceptsDeltaArgument)
{
    DataTypePtr delta = std::make_shared<DataTypeInt8>();
    auto func = RetractArgMinMaxStringByInt64<true>(removeNullable(argType()), valType(false), /*max_size=*/100)
                    .getOwnNullAdapter(nullptr, {argType(), valType(true), delta}, {}, {});
    ASSERT_TRUE(func);
    EXPECT_EQ(func->getArgumentTypes().size(), 2);
    EXPECT_EQ(State(func).add({{"a", null}, {"b", 1}}).result(), Field("b"));
}

TEST(ArgMinMaxNullable, RetractNullArgAtExtremum)
{
    for (bool maximum : {true, false})
    {
        for (bool nullable_val : {false, true})
        {
            State state(maximum ? retractArgMax(nullable_val) : retractArgMin(nullable_val));
            EXPECT_EQ(state.add(retractRows(maximum, {{"a", 1}, {null, 2}})).resultAfterRoundTrip(), null);
            EXPECT_EQ(state.negate(retractRows(maximum, {{null, 2}})).resultAfterRoundTrip(), Field("a"));
        }
    }
}

TEST(ArgMinMaxNullable, RetractNullValIsSkipped)
{
    for (bool maximum : {true, false})
    {
        auto func = maximum ? retractArgMax(true) : retractArgMin(true);
        EXPECT_EQ(State(func).add({{"a", null}}).result(), null);
        EXPECT_EQ(State(func).add({{"a", null}}).resultAfterRoundTrip(), null);
        EXPECT_EQ(State(func).add({{"a", null}}).add(retractRows(maximum, {{"b", 1}, {"c", 2}})).result(), Field("c"));

        State state(func);
        state.add(retractRows(maximum, {{"b", 1}, {"c", 2}})).add({{"a", null}, {"d", null}});
        EXPECT_EQ(state.resultAfterRoundTrip(), Field("c"));
        EXPECT_EQ(state.negate(retractRows(maximum, {{"c", 2}})).negate({{"a", null}}).resultAfterRoundTrip(), Field("b"));
        EXPECT_EQ(state.negate(retractRows(maximum, {{"b", 1}})).resultAfterRoundTrip(), null);
    }
}

TEST(ArgMinMaxNullable, RetractNullKeyWrittenBeforeNullValWasSkippedIsDropped)
{
    for (bool maximum : {true, false})
    {
        auto func = maximum ? retractArgMax(true) : retractArgMin(true);

        WriteBufferFromOwnString out;
        writeVarInt(Int64(1), out);
        func->getArgumentTypes()[1]->getDefaultSerialization()->serializeBinary(null, out, {});
        writeVarUInt(UInt64(1), out);
        func->getArgumentTypes()[0]->getDefaultSerialization()->serializeBinary(Field("a"), out, {});
        writeVarUInt(UInt64(1), out);

        State state(func);
        EXPECT_EQ(state.deserialize(out.str()).result(), null);
        EXPECT_EQ(state.add(retractRows(maximum, {{"b", 1}, {"c", 2}})).resultAfterRoundTrip(), Field("c"));
        EXPECT_EQ(state.negate({{"a", null}}).negate(retractRows(maximum, {{"c", 2}})).resultAfterRoundTrip(), Field("b"));
    }
}
