#pragma once

#include "config.h"

#if USE_ARG_MIN_MAX_FUNCS

#include <base/StringRef.h>
#include <DataTypes/IDataType.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionMinMaxAny.h> // SingleValueDataString used in embedded compiler


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int CORRUPTED_DATA;
}


/// For possible values for template parameters, see 'AggregateFunctionMinMaxAny.h'.
template <typename ResultData, typename ValueData>
struct AggregateFunctionArgMinMaxData
{
    using ResultData_t = ResultData;
    using ValueData_t = ValueData;

    ResultData result;  // the argument at which the minimum/maximum value is reached.
    ValueData value;    // value for which the minimum/maximum is calculated.

    static bool allocatesMemoryInArena()
    {
        return ResultData::allocatesMemoryInArena() || ValueData::allocatesMemoryInArena();
    }
};

/// proton: starts. Marks a Generic val that may be NULL so add() can skip such rows at compile time.
struct SingleValueDataNullableGeneric : SingleValueDataGeneric
{
};
/// proton: ends.

/// Returns the first arg value found for the minimum/maximum value. Example: argMax(arg, value).
template <typename Data>
class AggregateFunctionArgMinMax final : public IAggregateFunctionDataHelper<Data, AggregateFunctionArgMinMax<Data>>
{
private:
    const DataTypePtr & type_val;
    const SerializationPtr serialization_res;
    const SerializationPtr serialization_val;

    using Base = IAggregateFunctionDataHelper<Data, AggregateFunctionArgMinMax<Data>>;

public:
    AggregateFunctionArgMinMax(const DataTypePtr & type_res_, const DataTypePtr & type_val_)
        : Base({type_res_, type_val_}, {}, type_res_)
        , type_val(this->argument_types[1])
        , serialization_res(type_res_->getDefaultSerialization())
        , serialization_val(type_val->getDefaultSerialization())
    {
        if (!type_val->isComparable())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of second argument of "
                            "aggregate function {} because the values of that data type are not comparable",
                            type_val->getName(), getName());
    }

    String getName() const override
    {
        return StringRef(Data::ValueData_t::name()) == StringRef("min") ? "arg_min" : "arg_max";
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        /// proton: starts. A NULL val is never the extremum, same as what the default null adapter does.
        if constexpr (std::is_base_of_v<SingleValueDataNullableGeneric, typename Data::ValueData_t>)
        {
            if (columns[1]->isNullAt(row_num))
                return;
        }
        /// proton: ends.

        if (this->data(place).value.changeIfBetter(*columns[1], row_num, arena))
            this->data(place).result.change(*columns[0], row_num, arena);
    }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        if (this->data(place).value.changeIfBetter(this->data(rhs).value, arena))
            this->data(place).result.change(this->data(rhs).result, arena);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).result.write(buf, *serialization_res);
        this->data(place).value.write(buf, *serialization_val);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * arena) const override
    {
        this->data(place).result.read(buf, *serialization_res, arena);
        this->data(place).value.read(buf, *serialization_val, arena);

        /// proton: starts. A NULL arg / val is kept as a Null field whose has() is false, so both sides may legitimately differ.
        if (this->argument_types[0]->isNullable())
            return;
        /// proton: ends.

        if (unlikely(this->data(place).value.has() != this->data(place).result.has()))
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Invalid state of the aggregate function {}: has_value ({}) != has_result ({})",
                getName(),
                this->data(place).value.has(),
                this->data(place).result.has());
    }

    bool allocatesMemoryInArena() const override
    {
        return Data::allocatesMemoryInArena();
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        this->data(place).result.insertResultInto(to);
    }

    /// proton: starts.
    AggregateFunctionPtr getOwnNullAdapter(
        const AggregateFunctionPtr & /*nested_function*/,
        const DataTypes & arguments,
        const Array & /*params*/,
        const AggregateFunctionProperties & /*properties*/) const override
    {
        chassert(arguments.size() == 2);

        /// Nullability of the first argument (arg) does not affect the nullability of the result.
        if (arguments[0]->isNullable())
        {
            if (arguments[1]->isNullable())
            {
                if (Data::ValueData_t::name() == "min")
                    return std::make_shared<AggregateFunctionArgMinMax<
                        AggregateFunctionArgMinMaxData<SingleValueDataGeneric, AggregateFunctionMinData<SingleValueDataNullableGeneric>>>>(
                        arguments[0], arguments[1]);
                else
                    return std::make_shared<AggregateFunctionArgMinMax<
                        AggregateFunctionArgMinMaxData<SingleValueDataGeneric, AggregateFunctionMaxData<SingleValueDataNullableGeneric>>>>(
                        arguments[0], arguments[1]);
            }
            else
            {
                return std::make_shared<
                    AggregateFunctionArgMinMax<AggregateFunctionArgMinMaxData<SingleValueDataGeneric, typename Data::ValueData_t>>>(
                    arguments[0], arguments[1]);
            }
        }

        return nullptr;
    }
    /// proton: ends.
};

}
#endif
