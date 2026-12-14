#pragma once

#include <AggregateFunctions/Streaming/AggregateFunctionNull.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>

#include <absl/container/inlined_vector.h>

namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace Streaming
{
/// Nullable adapter for `<aggr>_retract_if`: the plain `AggregateFunctionIfNull*` adapters track presence with a
/// monotonic flag that `negate` cannot clear, so a fully retracted group could never return to NULL.
template <bool result_is_nullable, bool serialize_counter>
class AggregateFunctionIfNull final : public AggregateFunctionNullBase<
                                          result_is_nullable,
                                          serialize_counter,
                                          AggregateFunctionIfNull<result_is_nullable, serialize_counter>>
{
private:
    using Base
        = AggregateFunctionNullBase<result_is_nullable, serialize_counter, AggregateFunctionIfNull<result_is_nullable, serialize_counter>>;

    static constexpr size_t MAX_ARGS = 8;
    size_t number_of_arguments = 0;
    std::array<char, MAX_ARGS> is_nullable;

public:
    AggregateFunctionIfNull(AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : Base(std::move(nested_function_), arguments, params), number_of_arguments(arguments.size())
    {
        if (number_of_arguments < 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Aggregate function {} requires at least two arguments", this->getName());

        if (number_of_arguments > MAX_ARGS)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Maximum number of arguments for aggregate function with Nullable types is {}",
                toString(MAX_ARGS));

        for (size_t i = 0; i < number_of_arguments; ++i)
            is_nullable[i] = arguments[i]->isNullable();
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        absl::InlinedVector<const IColumn *, 5> nested_columns(number_of_arguments);
        for (size_t i = 0; i < number_of_arguments; ++i)
        {
            if (is_nullable[i])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[i]);
                if (nullable_col.isNullAt(row_num))
                    return;

                nested_columns[i] = &nullable_col.getNestedColumn();
            }
            else
                nested_columns[i] = columns[i];
        }

        if (!assert_cast<const ColumnUInt8 &>(*nested_columns[number_of_arguments - 1]).getData()[row_num])
            return;

        this->addCounter(place);
        this->nested_function->add(this->nestedPlace(place), nested_columns.data(), row_num, arena);
    }

    void negate(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        absl::InlinedVector<const IColumn *, 5> nested_columns(number_of_arguments);
        for (size_t i = 0; i < number_of_arguments; ++i)
        {
            if (is_nullable[i])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[i]);
                if (nullable_col.isNullAt(row_num))
                    return;

                nested_columns[i] = &nullable_col.getNestedColumn();
            }
            else
                nested_columns[i] = columns[i];
        }

        if (!assert_cast<const ColumnUInt8 &>(*nested_columns[number_of_arguments - 1]).getData()[row_num])
            return;

        this->negateCounter(place);
        this->nested_function->negate(this->nestedPlace(place), nested_columns.data(), row_num, arena);
    }
};

}
}
