#include <Common/ActionLock.h>
#include <Common/ActionBlocker.h>


namespace DB
{

/// proton: starts
ActionLock::ActionLock(const ActionBlocker & blocker) : counter_ptrs{blocker.counter}
{
    if (auto counter = counter_ptrs.front().lock())
        ++(*counter);
}

ActionLock::ActionLock(ActionLock && other) noexcept
{
    *this = std::move(other);
}

ActionLock & ActionLock::operator=(ActionLock && other) noexcept
{
    auto lhs_counter_ptrs = std::move(counter_ptrs);

    counter_ptrs = std::move(other.counter_ptrs);
    /// A moved-from vector is only guaranteed to be in a valid state, clear it explicitly
    other.counter_ptrs.clear();

    for (const auto & ptr : lhs_counter_ptrs)
        if (auto counter = ptr.lock())
            --(*counter);

    return *this;
}

void ActionLock::merge(ActionLock && other)
{
    counter_ptrs.insert(
        counter_ptrs.end(),
        std::make_move_iterator(other.counter_ptrs.begin()),
        std::make_move_iterator(other.counter_ptrs.end()));
    other.counter_ptrs.clear();
}
/// proton: ends

}
