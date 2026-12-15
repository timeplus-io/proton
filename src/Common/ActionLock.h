#pragma once
#include <memory>
#include <atomic>
/// proton: starts
#include <algorithm>
#include <vector>
/// proton: ends


namespace DB
{

class ActionBlocker;
using StorageActionBlockType = size_t;

/// Blocks related action while a ActionLock instance exists
/// ActionBlocker could be destroyed before the lock, in this case ActionLock will safely do nothing in its destructor
class ActionLock
{
public:

    ActionLock() = default;

    explicit ActionLock(const ActionBlocker & blocker);

    ActionLock(ActionLock && other) noexcept;
    ActionLock & operator=(ActionLock && other) noexcept;

    ActionLock(const ActionLock & other) = delete;
    ActionLock & operator=(const ActionLock & other) = delete;

    bool expired() const
    {
        /// proton: starts
        return std::ranges::all_of(counter_ptrs, [](const auto & ptr) { return ptr.expired(); });
        /// proton: ends
    }

    /// proton: starts. Absorb another lock so one ActionLock can hold several blockers,
    /// e.g. one lock per shard of a multi-shard stream.
    void merge(ActionLock && other);
    /// proton: ends

    ~ActionLock()
    {
        /// proton: starts
        for (const auto & ptr : counter_ptrs)
            if (auto counter = ptr.lock())
                --(*counter);
        /// proton: ends
    }

private:
    using Counter = std::atomic<int>;
    using CounterWeakPtr = std::weak_ptr<Counter>;

    /// proton: starts
    std::vector<CounterWeakPtr> counter_ptrs;
    /// proton: ends
};

}
