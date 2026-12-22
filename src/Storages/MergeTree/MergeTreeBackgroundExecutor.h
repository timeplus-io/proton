#pragma once

#include <deque>
#include <functional>
#include <mutex>
#include <future>
#include <condition_variable>
#include <set>
#include <iostream>

#include <boost/circular_buffer.hpp>
#include <Poco/Event.h>

#include <base/shared_ptr_helper.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/Stopwatch.h>
#include <Common/Priority.h>
#include <base/defines.h>
#include <Storages/MergeTree/IExecutableTask.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

struct TaskRuntimeData;
struct TaskProfileEvents
{
    ProfileEvents::Event execute_ms = ProfileEvents::end();
    ProfileEvents::Event cancel_ms = ProfileEvents::end();
    ProfileEvents::Event reset_ms = ProfileEvents::end();
    ProfileEvents::Event wait_ms = ProfileEvents::end();
};
using TaskRuntimeDataPtr = std::shared_ptr<TaskRuntimeData>;

/**
 * Has RAII class to determine how many tasks are waiting for the execution and executing at the moment.
 * Also has some flags and primitives to wait for current task to be executed.
 */
struct TaskRuntimeData
{
    TaskRuntimeData(ExecutableTaskPtr && task_, CurrentMetrics::Metric metric_, TaskProfileEvents events_)
        : storage_id(task_->getStorageID())
        , task(std::move(task_))
        , metric(metric_)
        , events(events_)
    {
        /// Increment and decrement a metric with sequentially consistent memory order
        /// This is needed, because in unit test this metric is read from another thread
        /// and some invariant is checked. With relaxed memory order we could read stale value
        /// for this metric, that's why test can be failed.
        CurrentMetrics::values[metric].fetch_add(1);
    }

    ~TaskRuntimeData()
    {
        CurrentMetrics::values[metric].fetch_sub(1);
    }

    void cancel() const
    {
        ProfileEventTimeIncrement<Microseconds> watch(events.cancel_ms);
        if (task)
            task->cancel();
    }

    void wait()
    {
        ProfileEventTimeIncrement<Microseconds> watch(events.wait_ms);
        is_done.wait();
    }

    bool executeStep() const
    {
        ProfileEventTimeIncrement<Microseconds> watch(events.execute_ms);
        return task->executeStep();
    }

    void resetTask()
    {
        ProfileEventTimeIncrement<Microseconds> watch(events.reset_ms);
        if (task)
            task.reset();
    }

    /// Stored separately so that removeTasksCorrespondingToStorage can identify the task
    /// even after resetTask() has nullified the task pointer.
    StorageID storage_id;
    ExecutableTaskPtr task;
    CurrentMetrics::Metric metric;
    TaskProfileEvents events;
    /// Guarded by MergeTreeBackgroundExecutor<>::mutex
    bool is_currently_deleting{false};
    /// Actually autoreset=false is needed only for unit test
    /// where multiple threads could remove tasks corresponding to the same storage
    /// This scenario in not possible in reality.
    Poco::Event is_done{/*autoreset=*/false};
    /// This is equal to task->getPriority() not to do useless virtual calls in comparator
    Priority priority;

    /// By default priority queue will have max element at top
    static bool comparePtrByPriority(const TaskRuntimeDataPtr & lhs, const TaskRuntimeDataPtr & rhs)
    {
        return lhs->priority > rhs->priority;
    }
};


class OrdinaryRuntimeQueue
{
public:
    TaskRuntimeDataPtr pop()
    {
        auto result = std::move(queue.front());
        queue.pop_front();
        return result;
    }

    void push(TaskRuntimeDataPtr item)
    {
        queue.push_back(std::move(item));
    }

    std::vector<TaskRuntimeDataPtr> removeTasks(StorageID id)
    {
        std::vector<TaskRuntimeDataPtr> res;
        for (auto & item : queue)
        {
            if (item->storage_id == id)
                res.push_back(item);
        }

        auto it = std::remove_if(queue.begin(), queue.end(),
            [&] (auto && item) -> bool { return item->storage_id == id; });
        queue.erase(it, queue.end());
        return res;
    }

    void setCapacity(size_t count) { queue.set_capacity(count); }
    bool empty() { return queue.empty(); }

private:
    boost::circular_buffer<TaskRuntimeDataPtr> queue{0};
};

/// Uses a heap to pop a task with minimal priority.
class MergeMutateRuntimeQueue
{
public:
    TaskRuntimeDataPtr pop()
    {
        std::pop_heap(buffer.begin(), buffer.end(), TaskRuntimeData::comparePtrByPriority);
        auto result = std::move(buffer.back());
        buffer.pop_back();
        return result;
    }

    void push(TaskRuntimeDataPtr item)
    {
        item->priority = item->task->getPriority();
        buffer.push_back(std::move(item));
        std::push_heap(buffer.begin(), buffer.end(), TaskRuntimeData::comparePtrByPriority);
    }

    std::vector<TaskRuntimeDataPtr> removeTasks(StorageID id)
    {
        std::vector<TaskRuntimeDataPtr> res;
        for (auto & item : buffer)
        {
            if (item->storage_id == id)
                res.push_back(item);
        }

        std::erase_if(buffer, [&] (auto && item) -> bool { return item->storage_id == id; });
        std::make_heap(buffer.begin(), buffer.end(), TaskRuntimeData::comparePtrByPriority);
        return res;
    }

    void setCapacity(size_t count) { buffer.reserve(count); }
    bool empty() { return buffer.empty(); }

private:
    std::vector<TaskRuntimeDataPtr> buffer{};
};

/**
 *  Executor for a background MergeTree related operations such as merges, mutations, fetches an so on.
 *  It can execute only successors of ExecutableTask interface.
 *  Which is a self-written coroutine. It suspends, when returns true from executeStep() method.
 *
 *  There are two queues of a tasks: pending (main queue for all the tasks) and active (currently executing).
 *  Pending queue is needed since the number of tasks will be more than thread to execute.
 *  Pending tasks are tasks that successfully scheduled to an executor or tasks that have some extra steps to execute.
 *  There is an invariant, that task may occur only in one of these queue. It can occur in both queues only in critical sections.
 *
 *  Pending:                                              Active:
 *
 *  |s| |s| |s| |s| |s| |s| |s| |s| |s| |s|               |s|
 *  |s| |s| |s| |s| |s| |s| |s| |s| |s|                   |s|
 *  |s| |s|     |s|     |s| |s|     |s|                   |s|
 *      |s|             |s| |s|                           |s|
 *      |s|                 |s|
 *                          |s|
 *
 *  Each task is simply a sequence of steps. Heavier tasks have longer sequences.
 *  When a step of a task is executed, we move tasks to pending queue. And take another from the queue's head.
 *  With these architecture all small merges / mutations will be executed faster, than bigger ones.
 *
 *  We use boost::circular_buffer as a container for queues not to do any allocations.
 *
 *  Another nuisance that we faces with is that background operations always interact with an associated Storage.
 *  So, when a Storage want to shutdown, it must wait until all its background operations are finished.
 */
template <class Queue>
class MergeTreeBackgroundExecutor final : public shared_ptr_helper<MergeTreeBackgroundExecutor<Queue>>
{
public:

    MergeTreeBackgroundExecutor(
        String name_,
        size_t threads_count_,
        size_t max_tasks_count_,
        CurrentMetrics::Metric metric_,
        ProfileEvents::Event execute_profile_event_,
        ProfileEvents::Event cancel_profile_event_,
        ProfileEvents::Event reset_profile_event_,
        ProfileEvents::Event wait_profile_event_);

    ~MergeTreeBackgroundExecutor();

    bool trySchedule(ExecutableTaskPtr task);
    void removeTasksCorrespondingToStorage(StorageID id);
    void wait();

private:

    String name;
    size_t threads_count TSA_GUARDED_BY(mutex) = 0;
    size_t max_tasks_count TSA_GUARDED_BY(mutex) = 0;
    CurrentMetrics::Metric metric;

    void routine(TaskRuntimeDataPtr item);

    /// libc++ does not provide TSA support for std::unique_lock -> TSA_NO_THREAD_SAFETY_ANALYSIS
    void threadFunction() TSA_NO_THREAD_SAFETY_ANALYSIS;

    /// Initially it will be empty
    Queue pending TSA_GUARDED_BY(mutex);
    boost::circular_buffer<TaskRuntimeDataPtr> active TSA_GUARDED_BY(mutex);
    mutable std::mutex mutex;
    std::condition_variable has_tasks TSA_GUARDED_BY(mutex);
    bool shutdown TSA_GUARDED_BY(mutex) = false;
    std::unique_ptr<ThreadPool> pool;
    LoggerPtr log = getLogger("MergeTreeBackgroundExecutor");
    TaskProfileEvents task_events;
};

extern template class MergeTreeBackgroundExecutor<MergeMutateRuntimeQueue>;
extern template class MergeTreeBackgroundExecutor<OrdinaryRuntimeQueue>;

using MergeMutateBackgroundExecutor = MergeTreeBackgroundExecutor<MergeMutateRuntimeQueue>;
using OrdinaryBackgroundExecutor = MergeTreeBackgroundExecutor<OrdinaryRuntimeQueue>;

}
