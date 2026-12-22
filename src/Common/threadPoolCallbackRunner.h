#pragma once

#include <Common/ThreadPool.h>
#include <Common/scope_guard_safe.h>
#include <Common/CurrentThread.h>
#include <Common/setThreadName.h>
#include <future>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int CANNOT_SCHEDULE_TASK;
}

/// High-order function to run callbacks (functions with 'void()' signature) somewhere asynchronously.
template <typename Result, typename Callback = std::function<Result()>>
using ThreadPoolCallbackRunnerUnsafe = std::function<std::future<Result>(Callback &&, Priority)>;

/// NOTE When using ThreadPoolCallbackRunnerUnsafe you MUST ensure that all async tasks are finished
/// before any objects they may use are destroyed.
/// A common mistake is capturing some local objects in lambda and passing it to the runner.
/// In case of exception, these local objects will be destroyed before scheduled tasks are finished.

namespace detail
{

/// Runnable wrapper around a callback and its std::promise, used by threadPoolCallbackRunnerUnsafe.
///
/// Unlike a bare std::packaged_task, this satisfies the promise from its own destructor when the
/// task was never run. A queued task can be dropped without running when ThreadPool::finalize()
/// drains the queue on shutdown (ThreadPool::worker destroys the pending job via job_data.reset()).
/// A bare packaged_task left unrun would destruct its std::promise with no stored value, so
/// ~promise() stores a broken-promise std::future_error -- which is a std::logic_error and is
/// therefore reported by the server as a LOGICAL_ERROR (getCurrentExceptionMessageAndPattern ->
/// abortOnFailedAssertion), aborting the process during shutdown. Storing a normal DB::Exception
/// instead lets the waiter observe an ordinary, catchable error from future.get().
template <typename Result, typename Callback>
struct CallbackRunnerTask
{
    std::promise<Result> promise;
    ThreadGroupPtr thread_group;
    std::string thread_name;
    Callback callback;
    bool was_run = false;

    CallbackRunnerTask(ThreadGroupPtr thread_group_, const std::string & thread_name_, Callback && callback_)
        : thread_group(std::move(thread_group_)), thread_name(thread_name_), callback(std::move(callback_))
    {
    }

    void run()
    {
        was_run = true;
        try
        {
            if constexpr (std::is_void_v<Result>)
            {
                {
                    ThreadGroupSwitcher switcher(thread_group, thread_name.c_str());
                    SCOPE_EXIT_SAFE({ [[maybe_unused]] auto tmp = std::move(callback); });
                    callback();
                }
                /// The ThreadGroupSwitcher is destroyed (thread group detached) and the callback is
                /// released before satisfying the promise, otherwise the waiter could race with the
                /// detaching thread (see "Destroy ThreadGroupSwitcher before set value in std::future").
                promise.set_value();
            }
            else
            {
                std::optional<Result> res;
                {
                    ThreadGroupSwitcher switcher(thread_group, thread_name.c_str());
                    SCOPE_EXIT_SAFE({ [[maybe_unused]] auto tmp = std::move(callback); });
                    res.emplace(callback());
                }
                promise.set_value(std::move(*res));
            }
        }
        catch (...)
        {
            promise.set_exception(std::current_exception());
        }
    }

    ~CallbackRunnerTask()
    {
        if (was_run)
            return;

        /// The task was dropped without running (the pool was shut down while it was still queued,
        /// so ThreadPool::worker drains it via job_data.reset()). Mirror the run() path above:
        ///
        /// 1. Release the callback (destroying its captures) under the task's thread group and
        ///    BEFORE satisfying the promise. set_exception can wake a waiter immediately; a waiter
        ///    that treats future.get() as "the task is done" may then tear down state that the
        ///    captures reference, so the captures must be gone first (same ordering the run path
        ///    keeps with ThreadGroupSwitcher + SCOPE_EXIT_SAFE before set_value). ThreadGroupSwitcher's
        ///    ctor is noexcept and a no-op for a null/identical group, so this is safe on the drain
        ///    thread; SCOPE_EXIT_SAFE keeps a throwing capture destructor from escaping this destructor.
        {
            ThreadGroupSwitcher switcher(thread_group, thread_name.c_str());
            SCOPE_EXIT_SAFE({ [[maybe_unused]] auto released = std::move(callback); });
        }

        /// 2. Satisfy the promise with a normal DB::Exception instead of letting ~promise() store a
        ///    broken-promise std::future_error (a std::logic_error reported via
        ///    getCurrentExceptionMessageAndPattern -> abortOnFailedAssertion, which aborts the server).
        ///    Build the exception_ptr first: constructing the DB::Exception captures a stack trace and
        ///    may itself throw (e.g. std::bad_alloc under shutdown memory pressure). If it does, fall
        ///    back to the in-flight exception so the promise is NEVER left unset (an unset promise here
        ///    recreates the very broken-promise std::future_error this class exists to prevent).
        std::exception_ptr eptr;
        try
        {
            eptr = std::make_exception_ptr(
                Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Task was dropped before execution (thread pool is shutting down)"));
        }
        catch (...)
        {
            eptr = std::current_exception();
        }

        try
        {
            promise.set_exception(eptr);
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Ok: set_exception throws only if the promise is already satisfied, impossible here
            /// because run() (the only other writer) sets was_run first.
        }
    }
};

}

/// Creates CallbackRunner that runs every callback with 'pool->scheduleOrThrowOnError()'.
template <typename Result, typename Callback = std::function<Result()>>
ThreadPoolCallbackRunnerUnsafe<Result, Callback> threadPoolCallbackRunnerUnsafe(ThreadPool & pool, const std::string & thread_name)
{
    return [my_pool = &pool, thread_name](Callback && callback, Priority priority) mutable -> std::future<Result>
    {
    /// Since it is a wrapper for a task that will be reused for each task
        /// we need to obtain ThreadGroup here not during creating the task wrapper,
        /// otherwise the accounting will be incorrect
        auto thread_group = CurrentThread::getGroup();

        auto task = std::make_shared<detail::CallbackRunnerTask<Result, Callback>>(thread_group, thread_name, std::move(callback));

        auto future = task->promise.get_future();

        /// Note: calling method scheduleOrThrowOnError in intentional, because we don't want to throw exceptions
        /// in critical places where this callback runner is used (e.g. loading or deletion of parts)
        my_pool->scheduleOrThrowOnError([my_task = std::move(task)]{ my_task->run(); }, priority);

        return future;
    };
}

template <typename Result, typename T>
std::future<Result> scheduleFromThreadPoolUnsafe(T && task, ThreadPool & pool, const std::string & thread_name, Priority priority = {})
{
    auto schedule = threadPoolCallbackRunnerUnsafe<Result, T>(pool, thread_name);
    return schedule(std::move(task), priority); /// NOLINT
}

/// ============================================================================
/// CRITICAL SAFETY WARNING: DO NOT CAPTURE LOCAL VARIABLES BY REFERENCE!
/// ============================================================================
///
/// Even though the destructor calls waitForAllToFinish(), exceptions during
/// the enqueue loop can cause stack unwinding BEFORE the wait, resulting in
/// stack-use-after-scope bugs when tasks access destroyed variables.
///
/// WRONG:  runner.enqueueAndKeepTrack([&my_lambda, ...] { my_lambda(); });
/// RIGHT:  runner.enqueueAndKeepTrack([my_lambda, ...] { my_lambda(); });
///
/// WRONG:  runner.enqueueAndKeepTrack([&] { ... });  // captures everything by ref!
/// RIGHT:  runner.enqueueAndKeepTrack([this, var1, var2] { ... });
///
/// For mutexes, use shared ownership:
/// WRONG:  std::mutex m; runner.enqueueAndKeepTrack([&m] { ... });
/// RIGHT:  auto m = std::make_shared<std::mutex>(); runner.enqueueAndKeepTrack([m] { ... });
///
///
template <typename Result, typename PoolT = ThreadPool, typename Callback = std::function<Result()>>
class ThreadPoolCallbackRunnerLocal final
{
    enum TaskState
    {
        SCHEDULED = 0,
        RUNNING = 1,
        FINISHED = 2,
        CANCELLED = 3,
    };

public:
    struct Task
    {
        std::future<Result> future;
        std::atomic<TaskState> state = SCHEDULED;
    };

private:
    static_assert(
        !std::is_same_v<PoolT, GlobalThreadPool>,
        "Scheduling tasks directly on GlobalThreadPool is not allowed because it doesn't set up CurrentThread. Create a new ThreadPool "
        "(local or in SharedThreadPools.h) or use ThreadFromGlobalPool.");

    PoolT & pool;
    std::string thread_name;

    /// NOTE It will leak for a global object with long lifetime
    std::vector<std::shared_ptr<Task>> tasks;

    void cancelScheduledTasks()
    {
        for (auto & task : tasks)
        {
            TaskState expected = SCHEDULED;
            task->state.compare_exchange_strong(expected, CANCELLED);
        }
    }

    /// Set promise result for non-void callbacks
    template <typename Function, typename FunctionResult>
    static void executeCallback(std::promise<FunctionResult> & promise, Function && callback, ThreadGroupPtr thread_group, const std::string & thread_name)
    {
        /// Release callback before setting value to the promise to avoid
        /// destruction of captured resources after waitForAllToFinish returns.
        try
        {
            FunctionResult res;
            {
                ThreadGroupSwitcher switcher(thread_group, thread_name.c_str());
                res = callback();
                callback = {};
            }
            promise.set_value(std::move(res));
        }
        catch (...)
        {
            callback = {};
            promise.set_exception(std::current_exception());
        }
    }

    /// Set promise result for void callbacks
    template <typename Function>
    static void executeCallback(std::promise<void> & promise, Function && callback, ThreadGroupPtr thread_group, const std::string & thread_name)
    {
        /// Release callback before setting value to the promise to avoid
        /// destruction of captured resources after waitForAllToFinish returns.
        try
        {
            {
                ThreadGroupSwitcher switcher(thread_group, thread_name.c_str());
                callback();
                callback = {};
            }
            promise.set_value();
        }
        catch (...)
        {
            callback = {};
            promise.set_exception(std::current_exception());
        }
    }

public:
    ThreadPoolCallbackRunnerLocal(PoolT & pool_, const std::string & thread_name_)
        : pool(pool_)
        , thread_name(thread_name_)
    {
    }

    ~ThreadPoolCallbackRunnerLocal()
    {
        cancelScheduledTasks();
        waitForAllToFinish();
    }

    /// Deleted overload: Catch std::ref() and std::reference_wrapper usage at compile-time
    template <typename Fn>
    [[nodiscard]] std::shared_ptr<Task> enqueueAndGiveOwnership(
        std::reference_wrapper<Fn> callback,
        Priority priority = {},
        std::optional<uint64_t> wait_microseconds = {}) = delete;
    // If you hit this error, you're passing std::ref(lambda) or capturing by reference.
    // Change [&my_lambda] to [my_lambda] (capture by value).
    //
    // Note: This only catches std::reference_wrapper. It does NOT catch all reference
    // captures (e.g., [&local_var]). Use clang-tidy or code review for complete coverage.

    /// Adds a new task to the pool and returns it
    /// You are responsible for handling it from now on, checking its status and so on. You must implement your own waitForAllToFinish* equivalent
    /// You must ensure that all returned tasks are waited upon (i.e., their futures are completed) before the ThreadPool is destroyed.
    /// Otherwise, the task's lambda may reference a destroyed pool state, leading to undefined behavior.
    [[nodiscard]] std::shared_ptr<Task> enqueueAndGiveOwnership(Callback && callback, Priority priority = {}, std::optional<uint64_t> wait_microseconds = {})
    {
        auto promise = std::make_shared<std::promise<Result>>();
        auto task = std::make_shared<Task>();
        task->future = promise->get_future();

        auto task_func = [this, task, thread_group = CurrentThread::getGroup(), my_callback = std::move(callback), promise]() mutable -> void
        {
            TaskState expected = SCHEDULED;
            if (!task->state.compare_exchange_strong(expected, RUNNING))
            {
                if (expected == CANCELLED)
                    return;
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected state {} when running a task in {}", expected, thread_name);
            }

            SCOPE_EXIT_SAFE(
            {
                expected = RUNNING;
                if (!task->state.compare_exchange_strong(expected, FINISHED))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected state {} when finishing a task in {}", expected, thread_name);
            });

            executeCallback(*promise, std::move(my_callback), std::move(thread_group), thread_name);
        };

        try
        {
            /// Note: calling method scheduleOrThrowOnError in intentional, because we don't want to throw exceptions
            /// in critical places where this callback runner is used (e.g. loading or deletion of parts)
            if (wait_microseconds)
                pool.scheduleOrThrow(std::move(task_func), priority, *wait_microseconds);
            else
                pool.scheduleOrThrowOnError(std::move(task_func), priority);
        }
        catch (...)
        {
            promise->set_exception(std::current_exception());
            throw;
        }

        return task;
    }

    void enqueueAndKeepTrack(Callback && callback, Priority priority = {}, std::optional<uint64_t> wait_microseconds = {})
    {
        tasks.emplace_back(enqueueAndGiveOwnership(std::move(callback), priority, wait_microseconds));
    }

    static void waitForAllToFinish(std::vector<std::shared_ptr<Task>> & tasks)
    {
        for (const auto & task : tasks)
        {
            TaskState state = task->state;
            /// It can be cancelled only when waiting in dtor
            if (state == CANCELLED)
                continue;
            if (task->future.valid())
                task->future.wait();
        }
    }

    void waitForAllToFinish() { waitForAllToFinish(tasks); }

    static void waitForAllToFinishAndRethrowFirstError(std::vector<std::shared_ptr<Task>> & tasks)
    {
        waitForAllToFinish(tasks);

        for (auto & task : tasks)
        {
            /// task->future may be invalid if waitForAllToFinishAndRethrowFirstError() is called multiple times
            /// and previous call has already rethrown the exception and has not cleared tasks.
            if (task->future.valid())
                task->future.get();
        }

        tasks.clear();
    }

    void waitForAllToFinishAndRethrowFirstError() { waitForAllToFinishAndRethrowFirstError(tasks); }
};

}
