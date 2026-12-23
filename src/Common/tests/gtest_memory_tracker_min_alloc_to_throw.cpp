#if !defined(SANITIZER)

#include <gtest/gtest.h>

#include <limits>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTracker.h>

using namespace DB;

/// NOLINTBEGIN

namespace
{

void __attribute__((noinline)) useMisterPointer(void * p)
{
    __asm__ volatile("" : : "r"(p) : "memory");
}

/// Allocate 64MB which is bigger than max_untracked_memory
constexpr int allocation_size = 1024 * 1024 * 64;

/// Restores the global hard limit and the operator-new throw threshold on scope exit.
struct MemoryLimitGuard
{
    Int64 prev_hard_limit;
    MemoryLimitGuard() : prev_hard_limit(total_memory_tracker.getHardLimit()) { }
    ~MemoryLimitGuard()
    {
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(0);
        total_memory_tracker.setHardLimit(prev_hard_limit);
    }
};

/// Set hard limit just above the current amount so the next big allocation overshoots.
void clampHardLimitJustAboveCurrent()
{
    MainThreadStatus::getInstance();
    CurrentThread::flushUntrackedMemory();
    total_memory_tracker.setHardLimit(total_memory_tracker.get() + 1024);
}

}

TEST(MemoryTrackerMinAllocToThrow, DisabledDoesNotRefuseLargeNew)
{
    MemoryLimitGuard guard;

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(0);
    clampHardLimitJustAboveCurrent();

    char * ptr = new char[allocation_size];
    useMisterPointer(ptr);
    *ptr = 'a';
    delete[] ptr;
}

TEST(MemoryTrackerMinAllocToThrow, RefusesLargeNewPastLimit)
{
    MemoryLimitGuard guard;

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1ULL << 20);
    clampHardLimitJustAboveCurrent();

    EXPECT_THROW(
        {
            char * ptr = new char[allocation_size];
            useMisterPointer(ptr);
        },
        DB::Exception);
}

TEST(MemoryTrackerMinAllocToThrow, DoesNotAffectExplicitAllocPath)
{
    MemoryLimitGuard guard;

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1ULL << 30);
    clampHardLimitJustAboveCurrent();

    EXPECT_THROW({ std::ignore = CurrentMemoryTracker::alloc(allocation_size); }, DB::Exception);
}

TEST(MemoryTrackerMinAllocToThrow, DoesNotAffectNoThrowNew)
{
    MemoryLimitGuard guard;

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1ULL << 20);
    clampHardLimitJustAboveCurrent();

    char * ptr = new (std::nothrow) char[allocation_size];
    EXPECT_NE(ptr, nullptr);
    useMisterPointer(ptr);
    if (ptr)
        *ptr = 'a';
    delete[] ptr;
}

TEST(MemoryTrackerMinAllocToThrow, RespectsLockMemoryExceptionInThread)
{
    MemoryLimitGuard guard;

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1ULL << 20);
    clampHardLimitJustAboveCurrent();

    LockMemoryExceptionInThread block(VariableContext::Global);
    char * ptr = new char[allocation_size];
    useMisterPointer(ptr);
    *ptr = 'a';
    delete[] ptr;
}

TEST(MemoryTrackerMinAllocToThrow, SetterGetterRoundTrip)
{
    EXPECT_EQ(CurrentMemoryTracker::getMinAllocationSizeBytesToThrow(), 0u);

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1ULL << 20);
    EXPECT_EQ(CurrentMemoryTracker::getMinAllocationSizeBytesToThrow(), 1ULL << 20);

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(0);
    EXPECT_EQ(CurrentMemoryTracker::getMinAllocationSizeBytesToThrow(), 0u);
}

/// NOLINTEND

#endif
