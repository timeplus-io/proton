#include <Common/ActionBlocker.h>
#include <Common/ActionLock.h>

#include <gtest/gtest.h>

using namespace DB;

TEST(ActionLock, DefaultConstructedIsExpired)
{
    ActionLock lock;
    EXPECT_TRUE(lock.expired());
}

TEST(ActionLock, BlocksWhileAlive)
{
    ActionBlocker blocker;
    EXPECT_FALSE(blocker.isCancelled());

    {
        auto lock = blocker.cancel();
        EXPECT_FALSE(lock.expired());
        EXPECT_TRUE(blocker.isCancelled());
    }

    EXPECT_FALSE(blocker.isCancelled());
}

TEST(ActionLock, MoveTransfersOwnership)
{
    ActionBlocker blocker;
    auto lock = blocker.cancel();

    ActionLock moved(std::move(lock));
    EXPECT_TRUE(lock.expired()); /// NOLINT(bugprone-use-after-move)
    EXPECT_FALSE(moved.expired());
    EXPECT_TRUE(blocker.isCancelled());

    ActionLock assigned;
    assigned = std::move(moved);
    EXPECT_TRUE(blocker.isCancelled());

    {
        ActionLock overwritten = std::move(assigned);
        EXPECT_TRUE(blocker.isCancelled());
    }

    EXPECT_FALSE(blocker.isCancelled());
}

TEST(ActionLock, MoveAssignmentReleasesPreviousLock)
{
    ActionBlocker first;
    ActionBlocker second;

    auto lock = first.cancel();
    lock = second.cancel();

    EXPECT_FALSE(first.isCancelled());
    EXPECT_TRUE(second.isCancelled());
}

TEST(ActionLock, MergeBlocksAllUntilDestroyed)
{
    ActionBlocker first;
    ActionBlocker second;
    ActionBlocker third;

    {
        ActionLock lock;
        lock.merge(first.cancel());
        lock.merge(second.cancel());
        lock.merge(third.cancel());

        EXPECT_FALSE(lock.expired());
        EXPECT_TRUE(first.isCancelled());
        EXPECT_TRUE(second.isCancelled());
        EXPECT_TRUE(third.isCancelled());
    }

    EXPECT_FALSE(first.isCancelled());
    EXPECT_FALSE(second.isCancelled());
    EXPECT_FALSE(third.isCancelled());
}

TEST(ActionLock, MergeWithExpiredIsNoop)
{
    ActionBlocker blocker;

    ActionLock lock = blocker.cancel();
    lock.merge(ActionLock{});

    EXPECT_FALSE(lock.expired());
    EXPECT_TRUE(blocker.isCancelled());
}

TEST(ActionLock, MergedLockExpiresOnlyWhenAllBlockersDie)
{
    ActionLock lock;

    auto first = std::make_unique<ActionBlocker>();
    auto second = std::make_unique<ActionBlocker>();
    lock.merge(first->cancel());
    lock.merge(second->cancel());

    first.reset();
    EXPECT_FALSE(lock.expired());

    second.reset();
    EXPECT_TRUE(lock.expired());
}

TEST(ActionLock, MoveConstructTransfersMergedLock)
{
    ActionBlocker first;
    ActionBlocker second;

    ActionLock lock;
    lock.merge(first.cancel());
    lock.merge(second.cancel());

    {
        ActionLock moved(std::move(lock));
        EXPECT_TRUE(lock.expired()); /// NOLINT(bugprone-use-after-move)
        EXPECT_FALSE(moved.expired());
        EXPECT_TRUE(first.isCancelled());
        EXPECT_TRUE(second.isCancelled());
    }

    EXPECT_FALSE(first.isCancelled());
    EXPECT_FALSE(second.isCancelled());
}

TEST(ActionLock, MoveAssignmentReleasesEveryMergedBlocker)
{
    ActionBlocker first;
    ActionBlocker second;
    ActionBlocker third;

    ActionLock lock;
    lock.merge(first.cancel());
    lock.merge(second.cancel());

    lock = third.cancel();

    EXPECT_FALSE(first.isCancelled());
    EXPECT_FALSE(second.isCancelled());
    EXPECT_TRUE(third.isCancelled());
    EXPECT_FALSE(lock.expired());
}
