#include <Core/Streaming/DataStreamSemantic.h>

#include <gtest/gtest.h>

using namespace DB::Streaming;

// ============================================================
// StorageSemantic enum sanity
// ============================================================

TEST(StorageSemantic, EnumValuesDistinct)
{
    EXPECT_NE(StorageSemantic::Append, StorageSemantic::Changelog);
    EXPECT_NE(StorageSemantic::Changelog, StorageSemantic::ChangelogKV);
    EXPECT_NE(StorageSemantic::ChangelogKV, StorageSemantic::VersionedKV);
    EXPECT_NE(StorageSemantic::VersionedKV, StorageSemantic::NativeKV);
}

TEST(StorageSemantic, AppendIsZero)
{
    EXPECT_EQ(static_cast<uint8_t>(StorageSemantic::Append), 0u);
}

// ============================================================
// DataStreamSemanticEx default construction
// ============================================================

TEST(DataStreamSemanticEx, DefaultIsAppendStreaming)
{
    DataStreamSemanticEx ds;
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Append);
    EXPECT_FALSE(ds.storage_semantic.has_value());
    EXPECT_TRUE(ds.streaming);
}

// ============================================================
// attachStorageSemantic
// ============================================================

TEST(DataStreamSemanticEx, AttachAppend_GivesAppendDataStream)
{
    DataStreamSemanticEx ds;
    ds.attachStorageSemantic(StorageSemantic::Append);
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Append);
    EXPECT_TRUE(ds.storage_semantic.has_value());
    EXPECT_EQ(ds.storage_semantic.value(), StorageSemantic::Append);
}

TEST(DataStreamSemanticEx, AttachChangelog_GivesChangelogDataStream)
{
    DataStreamSemanticEx ds;
    ds.attachStorageSemantic(StorageSemantic::Changelog);
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Changelog);
}

TEST(DataStreamSemanticEx, AttachChangelogKV_GivesChangelogDataStream)
{
    DataStreamSemanticEx ds;
    ds.attachStorageSemantic(StorageSemantic::ChangelogKV);
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Changelog);
}

TEST(DataStreamSemanticEx, AttachVersionedKV_GivesAppendDataStream)
{
    DataStreamSemanticEx ds;
    ds.attachStorageSemantic(StorageSemantic::VersionedKV);
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Append);
}

TEST(DataStreamSemanticEx, AttachNativeKV_GivesAppendDataStream)
{
    DataStreamSemanticEx ds;
    ds.attachStorageSemantic(StorageSemantic::NativeKV);
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Append);
}

// ============================================================
// hasStorageSemantic
// ============================================================

TEST(DataStreamSemanticEx, HasStorageSemantic_TrueAfterAttach)
{
    DataStreamSemanticEx ds;
    ds.attachStorageSemantic(StorageSemantic::VersionedKV);
    EXPECT_TRUE(ds.hasStorageSemantic(StorageSemantic::VersionedKV));
    EXPECT_FALSE(ds.hasStorageSemantic(StorageSemantic::NativeKV));
}

TEST(DataStreamSemanticEx, HasStorageSemantic_FalseWhenNoStorage)
{
    DataStreamSemanticEx ds;
    EXPECT_FALSE(ds.hasStorageSemantic(StorageSemantic::Append));
}

// ============================================================
// Constructors
// ============================================================

TEST(DataStreamSemanticEx, ConstructFromDataStreamSemantic)
{
    DataStreamSemanticEx ds(DataStreamSemantic::Changelog);
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Changelog);
    EXPECT_FALSE(ds.storage_semantic.has_value());
}

TEST(DataStreamSemanticEx, ConstructFromStorageSemantic_Changelog)
{
    DataStreamSemanticEx ds(StorageSemantic::Changelog);
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Changelog);
    EXPECT_TRUE(ds.hasStorageSemantic(StorageSemantic::Changelog));
}

// ============================================================
// operator==
// ============================================================

TEST(DataStreamSemanticEx, EqualityWithDataStreamSemantic)
{
    DataStreamSemanticEx ds;
    EXPECT_TRUE(ds == DataStreamSemantic::Append);
    EXPECT_FALSE(ds == DataStreamSemantic::Changelog);
}

TEST(DataStreamSemanticEx, EqualityBetweenTwoEx)
{
    DataStreamSemanticEx a(DataStreamSemantic::Changelog);
    DataStreamSemanticEx b(DataStreamSemantic::Changelog);
    EXPECT_TRUE(a == b);

    DataStreamSemanticEx c(DataStreamSemantic::Append);
    EXPECT_FALSE(a == c);
}

// ============================================================
// toStorageSemantic
// ============================================================

TEST(DataStreamSemanticEx, ToStorageSemantic_WithStorageSemantic)
{
    DataStreamSemanticEx ds(StorageSemantic::VersionedKV);
    EXPECT_EQ(ds.toStorageSemantic(), StorageSemantic::VersionedKV);
}

TEST(DataStreamSemanticEx, ToStorageSemantic_WithoutStorageSemantic_UsesDataStream)
{
    DataStreamSemanticEx ds(DataStreamSemantic::Append);
    /// Falls back to static_cast<StorageSemantic>(DataStreamSemantic::Append) == StorageSemantic::Append
    EXPECT_EQ(ds.toStorageSemantic(), StorageSemantic::Append);
}

// ============================================================
// Free helper functions
// ============================================================

TEST(DataStreamSemanticHelpers, IsNativeKVStorage)
{
    DataStreamSemanticEx ds(StorageSemantic::NativeKV);
    EXPECT_TRUE(isNativeKVStorage(ds));
    EXPECT_FALSE(isVersionedKVStorage(ds));
    EXPECT_FALSE(isChangelogKVStorage(ds));
    EXPECT_FALSE(isChangelogStorage(ds));
    EXPECT_FALSE(isAppendStorage(ds));
}

TEST(DataStreamSemanticHelpers, IsVersionedKVStorage)
{
    DataStreamSemanticEx ds(StorageSemantic::VersionedKV);
    EXPECT_FALSE(isNativeKVStorage(ds));
    EXPECT_TRUE(isVersionedKVStorage(ds));
    EXPECT_FALSE(isChangelogKVStorage(ds));
    EXPECT_FALSE(isChangelogStorage(ds));
    EXPECT_FALSE(isAppendStorage(ds));
}

TEST(DataStreamSemanticHelpers, IsChangelogKVStorage)
{
    DataStreamSemanticEx ds(StorageSemantic::ChangelogKV);
    EXPECT_FALSE(isNativeKVStorage(ds));
    EXPECT_FALSE(isVersionedKVStorage(ds));
    EXPECT_TRUE(isChangelogKVStorage(ds));
    EXPECT_FALSE(isChangelogStorage(ds));
    EXPECT_FALSE(isAppendStorage(ds));
}

TEST(DataStreamSemanticHelpers, IsChangelogStorage)
{
    DataStreamSemanticEx ds(StorageSemantic::Changelog);
    EXPECT_FALSE(isNativeKVStorage(ds));
    EXPECT_FALSE(isVersionedKVStorage(ds));
    EXPECT_FALSE(isChangelogKVStorage(ds));
    EXPECT_TRUE(isChangelogStorage(ds));
    EXPECT_FALSE(isAppendStorage(ds));
}

TEST(DataStreamSemanticHelpers, IsAppendStorage)
{
    DataStreamSemanticEx ds(StorageSemantic::Append);
    EXPECT_FALSE(isNativeKVStorage(ds));
    EXPECT_FALSE(isVersionedKVStorage(ds));
    EXPECT_FALSE(isChangelogKVStorage(ds));
    EXPECT_FALSE(isChangelogStorage(ds));
    EXPECT_TRUE(isAppendStorage(ds));
}

TEST(DataStreamSemanticHelpers, IsKeyValueStorage_NativeKVAndVersionedKV)
{
    EXPECT_TRUE(isKeyValueStorage(DataStreamSemanticEx(StorageSemantic::NativeKV)));
    EXPECT_TRUE(isKeyValueStorage(DataStreamSemanticEx(StorageSemantic::VersionedKV)));
    EXPECT_FALSE(isKeyValueStorage(DataStreamSemanticEx(StorageSemantic::Changelog)));
    EXPECT_FALSE(isKeyValueStorage(DataStreamSemanticEx(StorageSemantic::ChangelogKV)));
    EXPECT_FALSE(isKeyValueStorage(DataStreamSemanticEx(StorageSemantic::Append)));
}

TEST(DataStreamSemanticHelpers, IsKeyedStorage_MutableVersionedAndChangelogKV)
{
    EXPECT_TRUE(isKeyedStorage(DataStreamSemanticEx(StorageSemantic::NativeKV)));
    EXPECT_TRUE(isKeyedStorage(DataStreamSemanticEx(StorageSemantic::VersionedKV)));
    EXPECT_TRUE(isKeyedStorage(DataStreamSemanticEx(StorageSemantic::ChangelogKV)));
    EXPECT_FALSE(isKeyedStorage(DataStreamSemanticEx(StorageSemantic::Changelog)));
    EXPECT_FALSE(isKeyedStorage(DataStreamSemanticEx(StorageSemantic::Append)));
}

TEST(DataStreamSemanticHelpers, IsChangelogDataStream)
{
    DataStreamSemanticEx changelog(DataStreamSemantic::Changelog);
    DataStreamSemanticEx append(DataStreamSemantic::Append);
    EXPECT_TRUE(isChangelogDataStream(changelog));
    EXPECT_FALSE(isChangelogDataStream(append));
}

TEST(DataStreamSemanticHelpers, IsAppendDataStream)
{
    DataStreamSemanticEx changelog(DataStreamSemantic::Changelog);
    DataStreamSemanticEx append(DataStreamSemantic::Append);
    EXPECT_FALSE(isAppendDataStream(changelog));
    EXPECT_TRUE(isAppendDataStream(append));
}

TEST(DataStreamSemanticHelpers, AssignmentFromDataStreamSemantic)
{
    DataStreamSemanticEx ds;
    ds = DataStreamSemantic::Changelog;
    EXPECT_EQ(ds.semantic, DataStreamSemantic::Changelog);
}
