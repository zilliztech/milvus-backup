package backup

import (
	"context"
	"fmt"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/collref"
)

func mustMarshalCollectionInfo(t *testing.T, info *etcdpb.CollectionInfo) []byte {
	t.Helper()
	data, err := proto.Marshal(info)
	require.NoError(t, err)
	return data
}

func TestCollSchemaVersionTaskExecute(t *testing.T) {
	const rootPath = "by-dev"

	t.Run("BackfillsZeroVersionAndSkipsNonzero", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("default", "coll_zero"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbId:           1,
			DbName:         "default",
			CollectionName: "coll_zero",
			Schema:         &backuppb.CollectionSchema{Name: "coll_zero", Version: 0},
		}))
		require.NoError(t, builder.addCollection(collref.New("default", "coll_already_set"), &backuppb.CollectionBackupInfo{
			CollectionId:   2,
			DbId:           1,
			DbName:         "default",
			CollectionName: "coll_already_set",
			Schema:         &backuppb.CollectionSchema{Name: "coll_already_set", Version: 5},
		}))
		require.NoError(t, builder.addCollection(collref.New("db2", "coll_custom_db"), &backuppb.CollectionBackupInfo{
			CollectionId:   10,
			DbId:           2,
			DbName:         "db2",
			CollectionName: "coll_custom_db",
			Schema:         &backuppb.CollectionSchema{Name: "coll_custom_db", Version: 0},
		}))

		kv := &fakeKV{data: map[string][]byte{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/1", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     1,
				DbId:   1,
				Schema: &schemapb.CollectionSchema{Name: "coll_zero", Version: 3},
			}),
			// Must not be queried because coll 2 already has Version=5.
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/2", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     2,
				DbId:   1,
				Schema: &schemapb.CollectionSchema{Name: "coll_already_set", Version: 99},
			}),
			// Exact-key check: coll 10 in db 1 must not collide with coll 1 in db 1.
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/10", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     10,
				DbId:   1,
				Schema: &schemapb.CollectionSchema{Name: "other_coll", Version: 88},
			}),
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/2/10", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     10,
				DbId:   2,
				Schema: &schemapb.CollectionSchema{Name: "coll_custom_db", Version: 7},
			}),
		}}

		task := newCollSchemaVersionTask("task1", newEtcdMeta(kv, []string{"127.0.0.1:2379"}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		assert.Equal(t, []string{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/1", rootPath),
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/2/10", rootPath),
		}, kv.gotKeys)
		assert.Equal(t, int32(3), builder.collectionBackups[1].GetSchema().GetVersion())
		assert.Equal(t, int32(5), builder.collectionBackups[2].GetSchema().GetVersion())
		assert.Equal(t, int32(7), builder.collectionBackups[10].GetSchema().GetVersion())
	})

	t.Run("FallbackToLegacyCollectionKeyForDefaultDB", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("default", "legacy_coll"), &backuppb.CollectionBackupInfo{
			CollectionId:   100,
			DbId:           0,
			DbName:         "default",
			CollectionName: "legacy_coll",
			Schema:         &backuppb.CollectionSchema{Name: "legacy_coll", Version: 0},
		}))

		kv := &fakeKV{data: map[string][]byte{
			// Default db key holds a legacy tombstone; must fall back to root-coord/collection/{id}.
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/100", rootPath): _etcdTombstone,
			fmt.Sprintf("%s/meta/root-coord/collection/100", rootPath): mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     100,
				Schema: &schemapb.CollectionSchema{Name: "legacy_coll", Version: 4},
			}),
		}}

		task := newCollSchemaVersionTask("task1", newEtcdMeta(kv, []string{"127.0.0.1:2379"}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		assert.Equal(t, []string{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/1/100", rootPath),
			fmt.Sprintf("%s/meta/root-coord/collection/100", rootPath),
		}, kv.gotKeys)
		assert.Equal(t, int32(4), builder.collectionBackups[100].GetSchema().GetVersion())
	})

	t.Run("MissingCollectionInfoKeepsZero", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("db2", "missing"), &backuppb.CollectionBackupInfo{
			CollectionId:   200,
			DbId:           2,
			DbName:         "db2",
			CollectionName: "missing",
			Schema:         &backuppb.CollectionSchema{Name: "missing", Version: 0},
		}))

		kv := &fakeKV{data: map[string][]byte{}}
		task := newCollSchemaVersionTask("task1", newEtcdMeta(kv, []string{"127.0.0.1:2379"}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		assert.Equal(t, int32(0), builder.collectionBackups[200].GetSchema().GetVersion())
	})

	t.Run("SkipsEtcdWhenAllVersionsAlreadyPopulated", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("default", "coll1"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbId:           1,
			DbName:         "default",
			CollectionName: "coll1",
			Schema:         &backuppb.CollectionSchema{Name: "coll1", Version: 2},
		}))

		kv := &fakeKV{data: map[string][]byte{}}
		task := newCollSchemaVersionTask("task1", newEtcdMeta(kv, []string{"127.0.0.1:2379"}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))
		assert.Empty(t, kv.gotKeys)
	})

	t.Run("InvalidProtoReturnsError", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("db2", "corrupt"), &backuppb.CollectionBackupInfo{
			CollectionId:   300,
			DbId:           2,
			DbName:         "db2",
			CollectionName: "corrupt",
			Schema:         &backuppb.CollectionSchema{Name: "corrupt", Version: 0},
		}))

		kv := &fakeKV{data: map[string][]byte{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/2/300", rootPath): []byte("not-a-valid-proto"),
		}}
		task := newCollSchemaVersionTask("task1", newEtcdMeta(kv, []string{"127.0.0.1:2379"}), rootPath, builder)
		err := task.Execute(context.Background())
		assert.ErrorContains(t, err, "unmarshal collection info")
	})

	t.Run("UnreachableEtcdNamesEndpoint", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("default", "coll1"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbId:           1,
			DbName:         "default",
			CollectionName: "coll1",
			Schema:         &backuppb.CollectionSchema{Name: "coll1", Version: 0},
		}))

		etcd := newEtcdMeta(&downEtcd{}, []string{"127.0.0.1:2379"})
		task := newCollSchemaVersionTask("task1", etcd, rootPath, builder)
		err := task.Execute(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "127.0.0.1:2379")
	})
}
