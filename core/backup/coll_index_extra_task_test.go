package backup

import (
	"context"
	"fmt"
	"testing"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/collref"
)

func mustMarshalFieldIndex(t *testing.T, idx *indexpb.FieldIndex) []byte {
	data, err := proto.Marshal(idx)
	require.NoError(t, err)
	return data
}

func TestCollIndexExtraTaskExecute(t *testing.T) {
	const rootPath = "by-dev"

	newBuilder := func() *metaBuilder {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("db1", "coll1"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbName:         "db1",
			CollectionName: "coll1",
			IndexInfos:     []*backuppb.IndexInfo{{IndexId: 100, FieldName: "vec", IndexName: "vec_idx"}},
		}))

		return builder
	}

	t.Run("ScopesToBackupCollections", func(t *testing.T) {
		builder := newBuilder()
		kv := &fakeKV{data: map[string][]byte{
			// backed-up collection, matching index -> merged
			fmt.Sprintf("%s/meta/field-index/1/100", rootPath): mustMarshalFieldIndex(t, &indexpb.FieldIndex{
				IndexInfo:  &indexpb.IndexInfo{CollectionID: 1, IndexID: 100, FieldID: 5},
				CreateTime: 123,
			}),
			// deleted index of the backed-up collection -> skipped
			fmt.Sprintf("%s/meta/field-index/1/101", rootPath): mustMarshalFieldIndex(t, &indexpb.FieldIndex{
				IndexInfo: &indexpb.IndexInfo{CollectionID: 1, IndexID: 101},
				Deleted:   true,
			}),
			// index of a collection NOT in this backup -> must not be fetched,
			// otherwise it would have no matching IndexInfo and fail.
			fmt.Sprintf("%s/meta/field-index/999/200", rootPath): mustMarshalFieldIndex(t, &indexpb.FieldIndex{
				IndexInfo: &indexpb.IndexInfo{CollectionID: 999, IndexID: 200},
			}),
		}}

		task := newCollIndexExtraTask("task1", newEtcdMeta(kv, []string{"localhost:2379"}), rootPath, builder)
		require.NoError(t, task.Execute(context.Background()))

		indexes := builder.collectionBackups[1].GetIndexInfos()
		require.Len(t, indexes, 1)
		assert.Equal(t, int64(5), indexes[0].GetFieldId())
		assert.Equal(t, uint64(123), indexes[0].GetCreateTime())
	})

	t.Run("UnreachableEtcdNamesEndpoint", func(t *testing.T) {
		etcd := newEtcdMeta(&downEtcd{}, []string{"127.0.0.1:2379"})

		task := newCollIndexExtraTask("task1", etcd, rootPath, newBuilder())
		err := task.Execute(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "127.0.0.1:2379")
	})
}
