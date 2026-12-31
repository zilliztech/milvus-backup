package backup

import (
	"context"
	"errors"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
)

func newTestCollDDLTask() *collDDLTask { return &collDDLTask{logger: zap.NewNop()} }

func TestCollDDLTask_Execute(t *testing.T) {
	collRef := collref.New("db1", "coll1")

	newArgs := func(cli milvus.Grpc) (collTaskArgs, *metaBuilder) {
		builder := newMetaBuilder("task-1", "mybackup")
		return collTaskArgs{
			TaskID:      "task-1",
			Clients:     testClientsSlot(&runtimeClients{grpc: cli}),
			MetaBuilder: builder,
		}, builder
	}

	t.Run("RecordsCollectionMetadata", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, "db1", "coll1").
			Return(&milvuspb.DescribeCollectionResponse{
				CollectionID:   1,
				DbName:         "db1",
				CollectionName: "coll1",
				Schema:         &schemapb.CollectionSchema{Name: "coll1"},
				ShardsNum:      1,
			}, nil)
		cli.EXPECT().ListIndex(mock.Anything, "db1", "coll1").Return(nil, nil)
		cli.EXPECT().GetLoadingProgress(mock.Anything, "db1", "coll1").Return(int64(100), nil)
		cli.EXPECT().ShowPartitions(mock.Anything, "db1", "coll1").
			Return(&milvuspb.ShowPartitionsResponse{PartitionNames: []string{"_default"}, PartitionIDs: []int64{10}}, nil)

		args, builder := newArgs(cli)
		require.NoError(t, newCollDDLTask(collRef, args).Execute(context.Background()))
		require.Len(t, builder.data.GetCollectionBackups(), 1)
	})

	t.Run("PropagatesDescribeFailure", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, "db1", "coll1").Return(nil, errors.New("boom"))

		args, _ := newArgs(cli)
		err := newCollDDLTask(collRef, args).Execute(context.Background())
		assert.ErrorContains(t, err, "boom")
	})
}
