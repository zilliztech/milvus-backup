package backup

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/task"
)

type stubDataExecutor struct {
	fn  func(context.Context) error
	ran atomic.Bool
}

func (s *stubDataExecutor) Execute(ctx context.Context) error {
	s.ran.Store(true)
	if s.fn != nil {
		return s.fn(ctx)
	}
	return nil
}

func (s *stubDataExecutor) Meter() task.Meter {
	return task.Meter{Unit: task.UnitBytes}
}

func TestBuildCollectionNode(t *testing.T) {
	newArgs := func(cli milvus.Grpc) collTaskArgs {
		return collTaskArgs{
			TaskID:      "task-1",
			Clients:     testClientsSlot(&runtimeClients{grpc: cli, gcCtrl: &emptyGCCtrl{}}),
			MetaBuilder: newMetaBuilder("task-1", "mybackup"),
			Throttling: concurrencyThrottling{
				CollConcurrency: 4,
				DDLSem:          task.NewSem("ddl", 4, 1),
				DMLSem:          task.NewSem("dml", 4, 1),
			},
		}
	}

	succeedDDL := func(cli *milvus.MockGrpc, refs []collref.Name) {
		for i, ref := range refs {
			cli.EXPECT().DescribeCollection(mock.Anything, ref.DBName(), ref.CollName()).
				Return(&milvuspb.DescribeCollectionResponse{
					CollectionID:   int64(i + 1),
					DbName:         ref.DBName(),
					CollectionName: ref.CollName(),
					Schema:         &schemapb.CollectionSchema{Name: ref.CollName()},
					ShardsNum:      1,
				}, nil).Maybe()
			cli.EXPECT().ListIndex(mock.Anything, ref.DBName(), ref.CollName()).Return(nil, nil).Maybe()
			cli.EXPECT().GetLoadingProgress(mock.Anything, ref.DBName(), ref.CollName()).Return(int64(100), nil).Maybe()
			cli.EXPECT().ShowPartitions(mock.Anything, ref.DBName(), ref.CollName()).
				Return(&milvuspb.ShowPartitionsResponse{PartitionNames: []string{"_default"}, PartitionIDs: []int64{10}}, nil).Maybe()
		}
	}

	refs := []collref.Name{collref.New("db1", "coll_a"), collref.New("db1", "coll_b")}

	t.Run("BulkFlushFailureLeavesDMLPendingWithoutSideEffects", func(t *testing.T) {
		errFlush := errors.New("flush all boom")
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().FlushAll(mock.Anything).Return(nil, errFlush).Once()
		succeedDDL(cli, refs)

		dataTasks := map[collref.Name]*stubDataExecutor{
			refs[0]: {},
			refs[1]: {},
		}
		node, err := buildCollectionNode(StrategyBulkFlush, "copy", refs, newArgs(cli),
			func(ref collref.Name, _ collTaskArgs) task.Executor { return dataTasks[ref] })
		require.NoError(t, err)

		tree, err := task.NewTree(node)
		require.NoError(t, err)

		err = tree.Run(context.Background())
		require.ErrorIs(t, err, errFlush)

		for _, ref := range refs {
			assert.False(t, dataTasks[ref].ran.Load())
		}

		snap := tree.Snapshot()
		assert.Equal(t, task.StateFailed, snap.State)
		// dml branch: [flush-all (Failed, Slow), copy (Pending)]
		dmlBranch := snap.Children[1]
		assert.Equal(t, "dml", dmlBranch.Name)
		assert.Equal(t, task.StateFailed, dmlBranch.Children[0].State)
		assert.True(t, dmlBranch.Children[0].Slow)
		assert.Nil(t, dmlBranch.Children[0].Meter)
		assert.Equal(t, task.StatePending, dmlBranch.Children[1].State)
	})

	t.Run("SerialFlushLetsIndependentCollectionStartDataBeforeSlowSiblingFlush", func(t *testing.T) {
		releaseBFlush := make(chan struct{})

		cli := milvus.NewMockGrpc(t)
		succeedDDL(cli, refs)
		cli.EXPECT().Flush(mock.Anything, "db1", "coll_a").Return(&milvuspb.FlushResponse{}, nil).Once()
		cli.EXPECT().Flush(mock.Anything, "db1", "coll_b").RunAndReturn(func(context.Context, string, string) (*milvuspb.FlushResponse, error) {
			<-releaseBFlush
			return &milvuspb.FlushResponse{}, nil
		}).Once()

		dataTasks := map[collref.Name]*stubDataExecutor{
			refs[0]: {fn: func(context.Context) error {
				close(releaseBFlush)
				return nil
			}},
			refs[1]: {},
		}

		node, err := buildCollectionNode(StrategySerialFlush, "copy", refs, newArgs(cli),
			func(ref collref.Name, _ collTaskArgs) task.Executor { return dataTasks[ref] })
		require.NoError(t, err)

		tree, err := task.NewTree(node)
		require.NoError(t, err)

		require.NoError(t, tree.Run(context.Background()))
		assert.True(t, dataTasks[refs[0]].ran.Load())
		assert.True(t, dataTasks[refs[1]].ran.Load())

		snap := tree.Snapshot()
		dmlBranch := snap.Children[1]
		assert.Equal(t, "dml", dmlBranch.Name)
		assert.True(t, dmlBranch.Children[0].Children[0].Slow) // coll_a flush
		assert.Nil(t, dmlBranch.Children[0].Children[0].Meter)
	})

	t.Run("SkipFlushAndMetaOnlyTopologies", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		succeedDDL(cli, refs)

		var skipCount atomic.Int32
		skipNode, err := buildCollectionNode(StrategySkipFlush, "copy", refs, newArgs(cli),
			func(collref.Name, collTaskArgs) task.Executor {
				return &stubDataExecutor{fn: func(context.Context) error {
					skipCount.Add(1)
					return nil
				}}
			})
		require.NoError(t, err)
		skipTree, err := task.NewTree(skipNode)
		require.NoError(t, err)
		require.NoError(t, skipTree.Run(context.Background()))
		assert.EqualValues(t, 2, skipCount.Load())
		assert.Len(t, skipTree.Snapshot().Children, 2) // ddl + dml (no flush)

		metaNode, err := buildCollectionNode(StrategyMetaOnly, "copy", refs, newArgs(cli), nil)
		require.NoError(t, err)
		metaTree, err := task.NewTree(metaNode)
		require.NoError(t, err)
		require.NoError(t, metaTree.Run(context.Background()))
		assert.False(t, metaTree.Snapshot().Slow)
		assert.Len(t, metaTree.Snapshot().Children, 1) // ddl only
	})

	t.Run("EmptyCollectionsOnlyMountsFlushAllForBulkFlush", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().FlushAll(mock.Anything).Return(&milvuspb.FlushAllResponse{}, nil).Once()

		bulkNode, err := buildCollectionNode(StrategyBulkFlush, "copy", nil, newArgs(cli), nil)
		require.NoError(t, err)
		require.NotNil(t, bulkNode)
		tree, err := task.NewTree(bulkNode)
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))

		for _, s := range []Strategy{StrategyMetaOnly, StrategySkipFlush, StrategySerialFlush} {
			node, err := buildCollectionNode(s, "copy", nil, newArgs(cli), nil)
			require.NoError(t, err)
			assert.Nil(t, node)
		}
	})
}
