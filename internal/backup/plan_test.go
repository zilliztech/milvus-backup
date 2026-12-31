package backup

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func testClientsSlot(c *runtimeClients) task.SlotReader[*runtimeClients] {
	slot := task.NewSlot[*runtimeClients]("milvus-clients")
	slot.Writer().Set(c)
	return slot.Reader()
}

type recordingGCCtrl struct {
	events *[]string
}

func (g *recordingGCCtrl) PauseGC(context.Context) {
	*g.events = append(*g.events, "pause-gc")
}

func (g *recordingGCCtrl) ResumeGC(context.Context) {
	*g.events = append(*g.events, "resume-gc")
}

func (g *recordingGCCtrl) PauseCollectionGC(context.Context, int64)  {}
func (g *recordingGCCtrl) ResumeCollectionGC(context.Context, int64) {}

func TestPlan(t *testing.T) {
	childNamesAndRoles := func(snap task.NodeSnapshot) ([]string, map[string]task.Role) {
		names := make([]string, len(snap.Children))
		roles := make(map[string]task.Role, len(snap.Children))
		for i, c := range snap.Children {
			names[i] = c.Name
			roles[c.Name] = c.Role
		}
		return names, roles
	}

	t.Run("SetupWorkTeardownOrderAndTreeStructure", func(t *testing.T) {
		var events []string
		gc := &recordingGCCtrl{events: &events}

		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().HasFeature(milvus.DescribeDatabase).Return(true).Once()
		cli.EXPECT().DescribeDatabase(mock.Anything, "default").
			Run(func(context.Context, string) { events = append(events, "describe-db") }).
			Return(&milvuspb.DescribeDatabaseResponse{DbID: 1, DbName: "default"}, nil).Once()
		cli.EXPECT().DescribeCollection(mock.Anything, "default", "c1").Return(&milvuspb.DescribeCollectionResponse{
			CollectionID:   10,
			DbId:           1,
			DbName:         "default",
			CollectionName: "c1",
			Schema:         &schemapb.CollectionSchema{Name: "c1"},
			ShardsNum:      1,
		}, nil).Once()
		cli.EXPECT().ListIndex(mock.Anything, "default", "c1").Return(nil, nil).Once()
		cli.EXPECT().GetLoadingProgress(mock.Anything, milvus.GetLoadingProgressInput{
			DB:             "default",
			CollectionName: "c1",
		}).Return(int64(100), nil).Once()
		cli.EXPECT().ShowPartitions(mock.Anything, "default", "c1").Return(&milvuspb.ShowPartitionsResponse{
			PartitionNames: []string{"_default"}, PartitionIDs: []int64{100},
		}, nil).Once()
		cli.EXPECT().BackupRBAC(mock.Anything).Return(&milvuspb.BackupRBACMetaResponse{}, nil).Once()
		cli.EXPECT().Close().Run(func() { events = append(events, "close-grpc") }).Return(nil).Once()

		kv := &fakeKV{data: map[string][]byte{
			"by-dev/meta/root-coord/database/collection-info/1/10": mustMarshalCollectionInfo(t, &etcdpb.CollectionInfo{
				ID:     10,
				DbId:   1,
				Schema: &schemapb.CollectionSchema{Name: "c1", Version: 6},
			}),
		}}

		backupCli := newLocalTestClient(t)
		backupDir := t.TempDir() + "/"
		params := cfg.New()
		params.Backup.Concurrency.Collections.Val = 4
		params.Milvus.Etcd.RootPath.Val = "by-dev"

		root, err := Plan(PlanArgs{
			TaskID: "task-1",
			Option: Option{
				BackupName:       "my_bak",
				PauseGC:          true,
				BackupRBAC:       true,
				BackupIndexExtra: true,
			},
			Discovery: Discovery{
				MilvusVersion: "2.6.0",
				Format:        meta.FormatBinlog,
				Strategy:      StrategyMetaOnly,
				DBNames:       []string{"default"},
				Collections:   []collref.Name{collref.New("default", "c1")},
			},
			BackupStorage: backupCli,
			BackupDir:     backupDir,
			Params:        params,
			newClients: func(context.Context) (*runtimeClients, error) {
				events = append(events, "init-clients")
				return &runtimeClients{
					grpc:   cli,
					etcd:   newEtcdMeta(kv, []string{"127.0.0.1:2379"}),
					gcCtrl: gc,
				}, nil
			},
		})
		require.NoError(t, err)

		tree, err := task.NewTree(root)
		require.NoError(t, err)

		pre := tree.Snapshot()
		assert.Equal(t, "name=my_bak, format=binlog, strategy=meta_only", pre.Desc)
		assert.Equal(t, "my_bak", pre.Labels[LabelBackupName])
		names, roles := childNamesAndRoles(pre)
		assert.Equal(t, []string{
			"init-clients", "pause-gc",
			"databases", "collections", "rbac", "index-extra", "dynamic-fields", "schema-versions", "write-meta",
			"resume-gc", "close-clients",
		}, names)
		assert.Equal(t, task.RoleSetup, roles["init-clients"])
		assert.Equal(t, task.RoleSetup, roles["pause-gc"])
		assert.Equal(t, task.RoleWork, roles["write-meta"])
		assert.Equal(t, task.RoleTeardown, roles["resume-gc"])
		assert.Equal(t, task.RoleTeardown, roles["close-clients"])

		require.NoError(t, tree.Run(context.Background()))
		assert.Equal(t, []string{"init-clients", "pause-gc", "describe-db", "resume-gc", "close-grpc"}, events)

		info, err := meta.Read(context.Background(), backupCli, backupDir)
		require.NoError(t, err)
		assert.Equal(t, "my_bak", info.GetName())
		require.Len(t, info.GetCollectionBackups(), 1)
		assert.Equal(t, int32(6), info.GetCollectionBackups()[0].GetSchema().GetVersion())
	})

	t.Run("TeardownRunsOnFailureAndSkipsResumeWhenInitClientsFails", func(t *testing.T) {
		// Case 1: body fails -> resume-gc and close-clients both run.
		var events []string
		gc := &recordingGCCtrl{events: &events}
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().HasFeature(milvus.DescribeDatabase).Return(true).Once()
		cli.EXPECT().DescribeDatabase(mock.Anything, "default").Return(nil, errors.New("db boom")).Once()
		cli.EXPECT().Close().Run(func() { events = append(events, "close-grpc") }).Return(nil).Once()

		root, err := Plan(PlanArgs{
			TaskID: "task-1",
			Option: Option{BackupName: "my_bak", PauseGC: true},
			Discovery: Discovery{
				Format:   meta.FormatBinlog,
				Strategy: StrategyMetaOnly,
				DBNames:  []string{"default"},
			},
			Params: cfg.New(),
			newClients: func(context.Context) (*runtimeClients, error) {
				events = append(events, "init-clients")
				return &runtimeClients{grpc: cli, gcCtrl: gc}, nil
			},
		})
		require.NoError(t, err)
		tree, err := task.NewTree(root)
		require.NoError(t, err)

		err = tree.Run(context.Background())
		assert.ErrorContains(t, err, "db boom")
		assert.Equal(t, []string{"init-clients", "pause-gc", "resume-gc", "close-grpc"}, events)

		// Case 2: init-clients fails -> teardown no-ops without adding ErrSlotUnset.
		initErr := errors.New("dial failed")
		root2, err := Plan(PlanArgs{
			TaskID: "task-2",
			Option: Option{BackupName: "my_bak", PauseGC: true},
			Discovery: Discovery{
				Format:   meta.FormatBinlog,
				Strategy: StrategyMetaOnly,
				DBNames:  []string{"default"},
			},
			Params: cfg.New(),
			newClients: func(context.Context) (*runtimeClients, error) {
				return nil, initErr
			},
		})
		require.NoError(t, err)
		tree2, err := task.NewTree(root2)
		require.NoError(t, err)

		err = tree2.Run(context.Background())
		require.ErrorIs(t, err, initErr)
		assert.NotErrorIs(t, err, task.ErrSlotUnset)
	})

	t.Run("SnapshotFormatOmitsPauseGCAndDynamicFields", func(t *testing.T) {
		minioCfg := storage.Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "b"}
		milvusCli := storagetest.NewMockClient(t)
		milvusCli.EXPECT().Config().Return(minioCfg)
		backupCli := storagetest.NewMockClient(t)
		backupCli.EXPECT().Config().Return(minioCfg)

		params := cfg.New()
		params.Backup.Concurrency.Collections.Val = 4

		root, err := Plan(PlanArgs{
			TaskID: "task-snap",
			Option: Option{
				BackupName:       "snap_bak",
				PauseGC:          true,
				BackupIndexExtra: true,
			},
			Discovery: Discovery{
				Format:      meta.FormatSnapshot,
				Strategy:    StrategyBulkFlush,
				DBNames:     []string{"default"},
				Collections: []collref.Name{collref.New("default", "c1")},
			},
			MilvusStorage: milvusCli,
			BackupStorage: backupCli,
			BackupDir:     "backup/snap_bak/",
			Params:        params,
			newClients:    func(context.Context) (*runtimeClients, error) { return &runtimeClients{}, nil },
		})
		require.NoError(t, err)

		tree, err := task.NewTree(root)
		require.NoError(t, err)
		snap := tree.Snapshot()
		assert.Equal(t, "name=snap_bak, format=snapshot, strategy=bulk_flush", snap.Desc)
		names, _ := childNamesAndRoles(snap)
		assert.Equal(t, []string{
			"init-clients",
			"databases", "collections", "index-extra", "schema-versions", "write-meta",
			"close-clients",
		}, names)
	})
}

func TestPlan_RPCChannelPOS(t *testing.T) {
	runPlan := func(t *testing.T, hasReplicate bool, cli *milvus.MockGrpc) *backuppb.BackupInfo {
		t.Helper()
		backupCli := newLocalTestClient(t)
		backupDir := t.TempDir() + "/"
		params := cfg.New()
		params.Milvus.Replicate.RPCChannelName.Val = "by-dev-replicate-msg"

		root, err := Plan(PlanArgs{
			TaskID: "task1",
			Option: Option{BackupName: "backup1"},
			Discovery: Discovery{
				Format:              meta.FormatBinlog,
				Strategy:            StrategyMetaOnly,
				HasReplicateMessage: hasReplicate,
			},
			BackupStorage: backupCli,
			BackupDir:     backupDir,
			Params:        params,
			newClients: func(context.Context) (*runtimeClients, error) {
				return &runtimeClients{grpc: cli, gcCtrl: &emptyGCCtrl{}}, nil
			},
		})
		require.NoError(t, err)
		tree, err := task.NewTree(root)
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))

		info, err := meta.Read(context.Background(), backupCli, backupDir)
		require.NoError(t, err)
		return info
	}

	t.Run("SkipWhenFeatureNotSupported", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().Close().Return(nil).Once()

		info := runPlan(t, false, cli)
		assert.Nil(t, info.GetRpcChannelInfo())
	})

	t.Run("RecordsPositionWhenSupported", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().ReplicateMessage(mock.Anything, "by-dev-replicate-msg").Return("pos123", nil).Once()
		cli.EXPECT().Close().Return(nil).Once()

		info := runPlan(t, true, cli)
		require.NotNil(t, info.GetRpcChannelInfo())
		assert.Equal(t, "by-dev-replicate-msg", info.GetRpcChannelInfo().GetName())
		assert.Equal(t, "pos123", info.GetRpcChannelInfo().GetPosition())
	})

	t.Run("SoftFailsWithWarningOnError", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().ReplicateMessage(mock.Anything, "by-dev-replicate-msg").Return("", errors.New("connection refused")).Once()
		cli.EXPECT().Close().Return(nil).Once()

		info := runPlan(t, true, cli)
		assert.Nil(t, info.GetRpcChannelInfo())
	})
}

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
			cli.EXPECT().GetLoadingProgress(mock.Anything, milvus.GetLoadingProgressInput{
				DB:             ref.DBName(),
				CollectionName: ref.CollName(),
			}).Return(int64(100), nil).Maybe()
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
