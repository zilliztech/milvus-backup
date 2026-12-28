package backup

import (
	"context"
	"errors"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/filter"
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

func TestTask_ExecuteInitClientFailure(t *testing.T) {
	params := cfg.New()
	params.Milvus.Grpc.TLSMode.Val = cfg.TLSMutual

	err := NewTask(TaskArgs{Params: params}).Execute(context.Background())
	assert.ErrorContains(t, err, "client: load client cert")
}

func TestDiscover(t *testing.T) {
	ctx := context.Background()

	t.Run("ResolvesMultiDBAndExcludesExternalCollections", func(t *testing.T) {
		externalResp := &milvuspb.DescribeCollectionResponse{
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{Name: "id", ExternalField: "id"},
			}},
		}
		normalResp := &milvuspb.DescribeCollectionResponse{
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{Name: "id"},
			}},
		}

		mockGrpc := milvus.NewMockGrpc(t)
		mockGrpc.EXPECT().GetVersion(ctx).Return("2.6.0", nil).Once()
		mockGrpc.EXPECT().HasFeature(milvus.Snapshot).Return(false).Once()
		mockGrpc.EXPECT().HasFeature(milvus.FlushAll).Return(true).Once()
		mockGrpc.EXPECT().HasFeature(milvus.MultiDatabase).Return(true).Once()
		mockGrpc.EXPECT().ListDatabases(ctx).Return([]string{"db1", "db2"}, nil).Once()
		mockGrpc.EXPECT().ListCollections(ctx, "db1").Return(&milvuspb.ShowCollectionsResponse{
			CollectionNames: []string{"coll1", "ext1"},
		}, nil).Once()
		mockGrpc.EXPECT().ListCollections(ctx, "db2").Return(&milvuspb.ShowCollectionsResponse{
			CollectionNames: []string{"coll2"},
		}, nil).Once()
		mockGrpc.EXPECT().DescribeCollection(ctx, "db1", "coll1").Return(normalResp, nil).Once()
		mockGrpc.EXPECT().DescribeCollection(ctx, "db1", "ext1").Return(externalResp, nil).Once()
		mockGrpc.EXPECT().DescribeCollection(ctx, "db2", "coll2").Return(normalResp, nil).Once()
		mockGrpc.EXPECT().HasFeature(milvus.ReplicateMessage).Return(false).Once()

		got, err := discoverWithGrpc(ctx, mockGrpc, Option{Filter: filter.Spec{}}, zap.NewNop())
		require.NoError(t, err)
		assert.Equal(t, "2.6.0", got.MilvusVersion)
		assert.Equal(t, meta.FormatBinlog, got.Format)
		assert.Equal(t, StrategyBulkFlush, got.Strategy)
		assert.ElementsMatch(t, []string{"db1", "db2"}, got.DBNames)
		assert.Equal(t, []collref.Name{
			collref.New("db1", "coll1"),
			collref.New("db2", "coll2"),
		}, got.Collections)
	})

	t.Run("SingleDBAndTargetedFilter", func(t *testing.T) {
		mockGrpc := milvus.NewMockGrpc(t)
		mockGrpc.EXPECT().HasFeature(milvus.MultiDatabase).Return(false).Once()
		mockGrpc.EXPECT().ListCollections(ctx, "default").Return(&milvuspb.ShowCollectionsResponse{
			CollectionNames: []string{"coll1"},
		}, nil).Once()

		dbs, colls, err := listDBAndNames(ctx, mockGrpc, filter.Spec{}, zap.NewNop())
		require.NoError(t, err)
		assert.Equal(t, []string{"default"}, dbs)
		assert.Equal(t, []collref.Name{collref.New("default", "coll1")}, colls)

		spec, err := filter.Parse("db1.coll1")
		require.NoError(t, err)
		dbs, colls, err = listDBAndNames(ctx, milvus.NewMockGrpc(t), spec, zap.NewNop())
		require.NoError(t, err)
		assert.Equal(t, []string{"db1"}, dbs)
		assert.Equal(t, []collref.Name{collref.New("db1", "coll1")}, colls)
	})

	t.Run("ResolveFormat", func(t *testing.T) {
		cases := []struct {
			name      string
			format    Format
			snapshot  bool
			want      string
			wantError string
		}{
			{name: "AutoOn3_0", format: FormatAuto, snapshot: true, want: meta.FormatSnapshot},
			{name: "AutoOnOld", format: FormatAuto, want: meta.FormatBinlog},
			{name: "SnapshotOn3_0", format: FormatSnapshot, snapshot: true, want: meta.FormatSnapshot},
			{name: "SnapshotOnOldFails", format: FormatSnapshot, wantError: "snapshot format needs a milvus 3.0 or newer server"},
			{name: "BinlogPinned", format: FormatBinlog, want: meta.FormatBinlog},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mockGrpc := milvus.NewMockGrpc(t)
				if tc.format != FormatBinlog {
					mockGrpc.EXPECT().HasFeature(milvus.Snapshot).Return(tc.snapshot).Once()
				}
				got, err := resolveFormat(mockGrpc, tc.format)
				if tc.wantError != "" {
					assert.ErrorContains(t, err, tc.wantError)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, tc.want, got)
			})
		}
	})
}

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
		cli.EXPECT().GetLoadingProgress(mock.Anything, "default", "c1").Return(int64(100), nil).Once()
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
