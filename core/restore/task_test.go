package restore

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/filter"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
)

func newTestTask(t *testing.T, enableResume bool) *Task {
	t.Helper()
	store := jobstate.NewStore()
	tracker, addErr := store.AddRestoreTask("task-1", enableResume)
	require.NoError(t, addErr)
	return &Task{
		logger: zap.NewNop(),

		tracker: tracker,

		args: TaskArgs{
			TaskID: "task-1",
			Plan:   &Plan{},
			Params: &cfg.Config{},
			Store:  store,
		},
	}
}

func TestNewSecondaryRestfulAuthentication(t *testing.T) {
	tests := []struct {
		name  string
		token string
		want  string
	}{
		{name: "TokenOverridesPrimary", token: "secondary:secret", want: "Bearer secondary:secret"},
		{name: "EmptyTokenInheritsPrimary", want: "Bearer primary:password"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorization := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				authorization <- r.Header.Get("Authorization")
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"code":0}`))
			}))
			defer srv.Close()

			primary := &cfg.MilvusConfig{}
			primary.User.Val = "primary"
			primary.Password.Val = "password"
			primary.Rest.Endpoint.Val = "http://primary:19530"

			cli, err := newSecondaryRestful(primary, Secondary{Address: srv.URL, Token: tt.token})
			require.NoError(t, err)
			require.NoError(t, cli.CommitImport(t.Context(), "db1", "job1"))
			assert.Equal(t, tt.want, <-authorization)

			assert.Equal(t, "primary", primary.User.Val)
			assert.Equal(t, "password", primary.Password.Val)
			assert.Equal(t, "http://primary:19530", primary.Rest.Endpoint.Val)
		})
	}
}

// The primary's server name is its own certificate's SAN. Carrying it over to a
// secondary would make every secondary fail verification, so the secondary is
// verified by the host in its own address instead.
func TestNewSecondaryRestfulClearsServerName(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0}`))
	}))
	defer srv.Close()

	caPath := filepath.Join(t.TempDir(), "ca.pem")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	require.NoError(t, os.WriteFile(caPath, caPEM, 0o600))

	primary := &cfg.MilvusConfig{}
	primary.Rest.Endpoint.Val = "https://primary.internal:19530"
	primary.Rest.CACertPath.Val = caPath
	primary.Rest.ServerName.Val = "primary.internal"

	cli, err := newSecondaryRestful(primary, Secondary{Address: srv.URL})
	require.NoError(t, err)
	require.NoError(t, cli.CommitImport(t.Context(), "db1", "job1"))

	assert.Equal(t, "primary.internal", primary.Rest.ServerName.Val)
	assert.Equal(t, "https://primary.internal:19530", primary.Rest.Endpoint.Val)
}

// A format this version does not know has to be refused up front. Restoring it as binlogs
// would find no segments and report a successful restore of an empty collection.
func TestNewTask_RefusesUnknownFormat(t *testing.T) {
	args := TaskArgs{
		TaskID: "task-1",
		Backup: &backuppb.BackupInfo{Name: "mybackup", Format: "parquet"},
	}

	task, err := NewTask(t.Context(), args)
	assert.ErrorContains(t, err, "parquet")
	assert.Nil(t, task)
}

// A snapshot format backup resolves its bundles against the backup storage it is being read
// from, so that a backup moved to another bucket or prefix stays restorable.
func TestNewTask_SnapshotSource(t *testing.T) {
	milvusStorage := storagetest.NewMockClient(t)
	milvusStorage.EXPECT().Config().Return(storage.Config{
		Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "milvus-bucket",
	})
	backupStorage := storagetest.NewMockClient(t)
	backupStorage.EXPECT().Config().Return(storage.Config{
		Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "backup-bucket",
	})

	args := TaskArgs{
		TaskID:        "task-1",
		Backup:        &backuppb.BackupInfo{Name: "mybackup", Format: meta.FormatSnapshot},
		Plan:          &Plan{},
		Option:        &Option{},
		Params:        &cfg.Config{},
		BackupDir:     "backup/mybackup/",
		BackupStorage: backupStorage,
		MilvusStorage: milvusStorage,
		Store:         jobstate.NewStore(),
	}

	task, err := NewTask(t.Context(), args)
	require.NoError(t, err)
	assert.Equal(t, meta.FormatSnapshot, task.format)
	// Both sides are the same backend, so the uri names only the bucket and Milvus
	// resolves it through its own storage config.
	assert.Equal(t, "s3://backup-bucket/backup/mybackup", task.snapshotSource.DirURI)
	// Both sides are the same backend, so Milvus reads with its own credential.
	assert.Empty(t, task.snapshotSource.ExternalSpec)
}

// A backup on another storage service than the target's cannot ride the restore
// api's server-side copy: auto and restore_snap refuse it with a pointer at
// import_snap, which reads the source itself and is the only way across.
func TestNewTask_SnapshotCrossService(t *testing.T) {
	newArgs := func(strategy Strategy) TaskArgs {
		milvusStorage := storagetest.NewMockClient(t)
		milvusStorage.EXPECT().Config().Return(storage.Config{
			Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "milvus-bucket",
		})
		backupStorage := storagetest.NewMockClient(t)
		backupStorage.EXPECT().Config().Return(storage.Config{
			Provider: cfg.ProviderS3, Region: "us-west-2", Bucket: "backup-bucket",
			Credential: storage.Credential{Type: storage.Static, AK: "ak", SK: "sk"},
		})

		return TaskArgs{
			TaskID:        "task-1",
			Backup:        &backuppb.BackupInfo{Name: "mybackup", Format: meta.FormatSnapshot},
			Plan:          &Plan{},
			Option:        &Option{Strategy: strategy},
			Params:        &cfg.Config{},
			BackupDir:     "backup/mybackup/",
			BackupStorage: backupStorage,
			MilvusStorage: milvusStorage,
			Store:         jobstate.NewStore(),
		}
	}

	t.Run("AutoRefuses", func(t *testing.T) {
		_, err := NewTask(t.Context(), newArgs(StrategyAuto))
		assert.ErrorContains(t, err, "are not the same one")
		assert.ErrorContains(t, err, "import_snap")
	})

	t.Run("RestoreSnapRefuses", func(t *testing.T) {
		_, err := NewTask(t.Context(), newArgs(StrategyRestoreSnap))
		assert.ErrorContains(t, err, "are not the same one")
	})

	// The import path reads the source under the backup storage's own
	// credentials, spelled out in the external spec.
	t.Run("ImportSnapPermits", func(t *testing.T) {
		task, err := NewTask(t.Context(), newArgs(StrategyImportSnap))
		require.NoError(t, err)
		assert.False(t, task.snapshotSource.SameService)
		assert.Contains(t, task.snapshotSource.ExternalSpec, `"access_key_id":"ak"`)
	})

	t.Run("AutoWithSecondariesPermits", func(t *testing.T) {
		args := newArgs(StrategyAuto)
		args.Option.Secondaries = []Secondary{{Address: "http://secondary:19530"}}
		task, err := NewTask(t.Context(), args)
		require.NoError(t, err)
		assert.False(t, task.snapshotSource.SameService)
		assert.Contains(t, task.snapshotSource.ExternalSpec, `"access_key_id":"ak"`)
	})
}

// Milvus restores a snapshot bundle on its own terms on the restore api path, so an
// option asking for anything else is refused rather than silently dropped. The import
// path creates the collection through the ordinary DDL task and honors them.
func TestCheckSnapshotSupport(t *testing.T) {
	for _, tc := range []struct {
		name           string
		opt            *Option
		restoreSnapErr []string
		importSnapErr  bool
	}{
		{
			name:           "TruncateBinlogByTs",
			opt:            &Option{TruncateBinlogByTs: true},
			restoreSnapErr: []string{"truncate"},
			importSnapErr:  true,
		},
		{
			name:           "Secondaries",
			opt:            &Option{Secondaries: []Secondary{{Address: "http://secondary:19530"}}},
			restoreSnapErr: []string{"secondaries", "import_snap"},
		},
		{
			name:           "SkipCreateCollection",
			opt:            &Option{SkipCreateCollection: true},
			restoreSnapErr: []string{"import_snap"},
		},
		{
			name:           "MetaOnly",
			opt:            &Option{MetaOnly: true},
			restoreSnapErr: []string{"import_snap"},
		},
		{
			name:           "EZKMapping",
			opt:            &Option{EZKMapping: map[string]string{"old": "new"}},
			restoreSnapErr: []string{"import_snap"},
		},
		{
			name: "SupportedOptions",
			opt:  &Option{DropExistCollection: true, RestoreRBAC: true},
		},
		{
			name: "SkipParams",
			opt: &Option{SkipParams: SkipParams{
				CollectionProperties: []string{"mmap.enabled"},
				FieldTypeParams:      []string{"mmap.enabled"},
				IndexParams:          []string{"mmap.enabled"},
			}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkSnapshotSupport(tc.opt, StrategyRestoreSnap)
			if len(tc.restoreSnapErr) == 0 {
				assert.NoError(t, err)
			} else {
				for _, substr := range tc.restoreSnapErr {
					assert.ErrorContains(t, err, substr)
				}
			}

			err = checkSnapshotSupport(tc.opt, StrategyImportSnap)
			if tc.importSnapErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// On the restore api path the index options are not refused: Milvus restores the
// bundle's own indexes either way, so there is nothing lost by ignoring them. The
// import path creates indexes through the DDL task, so they are honored there.
func TestSnapshotIgnoredOptions(t *testing.T) {
	opt := &Option{RebuildIndex: true, UseAutoIndex: true, DropExistCollection: true}
	assert.ElementsMatch(t, []string{"restore_index", "use_auto_index"}, snapshotIgnoredOptions(opt, StrategyRestoreSnap))
	assert.Empty(t, snapshotIgnoredOptions(opt, StrategyImportSnap))
	assert.Empty(t, snapshotIgnoredOptions(&Option{}, StrategyRestoreSnap))

	autoOpt := &Option{
		Strategy: StrategyAuto, RebuildIndex: true,
		Secondaries: []Secondary{{Address: "http://secondary:19530"}},
	}
	assert.Empty(t, snapshotIgnoredOptions(autoOpt, snapshotStrategy(autoOpt)))
}

// The secondaries option means something only on a server new enough to commit
// imports two-phase, and only when replication mirrors the target's import jobs
// to the secondaries; every mismatch fails before any DDL runs.
func TestTask_CheckImport2PCSetup(t *testing.T) {
	replicatingCfg := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{{ClusterId: "a"}, {ClusterId: "b"}},
	}

	newTaskWithSecondaries := func(secondaries []Secondary, grpcCli *milvus.MockGrpc) *Task {
		task := newTestTask(t, false)
		task.args.Option = &Option{Secondaries: secondaries}
		task.grpc = grpcCli
		return task
	}

	oneSecondary := []Secondary{{Address: "http://secondary:19530"}}

	t.Run("SecondariesOnOldServerFails", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(false)

		err := newTaskWithSecondaries(oneSecondary, grpcCli).checkImport2PCSetup(t.Context())
		assert.ErrorContains(t, err, "3.0")
	})

	// Servers before 2.6.17 either lack GetReplicateConfiguration or do not
	// forward it in distributed proxy mode, so nothing is probed.
	t.Run("NoSecondariesOnOldServerSkips", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(false)
		grpcCli.EXPECT().HasFeature(milvus.ReplicateConfiguration).Return(false)

		assert.NoError(t, newTaskWithSecondaries(nil, grpcCli).checkImport2PCSetup(t.Context()))
	})

	t.Run("NoSecondariesOnReplicating26ServerFails", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			cfg  *commonpb.ReplicateConfiguration
		}{
			{
				name: "MultipleClusters",
				cfg:  replicatingCfg,
			},
			{
				name: "TopologyEdge",
				cfg: &commonpb.ReplicateConfiguration{
					CrossClusterTopology: []*commonpb.CrossClusterTopology{
						{SourceClusterId: "a", TargetClusterId: "b"},
					},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				grpcCli := milvus.NewMockGrpc(t)
				grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(false)
				grpcCli.EXPECT().HasFeature(milvus.ReplicateConfiguration).Return(true)
				grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).Return(tc.cfg, nil)

				err := newTaskWithSecondaries(nil, grpcCli).checkImport2PCSetup(t.Context())
				require.Error(t, err)
				assert.Contains(t, err.Error(), "2.6")
				assert.Contains(t, err.Error(), "restore secondary")
			})
		}
	})

	t.Run("NoSecondariesOnNonReplicating26ServerOK", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(false)
		grpcCli.EXPECT().HasFeature(milvus.ReplicateConfiguration).Return(true)
		grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).
			Return(&commonpb.ReplicateConfiguration{}, nil)

		assert.NoError(t, newTaskWithSecondaries(nil, grpcCli).checkImport2PCSetup(t.Context()))
	})

	t.Run("ProbeTimeoutOn26ServerLogsDebugAndContinues", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(false)
		grpcCli.EXPECT().HasFeature(milvus.ReplicateConfiguration).Return(true)
		grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).RunAndReturn(
			func(ctx context.Context) (*commonpb.ReplicateConfiguration, error) {
				_, hasDeadline := ctx.Deadline()
				assert.True(t, hasDeadline)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		)

		core, logs := observer.New(zapcore.DebugLevel)
		task := newTaskWithSecondaries(nil, grpcCli)
		task.logger = zap.New(core)
		task.replicateProbeTimeout = 10 * time.Millisecond

		assert.NoError(t, task.checkImport2PCSetup(t.Context()))
		assert.Equal(t, 1, logs.FilterLevelExact(zapcore.DebugLevel).Len())
		assert.Equal(t, 0, logs.FilterLevelExact(zapcore.WarnLevel).Len())
	})

	t.Run("UnexpectedErrorOn26ServerLogsWarnAndContinues", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(false)
		grpcCli.EXPECT().HasFeature(milvus.ReplicateConfiguration).Return(true)
		grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).RunAndReturn(
			func(ctx context.Context) (*commonpb.ReplicateConfiguration, error) {
				deadline, hasDeadline := ctx.Deadline()
				require.True(t, hasDeadline)
				assert.WithinDuration(t, time.Now().Add(_defaultReplicateProbeTimeout), deadline, time.Second)
				return nil, errors.New("permission denied")
			},
		)

		core, logs := observer.New(zapcore.DebugLevel)
		task := newTaskWithSecondaries(nil, grpcCli)
		task.logger = zap.New(core)

		assert.NoError(t, task.checkImport2PCSetup(t.Context()))
		assert.Equal(t, 1, logs.FilterLevelExact(zapcore.WarnLevel).Len())
		assert.Equal(t, 0, logs.FilterLevelExact(zapcore.DebugLevel).Len())
	})

	t.Run("SecondariesWithoutReplicationFails", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(true)
		grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).
			Return(&commonpb.ReplicateConfiguration{}, nil)

		secondaries := []Secondary{{Address: "http://secondary:19530", Token: "secret-token"}}
		err := newTaskWithSecondaries(secondaries, grpcCli).checkImport2PCSetup(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not part of a replication topology")
		assert.Contains(t, err.Error(), "http://secondary:19530")
		assert.NotContains(t, err.Error(), "secret-token")
	})

	t.Run("SecondariesWithReplicationOK", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(true)
		grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).Return(replicatingCfg, nil)

		assert.NoError(t, newTaskWithSecondaries(oneSecondary, grpcCli).checkImport2PCSetup(t.Context()))
	})

	t.Run("NoSecondariesOnReplicatingServerFails", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(true)
		grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).Return(replicatingCfg, nil)

		err := newTaskWithSecondaries(nil, grpcCli).checkImport2PCSetup(t.Context())
		assert.ErrorContains(t, err, "secondaries")
	})

	// Without secondaries the replication probe is best-effort: a target that
	// cannot be asked restores as before, with a warning.
	t.Run("UnreadableReplicationConfig", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(true)
		grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).
			Return(nil, errors.New("permission denied"))

		assert.NoError(t, newTaskWithSecondaries(nil, grpcCli).checkImport2PCSetup(t.Context()))

		err := newTaskWithSecondaries(oneSecondary, grpcCli).checkImport2PCSetup(t.Context())
		assert.ErrorContains(t, err, "permission denied")
	})
}

func TestTask_SnapshotImport2PCPreflight(t *testing.T) {
	newSnapshotTask := func(strategy Strategy, secondaries []Secondary, grpcCli *milvus.MockGrpc) *Task {
		task := newTestTask(t, false)
		task.format = meta.FormatSnapshot
		task.args.Backup = &backuppb.BackupInfo{Format: meta.FormatSnapshot}
		task.args.Option = &Option{Strategy: strategy, Secondaries: secondaries}
		task.grpc = grpcCli
		return task
	}

	for _, tt := range []struct {
		name     string
		strategy Strategy
	}{
		{name: "ImportSnap", strategy: StrategyImportSnap},
		{name: "Auto", strategy: StrategyAuto},
	} {
		t.Run(tt.name+"RunsPreflightBeforeDDL", func(t *testing.T) {
			grpcCli := milvus.NewMockGrpc(t)
			grpcCli.EXPECT().HasFeature(milvus.Snapshot).Return(true)
			grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(false)
			secondaries := []Secondary{{Address: "http://secondary:19530"}}

			err := newSnapshotTask(tt.strategy, secondaries, grpcCli).prepare(t.Context())
			assert.ErrorContains(t, err, "3.0")
		})
	}

	t.Run("ImportSnapWithoutSecondariesRejectsReplicatingTarget", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Snapshot).Return(true)
		grpcCli.EXPECT().HasFeature(milvus.Import2PC).Return(true)
		grpcCli.EXPECT().GetReplicateConfiguration(mock.Anything).Return(&commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{{ClusterId: "a"}, {ClusterId: "b"}},
		}, nil)

		err := newSnapshotTask(StrategyImportSnap, nil, grpcCli).prepare(t.Context())
		assert.ErrorContains(t, err, "secondaries")
	})

	t.Run("RestoreSnapSkipsImportPreflight", func(t *testing.T) {
		grpcCli := milvus.NewMockGrpc(t)
		grpcCli.EXPECT().HasFeature(milvus.Snapshot).Return(true)
		grpcCli.EXPECT().ListDatabases(mock.Anything).Return([]string{}, nil).Twice()

		err := newSnapshotTask(StrategyRestoreSnap, nil, grpcCli).prepare(t.Context())
		assert.NoError(t, err)
	})

	t.Run("MetaOnlySkipsImportPreflight", func(t *testing.T) {
		t.Run("Binlog", func(t *testing.T) {
			grpcCli := milvus.NewMockGrpc(t)
			grpcCli.EXPECT().HasFeature(milvus.ImportV2).Return(true)
			grpcCli.EXPECT().HasFeature(milvus.MultiL0InOneJob).Return(true)
			grpcCli.EXPECT().ListDatabases(mock.Anything).Return([]string{}, nil).Twice()

			task := newTestTask(t, false)
			task.format = meta.FormatBinlog
			task.args.Backup = &backuppb.BackupInfo{Format: meta.FormatBinlog}
			task.args.Option = &Option{MetaOnly: true}
			task.grpc = grpcCli

			assert.NoError(t, task.prepare(t.Context()))
		})

		t.Run("ImportSnap", func(t *testing.T) {
			grpcCli := milvus.NewMockGrpc(t)
			grpcCli.EXPECT().HasFeature(milvus.Snapshot).Return(true)
			grpcCli.EXPECT().HasFeature(milvus.ImportSnapshot).Return(true)
			grpcCli.EXPECT().ListDatabases(mock.Anything).Return([]string{}, nil).Twice()

			task := newSnapshotTask(StrategyImportSnap, nil, grpcCli)
			task.args.Option.MetaOnly = true

			assert.NoError(t, task.prepare(t.Context()))
		})
	})
}

func TestTask_CheckCollExist(t *testing.T) {
	testCases := []struct {
		name       string
		has        bool
		skipCreate bool
		dropExist  bool
		ok         bool
	}{
		{name: "ExistsDefault", has: true, ok: false},
		{name: "ExistsSkipCreate", has: true, skipCreate: true, ok: true},
		{name: "ExistsDropExist", has: true, dropExist: true, ok: true},
		{name: "ExistsSkipAndDrop", has: true, skipCreate: true, dropExist: true, ok: false},
		{name: "AbsentDefault", has: false, ok: true},
		{name: "AbsentSkipCreate", has: false, skipCreate: true, ok: false},
		{name: "AbsentDropExist", has: false, dropExist: true, ok: true},
		{name: "AbsentSkipAndDrop", has: false, skipCreate: true, dropExist: true, ok: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cli := milvus.NewMockGrpc(t)
			opt := &Option{SkipCreateCollection: tc.skipCreate, DropExistCollection: tc.dropExist}

			cli.EXPECT().HasCollection(mock.Anything, collref.New("db1", "coll1")).Return(tc.has, nil).Once()

			rt := &Task{args: TaskArgs{Option: opt}, grpc: cli, logger: zap.NewNop()}
			err := rt.checkCollExist(t.Context(), collref.New("db1", "coll1"))
			if tc.ok {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestTask_newDBTask(t *testing.T) {
	t.Run("NoMapping", func(t *testing.T) {
		task := newTestTask(t, false)
		dbBak := &backuppb.DatabaseBackupInfo{DbName: "db1"}
		dbTasks := task.newDBTask(dbBak)
		require.Len(t, dbTasks, 1)
		assert.Equal(t, "db1", dbTasks[0].targetName)
	})

	t.Run("WithMapping", func(t *testing.T) {
		p := &Plan{DBMapper: map[string][]DBMapping{"db1": {{Target: "db2"}, {Target: "db3"}}}}
		task := newTestTask(t, false)
		task.args.Plan = p
		dbBak := &backuppb.DatabaseBackupInfo{DbName: "db1"}
		dbTasks := task.newDBTask(dbBak)
		require.Len(t, dbTasks, 2)
		names := lo.Map(dbTasks, func(task *databaseTask, _ int) string { return task.targetName })
		assert.ElementsMatch(t, []string{"db2", "db3"}, names)
	})
}

func TestCollMappers(t *testing.T) {
	dbWildcard := &TableMapper{DBWildcard: map[string]string{"db1": "db2"}}
	nameMapping := &TableMapper{NameMapping: map[string][]collref.Name{
		"db1.coll1": {collref.New("db2", "coll2"), collref.New("db3", "coll3")},
	}}

	for _, tc := range []struct {
		name   string
		mapper CollMapper
		in     collref.Name
		want   []collref.Name
	}{
		{
			name:   "Suffix",
			mapper: NewSuffixMapper("_bak"),
			in:     collref.New("db1", "coll1"),
			want:   []collref.Name{collref.New("db1", "coll1_bak")},
		},
		{
			name:   "DBWildcardMatch",
			mapper: dbWildcard,
			in:     collref.New("db1", "coll1"),
			want:   []collref.Name{collref.New("db2", "coll1")},
		},
		{
			name:   "DBWildcardUnmatched",
			mapper: dbWildcard,
			in:     collref.New("db3", "coll1"),
			want:   []collref.Name{collref.New("db3", "coll1")},
		},
		{
			name:   "NameMappingMatch",
			mapper: nameMapping,
			in:     collref.New("db1", "coll1"),
			want:   []collref.Name{collref.New("db2", "coll2"), collref.New("db3", "coll3")},
		},
		{
			name:   "NameMappingUnmatched",
			mapper: nameMapping,
			in:     collref.New("db1", "coll2"),
			want:   []collref.Name{collref.New("db1", "coll2")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.ElementsMatch(t, tc.want, tc.mapper.TargetNames(tc.in))
		})
	}
}

func TestTask_checkFieldIDsReproducible(t *testing.T) {
	newTask := func(opt *Option) *Task {
		return &Task{logger: zap.NewNop(), args: TaskArgs{Option: opt}}
	}

	// c(104) with a hole at 103: the legacy create path slides it to 103.
	withGap := &backuppb.CollectionBackupInfo{
		Size: 1,
		Schema: &backuppb.CollectionSchema{Fields: []*backuppb.FieldSchema{
			{FieldID: 100, Name: "id"}, {FieldID: 101, Name: "vec"}, {FieldID: 102, Name: "a"}, {FieldID: 104, Name: "c"},
		}},
	}
	target := collTarget{target: collref.New("db", "coll"), collBackup: withGap}

	t.Run("RestoreSnapSkips", func(t *testing.T) {
		err := newTask(&Option{}).checkFieldIDsReproducible([]collTarget{target}, &restoreSnapPlan{})
		assert.NoError(t, err)
	})

	t.Run("MetaOnlySkips", func(t *testing.T) {
		err := newTask(&Option{}).checkFieldIDsReproducible([]collTarget{target}, &metaOnlyPlan{})
		assert.NoError(t, err)
	})

	t.Run("SkipCreateCollectionSkips", func(t *testing.T) {
		err := newTask(&Option{SkipCreateCollection: true}).checkFieldIDsReproducible([]collTarget{target}, &binlogPlan{})
		assert.NoError(t, err)
	})

	t.Run("BinlogRefuses", func(t *testing.T) {
		err := newTask(&Option{}).checkFieldIDsReproducible([]collTarget{target}, &binlogPlan{})
		require.Error(t, err)
		assert.ErrorContains(t, err, "collection db.coll")
		assert.ErrorContains(t, err, `field "c" would get id 103 instead of the source id 104`)
	})

	t.Run("ImportSnapRefuses", func(t *testing.T) {
		err := newTask(&Option{}).checkFieldIDsReproducible([]collTarget{target}, &importSnapPlan{})
		require.Error(t, err)
		assert.ErrorContains(t, err, `field "c" would get id 103`)
	})

	t.Run("EmptyCollectionSkips", func(t *testing.T) {
		empty := collTarget{target: collref.New("db", "coll"), collBackup: &backuppb.CollectionBackupInfo{Schema: withGap.GetSchema()}}
		err := newTask(&Option{}).checkFieldIDsReproducible([]collTarget{empty}, &binlogPlan{})
		assert.NoError(t, err)
	})
}

func TestNewTaskChecksEffectiveTargetsBeforeRegistration(t *testing.T) {
	cli := storagetest.NewMockClient(t)
	cli.EXPECT().Config().Return(storage.Config{})
	store := jobstate.NewStore()
	x := collref.New("db", "x")
	// The explicit rename collides with the other source's default target.
	args := TaskArgs{
		TaskID: "job", Store: store, Params: cfg.New(), Option: &Option{MetaOnly: true},
		BackupStorage: cli, MilvusStorage: cli,
		Backup: &backuppb.BackupInfo{Format: meta.FormatBinlog, CollectionBackups: []*backuppb.CollectionBackupInfo{
			{DbName: "db", CollectionName: "a"}, {DbName: "db", CollectionName: "x"},
		}},
		Plan: &Plan{CollMapper: &TableMapper{NameMapping: map[string][]collref.Name{"db.a": {x}}}},
	}
	_, err := NewTask(t.Context(), args)
	require.ErrorIs(t, err, ErrDuplicateTarget)
	assert.ErrorContains(t, err, "db.x")
	_, err = store.GetRestoreTask("job")
	assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)

	backupSpec, err := filter.Parse("db.a")
	require.NoError(t, err)
	args.Plan.BackupFilter = backupSpec
	task, err := NewTask(t.Context(), args)
	require.NoError(t, err)
	require.Len(t, task.collTargets, 1)
	assert.Equal(t, x, task.collTargets[0].target)

	for _, tc := range []struct {
		name string
		plan *Plan
		want []collref.Name
	}{
		{"NoPlan", nil, []collref.Name{collref.New("db", "a"), x}},
		{"NoMapper", &Plan{}, []collref.Name{collref.New("db", "a"), x}},
		{"DistinctTargetsAcrossDatabases", &Plan{CollMapper: &TableMapper{NameMapping: map[string][]collref.Name{
			"db.a": {collref.New("first", "x"), collref.New("second", "x")},
		}}}, []collref.Name{collref.New("first", "x"), collref.New("second", "x"), x}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := args
			input.TaskID, input.Plan = tc.name, tc.plan
			task, err := NewTask(t.Context(), input)
			require.NoError(t, err)
			got := lo.Map(task.collTargets, func(coll collTarget, _ int) collref.Name { return coll.target })
			assert.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestNewTask_StagingCopier(t *testing.T) {
	newBinlogArgs := func(store *jobstate.Store, mode string, metaOnly bool, backupCli, milvusCli storage.Client) TaskArgs {
		params := cfg.New()
		if mode != "" {
			params.Transfer.Mode.Val = mode
		}
		return TaskArgs{
			TaskID:        "job-copier",
			Backup:        &backuppb.BackupInfo{Name: "bak1", Format: meta.FormatBinlog},
			Plan:          &Plan{},
			Option:        &Option{MetaOnly: metaOnly},
			Params:        params,
			BackupDir:     "backup/bak1/",
			BackupStorage: backupCli,
			MilvusStorage: milvusCli,
			Store:         store,
		}
	}

	shared := newTestStorageClient(t, cfg.ProviderMinio, "shared-bucket")
	otherBucket := newTestStorageClient(t, cfg.ProviderMinio, "milvus-bucket")
	localCli := newTestStorageClient(t, cfg.ProviderLocal)

	for _, tc := range []struct {
		name       string
		mode       string
		metaOnly   bool
		backupCli  storage.Client
		milvusCli  storage.Client
		wantCopier bool
	}{
		{name: "InPlaceAutoSkipsCopier", backupCli: shared, milvusCli: shared, wantCopier: false},
		{name: "StreamingBuildsCopier", mode: cfg.TransferStreaming, backupCli: shared, milvusCli: shared, wantCopier: true},
		{name: "CrossBucketAutoBuildsCopier", backupCli: shared, milvusCli: otherBucket, wantCopier: true},
		{name: "MetaOnlySkipsCopierAcrossIncompatibleDirect", mode: cfg.TransferDirect, metaOnly: true, backupCli: localCli, milvusCli: otherBucket, wantCopier: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, err := NewTask(t.Context(), newBinlogArgs(jobstate.NewStore(), tc.mode, tc.metaOnly, tc.backupCli, tc.milvusCli))
			require.NoError(t, err)
			assert.Equal(t, tc.wantCopier, task.copier != nil)
		})
	}

	for _, tc := range []struct {
		name      string
		mode      string
		backupCli storage.Client
		milvusCli storage.Client
		wantErr   string
	}{
		{name: "InvalidTransferMode", mode: "bogus", backupCli: localCli, milvusCli: localCli, wantErr: "restore: parse transfer mode"},
		{name: "IncompatibleDirect", mode: cfg.TransferDirect, backupCli: localCli, milvusCli: otherBucket, wantErr: "restore: create storage copier"},
	} {
		t.Run(tc.name+"FailsBeforeRegistration", func(t *testing.T) {
			store := jobstate.NewStore()
			task, err := NewTask(t.Context(), newBinlogArgs(store, tc.mode, false, tc.backupCli, tc.milvusCli))
			require.ErrorContains(t, err, tc.wantErr)
			assert.Nil(t, task)
			_, lookupErr := store.GetRestoreTask("job-copier")
			assert.ErrorIs(t, lookupErr, jobstate.ErrTaskNotFound)
		})
	}
}
