package restore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/core/tasklet"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/snapshotsource"
	"github.com/zilliztech/milvus-backup/internal/storage"
)

// newSelectPlanTask builds a task whose plan selection sees the given format
// and strategy pin, with the wiring plan construction touches: both storages
// and the job tracker from newTestTask. The storage clients are local-provider
// ones — constructing them never dials, and their existence probes of the
// backup dir simply find nothing.
func newSelectPlanTask(t *testing.T, format string, strategy Strategy, enableResume bool) *Task {
	t.Helper()
	task := newTestTask(t, enableResume)
	task.format = format
	task.args.Option = &Option{Strategy: strategy, EnableResume: enableResume}
	task.args.BackupDir = t.TempDir() + "/"
	task.args.BackupStorage = newTestStorageClient(t, cfg.ProviderLocal)
	task.args.MilvusStorage = newTestStorageClient(t, cfg.ProviderLocal)
	task.args.Params.Restore.MaxSegmentsPerImportJob.Val = 256
	return task
}

// oneCollTargets is one collection with one partition and one leveled segment:
// the smallest backup meta that still builds a data task.
func oneCollTargets() []collTarget {
	return []collTarget{{
		dbBackup: &backuppb.DatabaseBackupInfo{},
		collBackup: &backuppb.CollectionBackupInfo{
			DbName: "db", CollectionName: "coll", CollectionId: 1,
			PartitionBackups: []*backuppb.PartitionBackupInfo{{
				PartitionId: 1, PartitionName: "p1", Size: 10,
				SegmentBackups: []*backuppb.SegmentBackupInfo{
					{SegmentId: 1, PartitionId: 1, Size: 1},
				},
			}},
		},
		target: collref.New("db", "coll"),
	}}
}

// oneSnapCollTargets adds the bundle pointer a snapshot backup carries: the
// metadata path the import and restore api calls resolve against the backup
// directory.
func oneSnapCollTargets() []collTarget {
	targets := oneCollTargets()
	targets[0].collBackup.SnapshotBackup = &backuppb.SnapshotBackupInfo{
		MetadataPath: "bundle/snapshots/1/metadata/2.json",
	}
	return targets
}

// The plan is picked by the backup's format and the strategy: the format
// narrows which strategies exist, auto resolves a binlog backup against the
// target's v2 import support, and a pin outside the format's set is a loud
// error rather than a silent fallback.
func TestTask_selectPlan(t *testing.T) {
	assertBinlogPlan := func(t *testing.T, task *Task, plan tasklet.Tasklet, importTask any, wantSaved Strategy) {
		t.Helper()
		bp, ok := plan.(*binlogPlan)
		require.True(t, ok, "plan is %T, want *binlogPlan", plan)
		require.Len(t, bp.colls, 1)
		assert.IsType(t, &collDDLTask{}, bp.colls[0].ddl)
		require.Len(t, bp.colls[0].parts, 1)
		require.Len(t, bp.colls[0].parts[0].leveled, 1)
		assert.IsType(t, importTask, bp.colls[0].parts[0].leveled[0])

		jobs := task.tracker.TrackerForCollection(collref.New("db", "coll")).TrackersForBinlogImports()
		require.Len(t, jobs, 1)
		batch := jobs[0].Batch
		assert.Equal(t, "p1", batch.PartitionName)
		assert.False(t, batch.L0)
		require.Len(t, batch.Dirs, 1)
		assert.EqualValues(t, 10, batch.Dirs[0].Size)
		assert.NotEmpty(t, batch.Dirs[0].Insert)
		if wantSaved != StrategyAuto {
			assert.Equal(t, wantSaved, task.savedPlan(plan).Strategy)
		}
	}

	const secondaryURL = "http://secondary:19530"
	const snapURI = "s3://backup-bucket/backup/mybackup/bundle/snapshots/1/metadata/2.json"

	for _, tc := range []struct {
		name           string
		format         string
		strategy       Strategy
		enableResume   bool
		metaOnly       bool
		secondaries    bool
		setupFeatures  func(*milvus.MockGrpc)
		wantErr        string
		wantPlan       any
		wantImportTask any
		wantSaved      Strategy
	}{
		{
			name:         "BinlogAutoUsesV2WhenSupported",
			format:       meta.FormatBinlog,
			strategy:     StrategyAuto,
			enableResume: true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.ImportV2).Return(true)
				cli.EXPECT().HasFeature(milvus.MultiL0InOneJob).Return(false).Maybe()
			},
			wantPlan:       &binlogPlan{},
			wantImportTask: &importViaRESTFulTask{},
			wantSaved:      StrategyMergedSeg,
		},
		{
			name:         "BinlogAutoFallsBackToGrpc",
			format:       meta.FormatBinlog,
			strategy:     StrategyAuto,
			enableResume: true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.ImportV2).Return(false)
			},
			wantPlan:       &binlogPlan{},
			wantImportTask: &importViaGRPCTask{},
			wantSaved:      StrategyPerSeg,
		},
		{
			name:           "BinlogPerSeg",
			format:         meta.FormatBinlog,
			strategy:       StrategyPerSeg,
			enableResume:   true,
			wantPlan:       &binlogPlan{},
			wantImportTask: &importViaGRPCTask{},
		},
		{
			name:         "BinlogMergedSeg",
			format:       meta.FormatBinlog,
			strategy:     StrategyMergedSeg,
			enableResume: true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.MultiL0InOneJob).Return(false).Maybe()
			},
			wantPlan:       &binlogPlan{},
			wantImportTask: &importViaRESTFulTask{},
		},
		{
			name:         "BinlogAutoWithSecondariesUses2PC",
			format:       meta.FormatBinlog,
			strategy:     StrategyAuto,
			enableResume: true,
			secondaries:  true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.MultiL0InOneJob).Return(false).Maybe()
			},
			wantPlan:       &binlogPlan{},
			wantImportTask: &importViaRESTFul2PCTask{},
		},
		{
			name:         "BinlogMetaOnlyBuildsNoDataTasks",
			format:       meta.FormatBinlog,
			strategy:     StrategyPerSeg,
			enableResume: true,
			metaOnly:     true,
			wantPlan:     &metaOnlyPlan{},
		},
		{
			name:         "BinlogRejectsRestoreSnap",
			format:       meta.FormatBinlog,
			strategy:     StrategyRestoreSnap,
			enableResume: true,
			wantErr:      "snapshot",
		},
		{
			name:         "BinlogRejectsImportSnap",
			format:       meta.FormatBinlog,
			strategy:     StrategyImportSnap,
			enableResume: true,
			wantErr:      "snapshot",
		},
		{
			name:         "BinlogPerSegWithSecondariesFails",
			format:       meta.FormatBinlog,
			strategy:     StrategyPerSeg,
			enableResume: true,
			secondaries:  true,
			wantErr:      "secondaries",
		},
		{
			name:         "SnapshotAutoUsesRestoreApi",
			format:       meta.FormatSnapshot,
			strategy:     StrategyAuto,
			enableResume: true,
			wantPlan:     &restoreSnapPlan{},
		},
		{
			name:         "SnapshotRestoreSnap",
			format:       meta.FormatSnapshot,
			strategy:     StrategyRestoreSnap,
			enableResume: true,
			wantPlan:     &restoreSnapPlan{},
		},
		{
			name:        "SnapshotRestoreSnapWithSecondariesFails",
			format:      meta.FormatSnapshot,
			strategy:    StrategyRestoreSnap,
			secondaries: true,
			wantErr:     "import_snap",
		},
		{
			name:         "SnapshotImportSnap",
			format:       meta.FormatSnapshot,
			strategy:     StrategyImportSnap,
			enableResume: true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.ImportSnapshot).Return(true)
			},
			wantPlan:       &importSnapPlan{},
			wantImportTask: &snapshotImportTask{},
		},
		{
			name:        "SnapshotAutoWithSecondariesUses2PC",
			format:      meta.FormatSnapshot,
			strategy:    StrategyAuto,
			secondaries: true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.ImportSnapshot).Return(true)
			},
			wantPlan:       &importSnapPlan{},
			wantImportTask: &snapshotImport2PCTask{},
		},
		{
			name:        "SnapshotImportSnapWithSecondariesUses2PC",
			format:      meta.FormatSnapshot,
			strategy:    StrategyImportSnap,
			secondaries: true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.ImportSnapshot).Return(true)
			},
			wantPlan:       &importSnapPlan{},
			wantImportTask: &snapshotImport2PCTask{},
		},
		{
			name:         "SnapshotImportSnapNeedsNewerServer",
			format:       meta.FormatSnapshot,
			strategy:     StrategyImportSnap,
			enableResume: true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.ImportSnapshot).Return(false)
			},
			wantErr: "3.0.4",
		},
		{
			name:        "SnapshotAutoWithSecondariesNeedsNewerServer",
			format:      meta.FormatSnapshot,
			strategy:    StrategyAuto,
			secondaries: true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.ImportSnapshot).Return(false)
			},
			wantErr: "3.0.4",
		},
		{
			name:         "SnapshotImportSnapMetaOnlyBuildsNoDataTasks",
			format:       meta.FormatSnapshot,
			strategy:     StrategyImportSnap,
			enableResume: true,
			metaOnly:     true,
			setupFeatures: func(cli *milvus.MockGrpc) {
				cli.EXPECT().HasFeature(milvus.ImportSnapshot).Return(true)
			},
			wantPlan: &metaOnlyPlan{},
		},
		{
			name:         "SnapshotRejectsPerSeg",
			format:       meta.FormatSnapshot,
			strategy:     StrategyPerSeg,
			enableResume: true,
			wantErr:      "binlog",
		},
		{
			name:         "SnapshotRejectsMergedSeg",
			format:       meta.FormatSnapshot,
			strategy:     StrategyMergedSeg,
			enableResume: true,
			wantErr:      "binlog",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := newSelectPlanTask(t, tc.format, tc.strategy, tc.enableResume)
			task.args.Option.MetaOnly = tc.metaOnly
			if tc.secondaries {
				task.args.Option.Secondaries = []Secondary{{Address: secondaryURL}}
				task.secondaries = []importSecondary{{addr: secondaryURL, cli: &twoPCCluster{}}}
			}
			if tc.format == meta.FormatSnapshot {
				task.snapshotSource = snapshotsource.Source{DirURI: "s3://backup-bucket/backup/mybackup", SameService: true}
			}
			if tc.setupFeatures != nil {
				grpcCli := milvus.NewMockGrpc(t)
				tc.setupFeatures(grpcCli)
				task.grpc = grpcCli
			}

			var targets []collTarget
			if tc.format == meta.FormatSnapshot {
				targets = oneSnapCollTargets()
			} else {
				targets = oneCollTargets()
			}

			plan, err := task.selectPlan(t.Context(), targets)
			if tc.wantErr != "" {
				assert.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.IsType(t, tc.wantPlan, plan)

			switch p := plan.(type) {
			case *binlogPlan:
				assertBinlogPlan(t, task, plan, tc.wantImportTask, tc.wantSaved)
			case *metaOnlyPlan:
				require.Len(t, p.colls, 1)
				assert.IsType(t, &collDDLTask{}, p.colls[0])
			case *importSnapPlan:
				require.Len(t, p.colls, 1)
				assert.IsType(t, &collDDLTask{}, p.colls[0].ddl)
				require.IsType(t, tc.wantImportTask, p.colls[0].imp)
				switch imp := p.colls[0].imp.(type) {
				case *snapshotImportTask:
					assert.Equal(t, snapURI, imp.importer.metadataURI)
					assert.JSONEq(t, `{"p1": "p1"}`, imp.importer.partitionMapping)
				case *snapshotImport2PCTask:
					assert.Equal(t, task.secondaries, imp.secondaries)
					assert.Equal(t, snapURI, imp.importer.metadataURI)
				}
			}
		})
	}
}

func TestTask_needStaging(t *testing.T) {
	for _, tc := range []struct {
		name           string
		backupProvider string
		backupBucket   string
		milvusBucket   string
		mode           storage.CopyMode
		want           bool
	}{
		{
			name:           "SameBackendSameBucketAuto",
			backupProvider: cfg.ProviderMinio,
			backupBucket:   "bucket",
			milvusBucket:   "bucket",
			mode:           storage.CopyModeAuto,
			want:           false,
		},
		{
			name:           "SameBackendSameBucketStreaming",
			backupProvider: cfg.ProviderMinio,
			backupBucket:   "bucket",
			milvusBucket:   "bucket",
			mode:           storage.CopyModeStreaming,
			want:           true,
		},
		{
			name:           "SameBackendDifferentBucket",
			backupProvider: cfg.ProviderMinio,
			backupBucket:   "bucket",
			milvusBucket:   "another",
			mode:           storage.CopyModeAuto,
			want:           true,
		},
		{
			name:           "DifferentBackendSameBucket",
			backupProvider: cfg.ProviderS3,
			backupBucket:   "bucket",
			milvusBucket:   "bucket",
			mode:           storage.CopyModeAuto,
			want:           true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := newTestTask(t, false)
			task.args.BackupStorage = newTestStorageClient(t, tc.backupProvider, tc.backupBucket)
			task.args.MilvusStorage = newTestStorageClient(t, cfg.ProviderMinio, tc.milvusBucket)
			task.copyMode = tc.mode
			assert.Equal(t, tc.want, task.needStaging())
		})
	}
}

func TestTask_mappedEZK(t *testing.T) {
	mapping := map[string]string{"old_key": "new_key"}
	for _, tc := range []struct {
		name    string
		ezk     string
		mapping map[string]string
		want    string
	}{
		{name: "Normal", ezk: "hello", want: "hello"},
		{name: "WithoutEZK", want: ""},
		{name: "WithMapping", ezk: "old_key", mapping: mapping, want: "new_key"},
		{name: "WithMappingNoMatch", ezk: "other_key", mapping: mapping, want: "other_key"},
		{name: "WithMappingEmptyEZK", mapping: mapping, want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := newTestTask(t, false)
			task.args.Option = &Option{EZKMapping: tc.mapping}
			assert.Equal(t, tc.want, task.mappedEZK(&backuppb.DatabaseBackupInfo{Ezk: tc.ezk}))
		})
	}
}

func TestBinlogPlanRejectsInvalidPartitionNames(t *testing.T) {
	for _, tc := range []struct {
		name    string
		names   []string
		message string
	}{
		{"Empty", []string{""}, "empty partition name"},
		{"Duplicate", []string{"p1", "p1"}, "duplicate partition name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := newSelectPlanTask(t, meta.FormatBinlog, StrategyPerSeg, true)
			target := oneCollTargets()[0]
			target.collBackup.PartitionBackups = nil
			for _, name := range tc.names {
				target.collBackup.PartitionBackups = append(target.collBackup.PartitionBackups, &backuppb.PartitionBackupInfo{PartitionName: name})
			}
			_, err := task.newCollBinlogTask(t.Context(), target, grpcPlannerFactory)
			require.ErrorContains(t, err, tc.message)
		})
	}
}

func TestResumeGroupsBinlogBatchesByPartitionName(t *testing.T) {
	task := newSelectPlanTask(t, meta.FormatBinlog, StrategyPerSeg, true)
	target := oneCollTargets()[0]
	coll := task.tracker.NewCollTracker(target.target, 0)
	planner := newGRPCImportPlanner(task.newImportTaskArgs(target, coll))
	for _, b := range []struct {
		name string
		l0   bool
	}{
		{"p2", false}, {"p1", false}, {"p2", true}, {"", true}, {"p1", true},
	} {
		planner.planTasks(b.name, []dirGroup{{isL0: b.l0, dirs: []partitionDir{{insertLogDir: "log"}}}})
	}
	node := task.bindBinlog(target, nil, coll, StrategyPerSeg)
	require.Len(t, node.parts, 2)
	for i, name := range []string{"p2", "p1"} {
		part := node.parts[i]
		require.Len(t, part.leveled, 1)
		require.Len(t, part.l0, 1)
		assert.Equal(t, name, part.leveled[0].(*importViaGRPCTask).partitionName)
		assert.Equal(t, name, part.l0[0].(*importViaGRPCTask).partitionName)
	}
	require.Len(t, node.globalL0, 1)
	assert.Empty(t, node.globalL0[0].(*importViaGRPCTask).partitionName)
}
