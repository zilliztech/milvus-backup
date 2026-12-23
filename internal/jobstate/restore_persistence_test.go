package jobstate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/restoreplan"
)

type memPersistenceBackend struct {
	mu   sync.Mutex
	data map[string][]byte
}

func newMemPersistenceBackend() *memPersistenceBackend {
	return &memPersistenceBackend{data: make(map[string][]byte)}
}

func (m *memPersistenceBackend) Check(ctx context.Context) error {
	return checkPersistenceBackend(ctx, m)
}

func (m *memPersistenceBackend) Load(ctx context.Context, key string) ([]byte, error) {
	if err := validatePersistenceKey(ctx, key); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.data[key]
	if !ok {
		return nil, ErrPersistenceKeyNotFound
	}
	return bytes.Clone(b), nil
}

func (m *memPersistenceBackend) Save(ctx context.Context, key string, b []byte) error {
	if err := validatePersistenceKey(ctx, key); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = bytes.Clone(b)
	return nil
}

func (m *memPersistenceBackend) Delete(ctx context.Context, key string) error {
	if err := validatePersistenceKey(ctx, key); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	return nil
}

func memPersistenceConfig() cfg.PersistenceConfig {
	config := cfg.New().Restore.Persistence
	config.Enabled.Val = true
	config.Storage.Provider.Val = "local"
	config.Storage.RootPath.Val = "mem"
	return config
}

func newStoreWithBackend(config cfg.PersistenceConfig, backend PersistenceBackend) *Store {
	store := NewStore()
	store.ConfigurePersistence(config)
	store.persistence.backend = backend
	return store
}

type faultyRestoreStore struct {
	PersistenceBackend
	saveErr, deleteErr    error
	saves, loads, deletes int
}

func (s *faultyRestoreStore) Load(ctx context.Context, id string) ([]byte, error) {
	s.loads++
	return s.PersistenceBackend.Load(ctx, id)
}

func (s *faultyRestoreStore) Save(ctx context.Context, id string, b []byte) error {
	s.saves++
	if s.saveErr != nil {
		return s.saveErr
	}
	return s.PersistenceBackend.Save(ctx, id, b)
}

func (s *faultyRestoreStore) Delete(ctx context.Context, id string) error {
	s.deletes++
	if s.deleteErr != nil {
		return s.deleteErr
	}
	return s.PersistenceBackend.Delete(ctx, id)
}

func TestNonResumableTaskSkipsPersistenceInterface(t *testing.T) {
	backend := &faultyRestoreStore{PersistenceBackend: newMemPersistenceBackend()}
	store := newStoreWithBackend(memPersistenceConfig(), backend)
	tracker, err := store.AddRestoreTask("job", false)
	require.NoError(t, err)
	tracker.SavePlan(&restoreplan.Plan{})
	tracker.Finish(assert.AnError)
	tracker.Finish(nil)
	assert.Zero(t, backend.saves)
	assert.Zero(t, backend.deletes)
}

func TestStorePersistedStateEncodingOnRetry(t *testing.T) {
	store, _, config, mem := persistenceFixture(t)
	backend := &faultyRestoreStore{PersistenceBackend: mem, saveErr: assert.AnError}
	store.persistence.backend = backend
	encodes := 0
	err := store.saveRestoreState("job", func(location persistenceLocation) ([]byte, error) {
		encodes++
		assert.Equal(t, persistenceLocationFromConfig(config), location)
		return []byte("persisted state"), nil
	})
	assert.ErrorIs(t, err, ErrPersistence)
	assert.Equal(t, 3, backend.saves)
	assert.Equal(t, 1, encodes)

	config.Enabled.Val = false
	store.ConfigurePersistence(config)
	err = store.saveRestoreState("job", func(persistenceLocation) ([]byte, error) {
		encodes++
		return nil, assert.AnError
	})
	assert.NoError(t, err)
	assert.Equal(t, 1, encodes, "disabled persistence must not encode persisted states")
}

const fixtureStagingDir = "restore-temp-job-db-coll-3480ce04-a23c-404e-ac64-0e7916111111/"

func persistenceFixture(t *testing.T) (*Store, *RestoreTracker, cfg.PersistenceConfig, *memPersistenceBackend) {
	t.Helper()
	config := memPersistenceConfig()
	mem := newMemPersistenceBackend()
	store := newStoreWithBackend(config, mem)
	tr, err := store.AddRestoreTask("job", true)
	require.NoError(t, err)
	name := collref.New("db", "coll")
	coll := tr.NewCollTracker(name, 17)
	ddl := coll.DDL()
	ddl.SetDDLProgress(3, 123)
	ddl.MarkCreateTargetPrepared()
	ddl.SetSuccess()
	batch := restoreplan.BinlogImportBatch{PartitionName: "p", L0: true, Timestamp: 234, StorageVersion: 2, Dirs: []restoreplan.Directory{{Insert: "insert", Delta: "delta", Size: 17}}}
	job := coll.NewBinlogImport(batch).Tracker
	job.Bind("remote-job")
	job.SetStagingDir(fixtureStagingDir)
	job.MarkPrimaryCompleted()
	job.MarkMirrorCompleted("secondary")
	tr.SavePlan(&restoreplan.Plan{Option: restoreplan.Option{EnableResume: true}, Strategy: restoreplan.StrategyPerSeg, Collections: []restoreplan.Collection{{Target: name, Metadata: &backuppb.CollectionBackupInfo{CollectionId: 456, CollectionName: "source"}}}})
	require.True(t, tr.Start())
	tr.Finish(assert.AnError)
	return store, tr, config, mem
}

func TestRestorePersistenceRoundTrip(t *testing.T) {
	_, original, config, mem := persistenceFixture(t)
	cold := newStoreWithBackend(config, mem)
	loaded, err := cold.restoreTracker("job")
	require.NoError(t, err)
	// Time monotonic readings do not survive encoding; compare the serialized DTO.
	before, err := original.task.encodeLocked(markerAvailable, persistenceLocationFromConfig(config))
	require.NoError(t, err)
	after, err := loaded.task.encodeLocked(markerAvailable, persistenceLocationFromConfig(config))
	require.NoError(t, err)
	assert.JSONEq(t, string(before), string(after))
	owner, plan, err := cold.StartResume("job")
	require.NoError(t, err)
	assert.Equal(t, restoreplan.StrategyPerSeg, plan.Strategy)
	jobs := owner.TrackerForCollection(collref.New("db", "coll")).TrackersForBinlogImports()
	require.Len(t, jobs, 1)
	assert.Equal(t, "remote-job", jobs[0].Tracker.job.id)
	assert.True(t, jobs[0].Tracker.CommitRequested())
	assert.True(t, jobs[0].Tracker.PrimaryCompleted())
	assert.True(t, jobs[0].Tracker.MirrorCompleted("secondary"))
	assert.Equal(t, fixtureStagingDir, jobs[0].Tracker.StagingDir())
	// Another process sees the claim, not a reusable failed persisted state.
	restart := newStoreWithBackend(config, mem)
	_, err = restart.GetRestoreTask("job")
	assert.ErrorIs(t, err, ErrRestoreConflict)
	assert.NotContains(t, restart.restoreTask, "job")
	_, _, err = restart.StartResume("job")
	assert.ErrorIs(t, err, ErrRestoreConflict)
	owner.Finish(assert.AnError)
	// A rejected stale read must not cache the old persisted state.
	_, _, err = restart.StartResume("job")
	require.NoError(t, err)
}

func TestRestorePersistenceFailures(t *testing.T) {
	store, tr, config, mem := persistenceFixture(t)
	backend := &faultyRestoreStore{PersistenceBackend: mem, saveErr: assert.AnError}
	store.persistence.backend = backend
	_, _, err := store.StartResume("job")
	assert.ErrorIs(t, err, ErrPersistence)
	assert.Equal(t, RestoreStateFail, tr.Snapshot().State)
	assert.Equal(t, 3, backend.saves)
	backend.saveErr = nil
	owner, _, err := store.StartResume("job")
	require.NoError(t, err)
	job := owner.TrackerForCollection(collref.New("db", "coll")).TrackersForBinlogImports()[0].Tracker
	job.Bind("latest-job")
	backend.saveErr = assert.AnError
	status := owner.Finish(errors.New("execution failed"))
	assert.Equal(t, "execution failed", status.ErrorMessage)
	assert.Equal(t, RestoreStateFail, status.State)
	cold := newStoreWithBackend(config, mem)
	_, _, err = cold.StartResume("job")
	assert.ErrorIs(t, err, ErrRestoreConflict)
	// A memory hit never reloads the obsolete stain. A fresh full stain is mandatory.
	backend.saveErr = nil
	_, _, err = store.StartResume("job")
	require.NoError(t, err)
	assert.Equal(t, "latest-job", job.job.id)
	saved, err := backend.Load(t.Context(), restoreStateKey("job"))
	require.NoError(t, err)
	var persistedState restorePersistedState
	require.NoError(t, json.Unmarshal(saved, &persistedState))
	assert.Equal(t, markerStain, persistedState.Marker)
	assert.Equal(t, "latest-job", persistedState.Collections[collref.New("db", "coll")].Jobs[0].ID)
	backend.deleteErr = assert.AnError
	owner.SetSuccess()
	assert.Equal(t, RestoreStateSuccess, owner.Snapshot().State)
	assert.Empty(t, owner.Snapshot().ErrorMessage)
	// Deletion is best effort, including retries through Cleanup.
	_, _, err = store.StartCleanup("job")
	assert.NoError(t, err)
	_, err = backend.Load(t.Context(), restoreStateKey("job"))
	assert.NoError(t, err)
	backend.deleteErr = nil
	_, _, err = store.StartCleanup("job")
	require.NoError(t, err)
	_, err = backend.Load(t.Context(), restoreStateKey("job"))
	assert.ErrorIs(t, err, ErrPersistenceKeyNotFound)
}

func TestCleanupPersistenceRetry(t *testing.T) {
	store, tr, config, mem := persistenceFixture(t)
	backend := &faultyRestoreStore{PersistenceBackend: mem, saveErr: assert.AnError}
	store.persistence.backend = backend
	_, _, err := store.StartCleanup("job")
	assert.ErrorIs(t, err, ErrPersistence)
	assert.Equal(t, RestoreStateFailedCleanupPending, tr.Snapshot().State)
	_, _, err = store.StartResume("job")
	assert.ErrorIs(t, err, ErrRestoreConflict)
	backend.saveErr = nil
	owner, _, err := store.StartCleanup("job")
	require.NoError(t, err)
	owner.FinishCleanup(assert.AnError)
	cold := newStoreWithBackend(config, mem)
	resumed, _, err := cold.StartCleanup("job")
	require.NoError(t, err)
	assert.Equal(t, fixtureStagingDir, resumed.TrackerForCollection(collref.New("db", "coll")).TrackersForBinlogImports()[0].Tracker.StagingDir())
	resumed.FinishCleanup(nil)
	_, err = backend.Load(t.Context(), restoreStateKey("job"))
	assert.ErrorIs(t, err, ErrPersistenceKeyNotFound)
	assert.Equal(t, RestoreStateFailedCleaned, resumed.Snapshot().State)
}

func TestRestoreConcurrentColdLoad(t *testing.T) {
	_, _, config, mem := persistenceFixture(t)
	store := newStoreWithBackend(config, mem)
	owners := make([]*RestoreTracker, 16)
	var wg sync.WaitGroup
	for i := range owners {
		wg.Go(func() { var err error; owners[i], err = store.restoreTracker("job"); assert.NoError(t, err) })
	}
	wg.Wait()
	for _, owner := range owners {
		assert.Same(t, owners[0].task, owner.task)
	}
	store.ConfigurePersistence(config)
	_, err := store.AddRestoreTask("job", true)
	assert.ErrorIs(t, err, ErrRestoreConflict)
}

func TestDecodeRestoreValidation(t *testing.T) {
	target := collref.New("db", "coll")
	cases := []struct {
		name         string
		raw          []byte
		mutateTask   func(*restoreTask)
		mutateRecord func(*restorePersistedState)
		checkCleanup bool
		wantErr      string
	}{
		{
			name: "MalformedJSON",
			raw:  []byte("{"),
		},
		{
			name:         "UnsupportedVersion",
			mutateRecord: func(s *restorePersistedState) { s.Version++ },
			wantErr:      "unsupported version",
		},
		{
			name:         "MismatchedTaskID",
			mutateRecord: func(s *restorePersistedState) { s.Status.ID = "another" },
		},
		{
			name: "SnapshotImportWithoutDDL",
			mutateTask: func(task *restoreTask) {
				task.plan.Strategy = restoreplan.StrategyImportSnap
				task.collTask[target].ddl = nil
			},
			wantErr: "missing snapshot import DDL",
		},
		{
			name: "EmptySnapshotImportWithJob",
			mutateTask: func(task *restoreTask) {
				task.plan.Strategy = restoreplan.StrategyImportSnap
				task.plan.Collections[0].HasData = false
			},
			wantErr: "empty snapshot",
		},
		{
			name: "NonemptySnapshotImportWithoutJob",
			mutateTask: func(task *restoreTask) {
				task.plan.Strategy = restoreplan.StrategyImportSnap
				task.plan.Collections[0].HasData = true
				task.collTask[target].jobs = nil
			},
			wantErr: "snapshot requires one job",
		},
		{
			name: "UnnamedNonL0Batch",
			mutateTask: func(task *restoreTask) {
				batch := task.collTask[target].jobs[0].binlogImport.batch
				batch.PartitionName = ""
				batch.L0 = false
			},
			wantErr: "empty partition name for non-L0 batch",
		},
		{
			name:         "UnsafeStagingDirStoragePrefix",
			mutateTask:   func(task *restoreTask) { task.collTask[target].jobs[0].binlogImport.stagingDir = "insert_log/" },
			checkCleanup: true,
			wantErr:      "invalid staging directory",
		},
		{
			name: "UnsafeStagingDirNonUUID",
			mutateTask: func(task *restoreTask) {
				task.collTask[target].jobs[0].binlogImport.stagingDir = "restore-temp-job-db-coll-invalid/"
			},
			checkCleanup: true,
			wantErr:      "invalid staging directory",
		},
		{
			name: "UnsafeStagingDirDifferentTask",
			mutateTask: func(task *restoreTask) {
				task.collTask[target].jobs[0].binlogImport.stagingDir = strings.Replace(fixtureStagingDir, "-job-", "-other-", 1)
			},
			checkCleanup: true,
			wantErr:      "invalid staging directory",
		},
		{
			name: "UnsafeStagingDirMissingDelimiter",
			mutateTask: func(task *restoreTask) {
				task.collTask[target].jobs[0].binlogImport.stagingDir = strings.TrimSuffix(fixtureStagingDir, "/")
			},
			checkCleanup: true,
			wantErr:      "invalid staging directory",
		},
		{
			name: "UnsafeStagingDirParentComponent",
			mutateTask: func(task *restoreTask) {
				task.collTask[target].jobs[0].binlogImport.stagingDir = fixtureStagingDir + "../"
			},
			checkCleanup: true,
			wantErr:      "invalid staging directory",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := tc.raw
			if data == nil {
				_, tr, config, _ := persistenceFixture(t)
				if tc.mutateTask != nil {
					tc.mutateTask(tr.task)
				}
				var err error
				data, err = tr.task.encodeLocked(markerAvailable, persistenceLocationFromConfig(config))
				require.NoError(t, err)
				if tc.mutateRecord != nil {
					var persisted restorePersistedState
					require.NoError(t, json.Unmarshal(data, &persisted))
					tc.mutateRecord(&persisted)
					data, err = json.Marshal(persisted)
					require.NoError(t, err)
				}
			}

			modes := []bool{false}
			if tc.checkCleanup {
				modes = []bool{false, true}
			}
			for _, cleanup := range modes {
				task, err := decodeRestore("job", data, cleanup)
				if tc.wantErr != "" {
					assert.ErrorContains(t, err, tc.wantErr)
				} else {
					assert.Error(t, err)
				}
				assert.Nil(t, task)
			}
		})
	}
}

func TestSecondaryPersistenceRoundTrip(t *testing.T) {
	_, tr, config, mem := persistenceFixture(t)
	meta := &backuppb.CollectionBackupInfo{CollectionId: 456, DbName: "db", CollectionName: "coll"}
	secondary := &restoreplan.Secondary{
		SourceID: "source",
		TargetID: "target",
		Backup: &backuppb.BackupInfo{
			Name:              "secondary-backup",
			CollectionBackups: []*backuppb.CollectionBackupInfo{meta},
		},
		TargetChannels: map[string]string{"source-channel": "target-channel"},
		Collections: map[int64]*restoreplan.SecondaryCollection{
			456: {StageBinlogs: true, Phases: [3][]restoreplan.SecondaryImport{
				{{PartitionID: 4, Batch: restoreplan.BinlogImportBatch{L0: true, Timestamp: 100}}},
			}},
		},
	}
	plan := *tr.task.plan
	plan.Secondary = secondary
	progress := NewSecondaryProgress(secondary)
	progress.Collections[456].StagingDir = "restore-temp-job-db-coll/"
	progress.StreamCheckpoint = milvus.NewStreamCheckpoint(map[string]uint64{"source-channel": 100})
	progress.Collections[456].BinlogImports[0][0] = SecondaryImportProgress{JobID: 99, State: SecondaryImportCommitting}
	tr.SaveSecondaryPlan(&plan, progress)
	tr.Finish(assert.AnError)
	cold := newStoreWithBackend(config, mem)
	loaded, err := cold.restoreTracker("job")
	require.NoError(t, err)
	assert.Equal(t, progress.Collections, loaded.SecondaryProgress().Collections)
	assert.Equal(t, secondary.TargetChannels, loaded.task.plan.Secondary.TargetChannels)
	assert.True(t, proto.Equal(protoadapt.MessageV2Of(secondary.Backup), protoadapt.MessageV2Of(loaded.task.plan.Secondary.Backup)))
	_, _, err = cold.StartResume("job")
	assert.NoError(t, err)
	for _, dir := range []string{"insert_log/", "restore-temp-job-db-other/"} {
		progress.Collections[456].StagingDir = dir
		data, err := tr.task.encodeLocked(markerStain, persistenceLocationFromConfig(config))
		require.NoError(t, err)
		_, err = decodeRestore("job", data, true)
		assert.ErrorContains(t, err, "invalid staging directory")
	}
}

func TestPersistenceMemoryPriorityAndPreparationFailure(t *testing.T) {
	store, tr, config, mem := persistenceFixture(t)
	// An inaccessible startup backend cannot force a reload of an in-memory task.
	invalid := config
	invalid.Storage.Provider.Val = "invalid"
	store.ConfigurePersistence(invalid)
	status, err := store.GetRestoreTask("job")
	require.NoError(t, err)
	assert.Equal(t, tr.Snapshot(), status)
	fresh := newStoreWithBackend(config, mem)
	tracker, err := fresh.AddRestoreTask("unprepared", true)
	require.NoError(t, err)
	tracker.Finish(assert.AnError)
	_, err = mem.Load(t.Context(), restoreStateKey("unprepared"))
	assert.ErrorIs(t, err, ErrPersistenceKeyNotFound)
}

func TestMetaOnlyPersistenceRetainsDDL(t *testing.T) {
	_, tr, config, mem := persistenceFixture(t)
	name := collref.New("db", "coll")
	tr.task.plan.Option.MetaOnly = true
	tr.task.collTask[name].jobs = nil
	tr.Finish(assert.AnError)
	cold := newStoreWithBackend(config, mem)
	owner, plan, err := cold.StartResume("job")
	require.NoError(t, err)
	assert.True(t, plan.Option.MetaOnly)
	ddl := owner.TrackerForCollection(name).DDL()
	assert.Equal(t, RestoreDDLSuccess, ddl.State())
	step, id := ddl.DDLProgress()
	assert.Equal(t, 3, step)
	assert.EqualValues(t, 123, id)
	assert.True(t, ddl.CreateTargetPrepared())
}

func TestColdCleanupNeverPublishesResumableProgress(t *testing.T) {
	for _, marker := range []string{markerAvailable, markerStain} {
		name := "Available"
		if marker == markerStain {
			name = "Stain"
		}
		t.Run(name, func(t *testing.T) {
			_, original, config, mem := persistenceFixture(t)
			require.NoError(t, original.task.saveLocked(marker))
			cold := newStoreWithBackend(config, mem)
			// Pause between loading the resource records and admitting Cleanup.
			// Concurrent readers must already see Pending, never an ordinary Failed task.
			_, err := cold.loadRestore("job", true)
			require.NoError(t, err)
			status, err := cold.GetRestoreTask("job")
			require.NoError(t, err)
			assert.Equal(t, RestoreStateFailedCleanupPending, status.State)
			_, _, err = cold.StartResume("job")
			assert.ErrorIs(t, err, ErrRestoreConflict)
		})
	}
}

func TestDisabledPersistenceUsesMemoryOnly(t *testing.T) {
	_, _, config, mem := persistenceFixture(t)
	before, err := mem.Load(t.Context(), restoreStateKey("job"))
	require.NoError(t, err)
	config.Enabled.Val = false
	disabled := NewStore()
	disabled.ConfigurePersistence(config)
	// Do not load or reserve IDs from the disabled durable namespace.
	_, err = disabled.GetRestoreTask("job")
	assert.ErrorIs(t, err, ErrTaskNotFound)
	tracker, err := disabled.AddRestoreTask("job", true)
	require.NoError(t, err)
	tracker.SavePlan(&restoreplan.Plan{})
	status := tracker.Finish(assert.AnError)
	assert.Equal(t, RestoreStateFail, status.State)
	owner, _, err := disabled.StartResume("job")
	require.NoError(t, err)
	assert.Same(t, tracker.task, owner.task)
	status = owner.Finish(nil)
	assert.Equal(t, RestoreStateSuccess, status.State)
	after, err := mem.Load(t.Context(), restoreStateKey("job"))
	require.NoError(t, err)
	assert.Equal(t, before, after, "disabled persistence must neither save progress nor delete old persisted states")
}

func TestAddRestoreTaskOnlyRegistersInMemory(t *testing.T) {
	t.Run("ExistingPersistedStateIsNotReadOrModified", func(t *testing.T) {
		_, _, config, mem := persistenceFixture(t)
		before, err := mem.Load(t.Context(), restoreStateKey("job"))
		require.NoError(t, err)
		fresh := NewStore()
		fresh.ConfigurePersistence(config)
		tracker, err := fresh.AddRestoreTask("job", true)
		require.NoError(t, err)
		assert.Equal(t, RestoreStateInitial, tracker.Snapshot().State)
		assert.Empty(t, tracker.Snapshot().Colls)
		assert.Nil(t, fresh.persistence.backend)
		after, err := mem.Load(t.Context(), restoreStateKey("job"))
		require.NoError(t, err)
		assert.Equal(t, before, after)
	})

	t.Run("UnavailableStorageDoesNotBlockCreation", func(t *testing.T) {
		config := cfg.New().Restore.Persistence
		config.Enabled.Val = true
		config.Storage.Provider.Val = "local"
		config.Storage.RootPath.Val = filepath.Join(t.TempDir(), "not-a-directory")
		require.NoError(t, os.WriteFile(config.Storage.RootPath.Val, []byte("occupied"), 0600))
		store := NewStore()
		store.ConfigurePersistence(config)
		tracker, err := store.AddRestoreTask("job", true)
		require.NoError(t, err)
		tracker.SavePlan(&restoreplan.Plan{})
		status := tracker.Finish(assert.AnError)
		assert.Equal(t, RestoreStateFail, status.State)
		assert.Equal(t, assert.AnError.Error(), status.ErrorMessage)
		_, _, err = store.StartResume("job")
		assert.ErrorIs(t, err, ErrPersistence)
		assert.Equal(t, RestoreStateFail, tracker.Snapshot().State)
		// Once storage recovers, Resume must write its marker before executing.
		require.NoError(t, os.Remove(config.Storage.RootPath.Val))
		_, _, err = store.StartResume("job")
		require.NoError(t, err)
		assert.Equal(t, RestoreStateExecuting, tracker.Snapshot().State)
	})

	t.Run("DuplicateMemoryIDKeepsOriginalTask", func(t *testing.T) {
		store := NewStore()
		original, err := store.AddRestoreTask("job", true)
		require.NoError(t, err)
		original.SetExecuting()
		duplicate, err := store.AddRestoreTask("job", false)
		assert.ErrorIs(t, err, ErrRestoreConflict)
		assert.Nil(t, duplicate)
		assert.Same(t, original.task, store.restoreTask["job"])
		status, err := store.GetRestoreTask("job")
		require.NoError(t, err)
		assert.Equal(t, RestoreStateExecuting, status.State)
		assert.True(t, status.EnableResume)
	})

	t.Run("TasksUseSystemConfiguration", func(t *testing.T) {
		config := memPersistenceConfig()
		mem := newMemPersistenceBackend()
		store := NewStore()
		tracker, err := store.AddRestoreTask("job", true)
		require.NoError(t, err)
		store.ConfigurePersistence(config)
		store.persistence.backend = mem
		tracker.SavePlan(&restoreplan.Plan{})
		tracker.Finish(assert.AnError)
		cold := newStoreWithBackend(config, mem)
		_, _, err = cold.StartResume("job")
		assert.NoError(t, err)
	})
}
