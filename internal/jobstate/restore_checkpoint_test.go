package jobstate

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/restoreplan"
)

func progressConfig() cfg.PersistenceConfig {
	c := memPersistenceConfig()
	c.SaveOnProgress.Val = true
	return c
}

func progressFixture(t testing.TB, store *Store, n int) (*RestoreTracker, []*RestoreJobTracker) {
	t.Helper()
	tr, err := store.AddRestoreTask("job", true)
	require.NoError(t, err)
	require.True(t, tr.Start())
	name := collref.New("db", "coll")
	coll := tr.NewCollTracker(name, int64(n))
	coll.DDL()
	jobs := make([]*RestoreJobTracker, n)
	for i := range jobs {
		jobs[i] = coll.NewBinlogImport(restoreplan.BinlogImportBatch{PartitionName: "p", Dirs: []restoreplan.Directory{{Insert: fmt.Sprintf("insert/%d", i), Size: 1}}}).Tracker
	}
	tr.SavePlan(&restoreplan.Plan{Option: restoreplan.Option{EnableResume: true}, Strategy: restoreplan.StrategyPerSeg, Collections: []restoreplan.Collection{{Target: name, Metadata: &backuppb.CollectionBackupInfo{CollectionId: 123}}}})
	return tr, jobs
}

func TestGetDoesNotCacheRunningCheckpoint(t *testing.T) {
	mem := newMemPersistenceBackend()
	tr, jobs := progressFixture(t, newStoreWithBackend(progressConfig(), mem), 1)
	reader := newStoreWithBackend(progressConfig(), mem)
	_, err := reader.GetRestoreTask("job")
	require.NoError(t, err)

	jobs[0].Bind("accepted")
	jobs[0].SetCompleted()
	tr.Finish(nil)
	_, _, err = reader.StartResume("job")
	assert.ErrorIs(t, err, ErrTaskNotFound)
}

func TestProgressCheckpoint(t *testing.T) {
	name := collref.New("db", "coll")
	backend := &faultyRestoreStore{PersistenceBackend: newMemPersistenceBackend()}
	restart := func() *Store { return newStoreWithBackend(progressConfig(), backend) }
	tr, jobs := progressFixture(t, restart(), 2)
	assert.Equal(t, 1, backend.saves)
	ddl := tr.TrackerForCollection(name).DDL()
	ddl.MarkCreateTargetPrepared()
	ddl.SetDDLProgress(2, 123)
	jobs[0].Bind("first")
	jobs[0].SetCompleted()
	jobs[1].Bind("second")
	jobs[1].MarkCommitRequested()
	jobs[1].MarkMirrorCompleted("mirror")
	saves := backend.saves
	jobs[1].SetProgress(30)
	jobs[1].Bind("second")
	assert.Equal(t, saves, backend.saves)
	cold := restart()
	status, err := cold.GetRestoreTask("job")
	require.NoError(t, err)
	assert.Equal(t, RestoreStateFail, status.State)
	assert.Contains(t, status.ErrorMessage, "interrupted")
	resumed, _, err := cold.StartResume("job")
	require.NoError(t, err)
	coll := resumed.TrackerForCollection(name)
	step, id := coll.DDL().DDLProgress()
	assert.Equal(t, 2, step)
	assert.EqualValues(t, 123, id)
	assert.True(t, coll.DDL().CreateTargetPrepared())
	batch := coll.TrackersForBinlogImports()
	require.Len(t, batch, 2)
	jobID, done := batch[0].Tracker.Current()
	assert.True(t, done)
	assert.Equal(t, "first", jobID)
	assert.True(t, batch[1].Tracker.CommitRequested())
	assert.True(t, batch[1].Tracker.MirrorCompleted("mirror"))
	batch[1].Tracker.SetCompleted()
	again, _, err := restart().StartResume("job")
	require.NoError(t, err)
	assert.Equal(t, RestoreJobCompleted, again.Snapshot().Colls[name].Jobs[1].State)
	backend.deleteErr = assert.AnError
	assert.Equal(t, RestoreStateSuccess, again.Finish(nil).State)
	_, _, err = restart().StartResume("job")
	assert.ErrorIs(t, err, ErrRestoreConflict)
	backend.deleteErr = nil
	owner, _, err := restart().StartCleanup("job")
	require.NoError(t, err)
	assert.Nil(t, owner)
	_, err = restart().GetRestoreTask("job")
	assert.ErrorIs(t, err, ErrTaskNotFound)
}

func TestCheckpointFailurePreservesBusinessResult(t *testing.T) {
	b := &faultyRestoreStore{PersistenceBackend: newMemPersistenceBackend()}
	tr, jobs := progressFixture(t, newStoreWithBackend(progressConfig(), b), 1)
	b.saveErr = assert.AnError
	jobs[0].Bind("one")
	assert.Equal(t, 4, b.saves)
	id, done := jobs[0].Current()
	assert.Equal(t, "one", id)
	assert.False(t, done)
	b.saveErr = nil
	jobs[0].SetCompleted()
	cold := newStoreWithBackend(progressConfig(), b)
	status, err := cold.GetRestoreTask("job")
	require.NoError(t, err)
	job := status.Colls[collref.New("db", "coll")].Jobs[0]
	assert.Equal(t, "one", job.ID)
	assert.Equal(t, RestoreJobCompleted, job.State)
	b.saveErr = assert.AnError
	assert.Equal(t, RestoreStateSuccess, tr.Finish(nil).State)
	assert.Equal(t, 1, b.deletes)
}

type blockedProgressBackend struct {
	PersistenceBackend
	started, release chan struct{}
	once             sync.Once
	saves            int
	failSecond       bool
}

func (b *blockedProgressBackend) Save(ctx context.Context, key string, data []byte) error {
	b.once.Do(func() {
		close(b.started)
		select {
		case <-b.release:
		case <-ctx.Done():
		}
	})
	b.saves++
	// Exhaust all three attempts for the first queued snapshot.
	if b.failSecond && b.saves >= 2 && b.saves <= 4 {
		return assert.AnError
	}
	return b.PersistenceBackend.Save(ctx, key, data)
}

func TestQueuedProgressCheckpoints(t *testing.T) {
	for _, tc := range []struct {
		name       string
		failSecond bool
		wantSaves  int
	}{
		{"Coalesce", false, 2},
		{"RetryFailedSnapshot", true, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := newMemPersistenceBackend()
			store := newStoreWithBackend(progressConfig(), mem)
			tr, jobs := progressFixture(t, store, 32)
			b := &blockedProgressBackend{PersistenceBackend: mem, started: make(chan struct{}), release: make(chan struct{}), failSecond: tc.failSecond}
			store.persistence.backend = b
			w := tr.task.writer
			initial := w.version.Load()
			var wg sync.WaitGroup
			wg.Go(func() { jobs[0].Bind("0") })
			<-b.started
			for i := 1; i < len(jobs); i++ {
				wg.Go(func() { jobs[i].Bind(fmt.Sprint(i)) })
			}
			assert.Eventually(t, func() bool {
				return w.version.Load() == initial+uint64(len(jobs))
			}, 5*time.Second, time.Millisecond)
			close(b.release)
			wg.Wait()
			assert.Equal(t, tc.wantSaves, b.saves)

			cold := newStoreWithBackend(progressConfig(), mem)
			status, err := cold.GetRestoreTask("job")
			require.NoError(t, err)
			saved := status.Colls[collref.New("db", "coll")].Jobs
			require.Len(t, saved, len(jobs))
			for i, job := range saved {
				assert.Equal(t, fmt.Sprint(i), job.ID)
			}
		})
	}
}

func TestQueuedCheckpointAfterFinish(t *testing.T) {
	mem := newMemPersistenceBackend()
	tr, jobs := progressFixture(t, newStoreWithBackend(progressConfig(), mem), 1)
	w := tr.task.writer
	initial := w.version.Load()
	w.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		jobs[0].SetCompleted()
	}()
	assert.Eventually(t, func() bool { return w.version.Load() > initial }, 5*time.Second, time.Millisecond)
	tr.Finish(nil)
	w.mu.Unlock()
	<-done
	_, err := mem.Load(t.Context(), restoreStateKey("job"))
	assert.ErrorIs(t, err, ErrPersistenceKeyNotFound)
}

func TestConcurrentProgressCheckpoint(t *testing.T) {
	mem := newMemPersistenceBackend()
	store := newStoreWithBackend(progressConfig(), mem)
	tr, jobs := progressFixture(t, store, 8)
	b := &blockedProgressBackend{PersistenceBackend: mem, started: make(chan struct{}), release: make(chan struct{})}
	store.persistence.backend = b
	var wg sync.WaitGroup
	for i, j := range jobs {
		wg.Go(func() { j.Bind(fmt.Sprint(i)); j.MarkMirrorCompleted("secondary"); j.SetCompleted() })
	}
	<-b.started
	read := make(chan struct{})
	go func() { tr.Snapshot(); close(read) }()
	select {
	case <-read:
	case <-time.After(2 * time.Second):
		assert.Fail(t, "status blocked behind save")
	}
	close(b.release)
	wg.Wait()
	data, err := mem.Load(t.Context(), restoreStateKey("job"))
	require.NoError(t, err)
	var saved restorePersistedState
	require.NoError(t, json.Unmarshal(data, &saved))
	assert.Equal(t, markerRunning, saved.Marker)
	for _, job := range saved.Collections[collref.New("db", "coll")].Jobs {
		assert.Equal(t, RestoreJobCompleted, job.State)
		assert.True(t, job.CompletedMirrors["secondary"])
	}
	cold := newStoreWithBackend(progressConfig(), mem)
	_, _, err = cold.StartCleanup("job")
	require.NoError(t, err)
	_, _, err = newStoreWithBackend(progressConfig(), mem).StartResume("job")
	assert.ErrorIs(t, err, ErrRestoreConflict)
}

func BenchmarkRestoreCheckpoint(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			tr, _ := progressFixture(b, newStoreWithBackend(progressConfig(), newMemPersistenceBackend()), n)
			b.ReportAllocs()
			for b.Loop() {
				tr.task.writer.checkpoint()
			}
		})
	}
}

func TestCheckpointPolicy(t *testing.T) {
	t.Run("DisabledPreservesStain", func(t *testing.T) {
		mem := newMemPersistenceBackend()
		progressFixture(t, newStoreWithBackend(progressConfig(), mem), 1)
		disabled := newStoreWithBackend(memPersistenceConfig(), mem)
		_, _, err := disabled.StartResume("job")
		require.NoError(t, err)
		_, _, err = newStoreWithBackend(progressConfig(), mem).StartResume("job")
		assert.ErrorIs(t, err, ErrRestoreConflict)
	})
	t.Run("OnlyCriticalUpdatesSave", func(t *testing.T) {
		for _, enabled := range []bool{false, true} {
			c := memPersistenceConfig()
			c.SaveOnProgress.Val = enabled
			b := &faultyRestoreStore{PersistenceBackend: newMemPersistenceBackend()}
			tr, jobs := progressFixture(t, newStoreWithBackend(c, b), 1)
			ddl := tr.TrackerForCollection(collref.New("db", "coll")).DDL()
			ddl.SetExecuting()
			j := jobs[0]
			j.SetRunning()
			j.SetProgress(10)
			assert.Zero(t, b.loads)
			expected := 0
			if enabled {
				expected = 1
			}
			assert.Equal(t, expected, b.saves)
			j.Bind("42")
			j.SetProgress(80)
			j.Bind("42")
			j.Bind("")
			assert.Equal(t, 3*expected, b.saves)
			id, done := j.Current()
			assert.Empty(t, id)
			assert.False(t, done)
			tr.Finish(assert.AnError)
			assert.Equal(t, 3*expected+1, b.saves)
		}
	})
}

func secondaryCheckpointFixture(t *testing.T) (*Store, *RestoreTracker, *SecondaryCollectionProgress, PersistenceBackend) {
	t.Helper()
	mem := newMemPersistenceBackend()
	store := newStoreWithBackend(progressConfig(), mem)
	tr, err := store.AddRestoreTask("job", true)
	require.NoError(t, err)
	require.True(t, tr.Start())
	coll := tr.NewCollTracker(collref.New("db", "coll"), 1)
	coll.DDL()
	coll.NewJob(1)
	plan := &restoreplan.Secondary{
		Backup:      &backuppb.BackupInfo{CollectionBackups: []*backuppb.CollectionBackupInfo{{CollectionId: 1, DbName: "db", CollectionName: "coll"}}},
		Collections: map[int64]*restoreplan.SecondaryCollection{1: {StageBinlogs: true, Phases: [3][]restoreplan.SecondaryImport{make([]restoreplan.SecondaryImport, 32)}}},
	}
	progress := NewSecondaryProgress(plan)
	progress.StreamCheckpoint = milvus.NewStreamCheckpoint(map[string]uint64{"ch": 10})
	tr.SaveSecondaryPlan(&restoreplan.Plan{Secondary: plan}, progress)
	return store, tr, progress.Collections[1], mem
}

func TestQueuedSecondaryCheckpoints(t *testing.T) {
	store, tr, c, mem := secondaryCheckpointFixture(t)
	b := &blockedProgressBackend{PersistenceBackend: mem, started: make(chan struct{}), release: make(chan struct{})}
	store.persistence.backend = b
	w := tr.task.writer
	initial := w.version.Load()
	ops := c.BinlogImports[0]
	var wg sync.WaitGroup
	wg.Go(func() { ops[0].Set(1, SecondaryImportCompleted) })
	<-b.started
	for i := 1; i < len(ops); i++ {
		wg.Go(func() { ops[i].Set(int64(i+1), SecondaryImportCompleted) })
	}
	wg.Go(func() { c.SetStagingDir(SecondaryStagingDir("job", "db", "coll")) })
	assert.Eventually(t, func() bool {
		return w.version.Load() == initial+uint64(len(ops))+1
	}, 5*time.Second, time.Millisecond)
	close(b.release)
	wg.Wait()
	assert.Equal(t, 2, b.saves)

	cold := newStoreWithBackend(progressConfig(), mem)
	owner, _, err := cold.StartResume("job")
	require.NoError(t, err)
	saved := owner.SecondaryProgress().Collections[1]
	assert.Equal(t, SecondaryStagingDir("job", "db", "coll"), saved.StagingDir)
	require.Len(t, saved.BinlogImports[0], len(ops))
	for i, op := range saved.BinlogImports[0] {
		assert.EqualValues(t, i+1, op.JobID)
		assert.Equal(t, SecondaryImportCompleted, op.State)
	}
}

func TestSecondaryCheckpointConcurrentImports(t *testing.T) {
	_, _, c, mem := secondaryCheckpointFixture(t)
	c.SetStagingDir(SecondaryStagingDir("job", "db", "coll"))
	var wg sync.WaitGroup
	for i := range c.BinlogImports[0] {
		wg.Go(func() {
			op := &c.BinlogImports[0][i]
			op.Set(int64(i+1), SecondaryImportPending)
			op.Set(op.JobID, SecondaryImportCommitting)
		})
	}
	wg.Wait()
	cold := newStoreWithBackend(progressConfig(), mem)
	owner, _, err := cold.StartResume("job")
	require.NoError(t, err)
	recovered := owner.SecondaryProgress().Collections[1]
	assert.Equal(t, c.StagingDir, recovered.StagingDir)
	for i, op := range recovered.BinlogImports[0] {
		assert.EqualValues(t, i+1, op.JobID)
		assert.Equal(t, SecondaryImportCommitting, op.State)
	}
}
