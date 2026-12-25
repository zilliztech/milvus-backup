package restore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/storage"
)

type twoPCHarness struct {
	events []string
	mu     sync.Mutex
}

func newTwoPCHarness() *twoPCHarness {
	return &twoPCHarness{}
}

func (h *twoPCHarness) cluster(name string, states ...string) *twoPCCluster {
	return &twoPCCluster{
		name:   name,
		log:    &h.events,
		logMu:  &h.mu,
		states: states,
		reason: "disk quota exceeded",
	}
}

// twoPCCluster is a scripted Restful endpoint for the two-phase import tests.
// It answers GetBulkInsertState from a sequence (repeating the last entry),
// captures how the job was created, and appends every lifecycle call to a log
// shared with the other cluster, so a test can assert the order of events
// across the two ends — and that the secondary ends never get a lifecycle call
// at all, since a replication target refuses client-side commit/abort.
type twoPCCluster struct {
	name string

	log   *[]string
	logMu *sync.Mutex

	states   []string
	calls    int
	progress int

	manualCommit  bool
	gotBulkInsert milvus.BulkInsertV2Input
	recordStates  bool
	commitErr     error
	abortErr      error
	describeErr   error
	reason        string
}

func (c *twoPCCluster) record(op string) {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	*c.log = append(*c.log, c.name+":"+op)
}

func (c *twoPCCluster) BulkInsert(_ context.Context, in milvus.BulkInsertV2Input) (string, error) {
	c.manualCommit = in.ManualCommit
	c.gotBulkInsert = in
	c.record("create")
	return fmt.Sprintf("job%d", c.count("create")), nil
}

func (c *twoPCCluster) GetBulkInsertState(_ context.Context, _ string, jobID string) (*milvus.GetProcessResp, error) {
	if c.describeErr != nil {
		return nil, c.describeErr
	}
	i := min(c.calls, len(c.states)-1)
	c.calls++

	resp := &milvus.GetProcessResp{}
	if c.states[i] == "missing" {
		resp.Code = 2101
		resp.Message = "import job does not exist, jobID=" + jobID
		return resp, nil
	}
	resp.Data.State = c.states[i]
	resp.Data.Progress = c.progress
	if c.recordStates {
		c.record("state:" + c.states[i])
	}
	if c.states[i] == string(milvus.ImportStateFailed) {
		resp.Data.Reason = c.reason
	}
	return resp, nil
}

func (c *twoPCCluster) GetSegmentInfo(context.Context, string, int64, int64) (*milvus.SegmentInfo, error) {
	return nil, nil
}

func (c *twoPCCluster) CommitImport(context.Context, string, string) error {
	c.record("commit")
	return c.commitErr
}

func (c *twoPCCluster) AbortImport(context.Context, string, string) error {
	c.record("abort")
	return c.abortErr
}

func (c *twoPCCluster) count(op string) int {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	n := 0
	for _, e := range *c.log {
		if e == c.name+":"+op {
			n++
		}
	}
	return n
}

// newTwoPCTask builds the two-phase task against the scripted clusters, with no
// staging: the dirs are treated as already readable by the target.
func newTwoPCTask(t *testing.T, enableResume bool, local *twoPCCluster, secondaries ...*twoPCCluster) *importViaRESTFul2PCTask {
	t.Helper()
	target := collref.New("db", "coll")
	restoreTracker, addErr := jobstate.NewStore().AddRestoreTask("task1", enableResume)
	require.NoError(t, addErr)
	collTracker := restoreTracker.NewCollTracker(target, 1)

	importer := &restfulImporter{
		args: importTaskArgs{
			taskID:        "task1",
			target:        target,
			milvusStorage: newTestStorageClient(t, cfg.ProviderMinio),
			restfulCli:    local,
			jobs:          collTracker,
			logger:        zap.NewNop(),
		},

		partitionName: "p1",
		dirs:          []partitionDir{{insertLogDir: "insert", size: 1}},
	}
	importer.job = importer.args.registerImport("p1", dirGroup{}, importer.dirs)
	importSecondaries := make([]importSecondary, 0, len(secondaries))
	for _, s := range secondaries {
		importSecondaries = append(importSecondaries, importSecondary{addr: s.name, cli: s})
	}
	return &importViaRESTFul2PCTask{importer: importer, secondaries: importSecondaries}
}

func TestImportViaRESTFul2PCTaskExecute(t *testing.T) {
	// The happy path commits on the local cluster only; the secondary mirrors
	// are committed by the replicated fence message, so the task just waits
	// them out and never issues a lifecycle call against a secondary.
	t.Run("CommitsLocalThenWaitsSecondaries", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local",
				string(milvus.ImportStateImporting),
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary := h.cluster("secondary",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCommitting),
				string(milvus.ImportStateCompleted))

			task := newTwoPCTask(t, true, local, secondary)
			require.NoError(t, task.Execute(t.Context()))

			assert.True(t, local.manualCommit)
			assert.Equal(t, []string{"local:create", "local:commit"}, h.events)
			assert.Zero(t, local.count("abort"))
			assert.Zero(t, secondary.count("commit"))
			assert.Zero(t, secondary.count("abort"))
		})
	})

	// Past the local commit there is no way back: a mirror that fails on its
	// own does not take the replicated commit, so the error says the two ends
	// have diverged — and nothing aborts, the local data stays.
	t.Run("SecondaryMirrorFailureDiverges", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary := h.cluster("secondary",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateFailed))

			task := newTwoPCTask(t, true, local, secondary)
			err := task.Execute(t.Context())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "disk quota exceeded")
			assert.Contains(t, err.Error(), "already committed")
			assert.Contains(t, err.Error(), "diverge")

			err = task.Execute(t.Context())
			require.ErrorContains(t, err, "already committed")

			assert.Equal(t, []string{"local:create", "local:commit"}, h.events)
			assert.Zero(t, local.count("abort"))
			assert.Zero(t, secondary.count("abort"))
		})
	})

	// A failure before the commit aborts the local job; the abort's rollback
	// message replicates and fails the mirrors, so the secondaries are never
	// called.
	t.Run("LocalFailureAbortsLocally", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local", string(milvus.ImportStateFailed))
			secondary := h.cluster("secondary", string(milvus.ImportStateUncommitted))

			task := newTwoPCTask(t, true, local, secondary)
			err := task.Execute(t.Context())
			require.ErrorContains(t, err, "disk quota exceeded")

			assert.Equal(t, []string{"local:create", "local:abort"}, h.events)
			assert.Zero(t, secondary.count("commit"))
			assert.Zero(t, secondary.count("abort"))
		})
	})

	// The mirror is created around the submit, so a secondary that still has no
	// trace of the job a minute later means the secondary is wrong, not slow.
	t.Run("SecondaryMirrorTimeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local", string(milvus.ImportStateUncommitted))
			secondary := h.cluster("secondary", "missing")

			task := newTwoPCTask(t, false, local, secondary)
			err := task.Execute(t.Context())
			require.ErrorContains(t, err, "secondaries option")

			assert.Equal(t, []string{"local:create", "local:abort"}, h.events)
		})
	})

	// A mirror that takes a few polls to show up is waited for.
	t.Run("SecondaryMirrorAppearsLate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary := h.cluster("secondary",
				"", "",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))

			task := newTwoPCTask(t, false, local, secondary)
			require.NoError(t, task.Execute(t.Context()))
			assert.Equal(t, []string{"local:create", "local:commit"}, h.events)
		})
	})

	// A retried task can meet a secondary mirror that is already committing:
	// the crashed first run's commit replicated before the retry got there.
	t.Run("SecondaryAlreadyCommitting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary := h.cluster("secondary",
				string(milvus.ImportStateCommitting),
				string(milvus.ImportStateCompleted))

			task := newTwoPCTask(t, true, local, secondary)
			require.NoError(t, task.Execute(t.Context()))
			assert.Zero(t, secondary.count("commit"))
		})
	})

	// Every secondary must show the mirror before the local commit, and every
	// secondary's mirror is waited out after it.
	t.Run("TwoSecondaries", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary1 := h.cluster("secondary1",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary2 := h.cluster("secondary2", "missing",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))

			task := newTwoPCTask(t, true, local, secondary1, secondary2)
			require.NoError(t, task.Execute(t.Context()))
			assert.Equal(t, []string{"local:create", "local:commit"}, h.events)
			assert.Zero(t, secondary1.count("commit"))
			assert.Zero(t, secondary2.count("commit"))
		})
	})

	// A mirror that never finishes after the local commit means the fence did
	// not land; the timeout names the secondary and points at the stream.
	t.Run("SecondaryCommitTimeoutNamesIt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary1 := h.cluster("secondary1",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary2 := h.cluster("secondary2", string(milvus.ImportStateUncommitted))

			task := newTwoPCTask(t, true, local, secondary1, secondary2)
			err := task.Execute(t.Context())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "secondary2")
			assert.Contains(t, err.Error(), "replication stream")
		})
	})
}

func TestTwoPCResumeAfterLostCommitResponse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		phase   milvus.ImportState
		commits int
	}{
		{"Uncommitted", milvus.ImportStateUncommitted, 2},
		{"Committing", milvus.ImportStateCommitting, 1},
		{"Completed", milvus.ImportStateCompleted, 1},
		{"Failed", milvus.ImportStateFailed, 1},
		{"Missing", "missing", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("primary", string(milvus.ImportStateUncommitted))
			secondary := h.cluster("secondary", string(milvus.ImportStateUncommitted))
			task := newTwoPCTask(t, true, local, secondary)
			local.commitErr = assert.AnError
			require.ErrorIs(t, task.Execute(t.Context()), assert.AnError)
			id, done := task.importer.job.Current()
			assert.Equal(t, "job1", id)
			assert.False(t, done)

			local.commitErr = nil
			local.reason = "failed to read"
			local.states = []string{string(tc.phase), string(milvus.ImportStateCompleted)}
			local.calls = 0
			secondary.states = []string{string(milvus.ImportStateCompleted)}
			err := task.Execute(t.Context())
			if tc.phase == milvus.ImportStateFailed || tc.phase == "missing" {
				require.ErrorContains(t, err, "after commit was requested")
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, 1, local.count("create"))
			assert.Zero(t, local.count("abort"))
			assert.Equal(t, tc.commits, local.count("commit"))
		})
	}
}

func TestTwoPCResumeReplacesConfirmedPreCommitFailure(t *testing.T) {
	h := newTwoPCHarness()
	local := h.cluster("primary", string(milvus.ImportStateFailed))
	secondary := h.cluster("secondary", string(milvus.ImportStateCompleted))
	task := newTwoPCTask(t, true, local, secondary)
	require.ErrorContains(t, task.Execute(t.Context()), "disk quota exceeded")
	local.abortErr = assert.AnError
	require.ErrorIs(t, task.Execute(t.Context()), assert.AnError)
	assert.Equal(t, 1, local.count("create"))
	id, done := task.importer.job.Current()
	assert.Equal(t, "job1", id)
	assert.False(t, done)

	local.abortErr = nil
	local.calls = 0
	local.states = []string{string(milvus.ImportStateFailed), string(milvus.ImportStateUncommitted), string(milvus.ImportStateCompleted)}
	require.NoError(t, task.Execute(t.Context()))
	id, done = task.importer.job.Current()
	assert.Equal(t, "job2", id)
	assert.True(t, done)
	assert.Equal(t, 2, local.count("create"))
	assert.Equal(t, 1, local.count("commit"))
}

func TestTwoPCResumeRetainsStagedBinlogs(t *testing.T) {
	h := newTwoPCHarness()
	local := h.cluster("primary", string(milvus.ImportStateUncommitted), string(milvus.ImportStateUncommitted), string(milvus.ImportStateCompleted))
	secondary := h.cluster("secondary", string(milvus.ImportStateCompleted))
	task := newTwoPCTask(t, true, local, secondary)
	im := task.importer
	im.args.staging = true
	im.args.backupDir = t.TempDir() + "/"
	im.args.milvusRootPath = t.TempDir()
	im.args.backupStorage = newTestStorageClient(t, cfg.ProviderLocal)
	im.args.milvusStorage = newTestStorageClient(t, cfg.ProviderLocal)
	copier, err := storage.NewCopier(im.args.backupStorage, im.args.milvusStorage, storage.CopierOpt{Concurrency: 1})
	require.NoError(t, err)
	im.args.copier = copier
	src := filepath.Join(im.args.backupDir, "insert")
	require.NoError(t, os.Mkdir(src, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(src, "log"), []byte("binlog"), 0o644))
	im.dirs = []partitionDir{{insertLogDir: src + "/"}}

	secondary.describeErr = assert.AnError
	require.ErrorIs(t, task.Execute(t.Context()), assert.AnError)
	dir := im.job.StagingDir()
	require.NotEmpty(t, dir)
	file := filepath.Join(im.args.milvusRootPath, dir, "insert", "log")
	assert.FileExists(t, file)
	assert.Zero(t, local.count("abort"))
	secondary.describeErr = milvus.ErrImportJobNotFound
	local.calls = 0
	require.ErrorIs(t, task.Execute(t.Context()), milvus.ErrImportJobNotFound)
	assert.Equal(t, 1, local.count("create"))
	assert.Zero(t, local.count("abort"))
	assert.FileExists(t, file)
	secondary.describeErr = nil
	require.NoError(t, os.RemoveAll(src))
	require.NoError(t, task.Execute(t.Context()))
	assert.Equal(t, 1, local.count("create"))
	assert.NoFileExists(t, file)
	assert.Empty(t, im.job.StagingDir())
}

func TestTwoPCResubmitRecopiesIntoSavedDirectory(t *testing.T) {
	local, _, _ := newLocalGRPCTask(t, true, false)
	h := newTwoPCHarness()
	primary := h.cluster("primary", string(milvus.ImportStateUncommitted))
	mirror := h.cluster("mirror", string(milvus.ImportStateCompleted))
	mirror.describeErr = assert.AnError
	args := local.args
	args.restfulCli = primary
	secondaries := []importSecondary{{addr: "mirror", cli: mirror}}
	saved := args.jobs.TrackersForBinlogImports()[0]
	require.ErrorIs(t, args.importTask(StrategyMergedSeg, saved, secondaries).Execute(t.Context()), assert.AnError)
	dir := saved.Tracker.StagingDir()
	require.NotEmpty(t, dir)
	// A confirmed failed primary before commit permits one replacement. With
	// the same byte count, verification by size alone cannot repair this file.
	file := filepath.Join(args.milvusRootPath, dir, "backup/binlog/insert_log/1/2/3/file1")
	require.NoError(t, os.WriteFile(file, []byte("stale"), 0o644))
	primary.states = []string{"Failed", string(milvus.ImportStateUncommitted), string(milvus.ImportStateCompleted)}
	primary.calls = 0
	require.ErrorIs(t, args.importTask(StrategyMergedSeg, saved, secondaries).Execute(t.Context()), assert.AnError)
	assert.Equal(t, dir, saved.Tracker.StagingDir())
	content, err := os.ReadFile(file)
	require.NoError(t, err)
	assert.Equal(t, "hello", string(content))
	id, done := saved.Tracker.Current()
	assert.Equal(t, "job2", id)
	assert.False(t, done)
	mirror.describeErr = nil
	require.NoError(t, args.importTask(StrategyMergedSeg, saved, secondaries).Execute(t.Context()))
	assert.NoFileExists(t, file)
	assert.Equal(t, 2, primary.count("create"))
}

func TestTwoPCMissingMirrorRecovery(t *testing.T) {
	for _, tc := range []struct{ name, state string }{
		{"MissingStatus", "missing"},
		{"MissingDuringGC", "Failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newTwoPCHarness()
				primary := h.cluster("primary", "Uncommitted")
				secondary := h.cluster("secondary", tc.state)
				secondary.reason = "import job does not exist, jobID=job1"
				task := newTwoPCTask(t, true, primary, secondary)
				start := time.Now()
				require.ErrorIs(t, task.Execute(t.Context()), milvus.ErrImportJobNotFound)
				assert.GreaterOrEqual(t, time.Since(start), _secondaryMirrorTimeout)
				assert.Equal(t, []string{"primary:create"}, h.events)
				id, done := task.importer.job.Current()
				assert.Equal(t, "job1", id)
				assert.False(t, done)
				primary.states = []string{"Uncommitted", "Completed"}
				primary.calls = 0
				secondary.states = []string{"Completed"}
				require.NoError(t, task.Execute(t.Context()))
				assert.Equal(t, []string{"primary:create", "primary:commit"}, h.events)
			})
		})
	}
}

func TestTwoPCMirrorLookupRetainsPrimary(t *testing.T) {
	for _, tc := range []struct {
		name            string
		state           string
		commitRequested bool
	}{
		{"EmptyState", "", false},
		{"MissingAfterCommitRequested", "missing", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newTwoPCHarness()
				primary := h.cluster("primary", "Uncommitted")
				secondary := h.cluster("secondary", tc.state)
				task := newTwoPCTask(t, true, primary, secondary)
				task.importer.job.Bind("job1")
				if tc.commitRequested {
					task.importer.job.MarkCommitRequested()
				}
				require.Error(t, task.Execute(t.Context()))
				assert.Empty(t, h.events)
				id, _ := task.importer.job.Current()
				assert.Equal(t, "job1", id)
			})
		})
	}
}

func TestTwoPCMirrorProgressResetsMissingWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTwoPCHarness()
		primary := h.cluster("primary", "Uncommitted", "Completed")
		// Each stretch is shorter than the window, but together they exceed it.
		var states []string
		for _, progress := range []string{"Pending", "Importing", "Uncommitted"} {
			for range int(_secondaryMirrorTimeout / _bulkInsertCheckInterval) {
				states = append(states, "missing")
			}
			states = append(states, progress)
		}
		secondary := h.cluster("secondary", append(states, "Completed")...)
		require.NoError(t, newTwoPCTask(t, true, primary, secondary).Execute(t.Context()))
		assert.Equal(t, []string{"primary:create", "primary:commit"}, h.events)
	})
}

func TestTwoPCMirrorMissingAfterCommit(t *testing.T) {
	h := newTwoPCHarness()
	primary := h.cluster("primary", "Completed")
	secondary := h.cluster("secondary", "Failed")
	secondary.reason = "import job does not exist, jobID=job1"
	task := newTwoPCTask(t, true, primary, secondary)
	task.importer.job.Bind("job1")

	err := task.Execute(t.Context())
	require.ErrorIs(t, err, milvus.ErrImportJobNotFound)
	assert.NotContains(t, err.Error(), "diverge")
	id, done := task.importer.job.Current()
	assert.Equal(t, "job1", id)
	assert.False(t, done)
	assert.Empty(t, h.events)
}

func TestTwoPCResumeOnlyPollsUnconfirmedMirrors(t *testing.T) {
	h := newTwoPCHarness()
	primary := h.cluster("primary", "Completed", "missing")
	first := h.cluster("first", "Completed", "missing")
	last := h.cluster("last", "missing")
	task := newTwoPCTask(t, true, primary, first, last)
	task.importer.job.Bind("job1")
	require.ErrorIs(t, task.Execute(t.Context()), milvus.ErrImportJobNotFound)
	_, done := task.importer.job.Current()
	assert.False(t, done)

	last.states = append(last.states, "Completed")
	require.NoError(t, task.Execute(t.Context()))
	assert.Equal(t, 1, primary.calls)
	assert.Equal(t, 1, first.calls)
	assert.Equal(t, 2, last.calls)
	assert.Empty(t, h.events)
}

func TestTwoPCMirrorCommitProtectsPrimaryID(t *testing.T) {
	for _, mirrorState := range []string{"Committing", "Completed"} {
		t.Run(mirrorState, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newTwoPCHarness()
				primary := h.cluster("primary", "Uncommitted", "missing")
				first := h.cluster("first", mirrorState)
				last := h.cluster("last", "missing")
				task := newTwoPCTask(t, true, primary, first, last)
				task.importer.job.Bind("job1")

				start := time.Now()
				require.ErrorIs(t, task.Execute(t.Context()), milvus.ErrImportJobNotFound)
				assert.GreaterOrEqual(t, time.Since(start), _secondaryMirrorTimeout)
				require.Empty(t, h.events, "a commit observed on the first mirror must prevent abort")
				assert.Equal(t, mirrorState == "Completed", task.importer.job.MirrorCompleted(first.name))

				require.ErrorIs(t, task.Execute(t.Context()), milvus.ErrImportJobNotFound)
				id, done := task.importer.job.Current()
				assert.Equal(t, "job1", id)
				assert.False(t, done)
				assert.Equal(t, 2, primary.calls)
				assert.Empty(t, h.events, "a missing primary must not trigger a replacement")
			})
		})
	}
}

func TestTwoPCResumeWaitFailure(t *testing.T) {
	for _, tc := range []struct {
		name, state string
		wantErr     error
		wantAborts  int
	}{
		{"Failed", "Failed", milvus.ErrRemoteJobFailed, 1},
		{"Missing", "missing", milvus.ErrImportJobNotFound, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newTwoPCHarness()
				local := h.cluster("primary", "Importing", tc.state)
				secondary := h.cluster("secondary", "Completed")
				task := newTwoPCTask(t, true, local, secondary)
				task.importer.job.Bind("old")

				assert.ErrorIs(t, task.Execute(t.Context()), tc.wantErr)
				id, done := task.importer.job.Current()
				assert.Equal(t, "old", id)
				assert.False(t, done)
				assert.Zero(t, local.count("create"))
				assert.Zero(t, local.count("commit"))
				assert.Equal(t, tc.wantAborts, local.count("abort"))

				if tc.state == "missing" {
					local.states, local.calls = []string{tc.state, "Uncommitted", "Completed"}, 0
					require.ErrorIs(t, task.Execute(t.Context()), tc.wantErr)
					id, done = task.importer.job.Current()
					assert.Equal(t, "old", id)
					assert.False(t, done)
					assert.Empty(t, h.events)
					return
				}

				// The initial lookup confirms failure and replaces once; a failing
				// replacement aborts and stops without submitting a second replacement.
				local.states, local.calls = []string{"Failed", "Importing", "Failed"}, 0
				assert.ErrorIs(t, task.Execute(t.Context()), milvus.ErrRemoteJobFailed)
				id, done = task.importer.job.Current()
				assert.Equal(t, "job1", id)
				assert.False(t, done)
				assert.Equal(t, []string{"primary:abort", "primary:abort", "primary:create", "primary:abort"}, h.events)

				local.states, local.calls = []string{"Failed", "Uncommitted", "Completed"}, 0
				require.NoError(t, task.Execute(t.Context()))
				id, done = task.importer.job.Current()
				assert.Equal(t, "job2", id)
				assert.True(t, done)
				assert.Equal(t, 2, local.count("create"))
				assert.Equal(t, 1, local.count("commit"))
				assert.Equal(t, 4, local.count("abort"))
			})
		})
	}
}

// Cancel the caller after Milvus accepts the import but before submit returns.
type cancelOnSubmitClient struct {
	milvus.Restful
	cancel context.CancelFunc
}

func (c cancelOnSubmitClient) BulkInsert(ctx context.Context, in milvus.BulkInsertV2Input) (string, error) {
	id, err := c.Restful.BulkInsert(ctx, in)
	c.cancel()
	return id, err
}

func TestTwoPCSubmissionCancellationRetainsID(t *testing.T) {
	for _, tc := range []struct {
		name         string
		enableResume bool
		wantAborts   int
	}{
		{name: "ResumeEnabled", enableResume: true},
		{name: "ResumeDisabled", wantAborts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("primary", "Completed")
			task := newTwoPCTask(t, tc.enableResume, local)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			task.importer.args.restfulCli = cancelOnSubmitClient{Restful: local, cancel: cancel}

			assert.ErrorIs(t, task.Execute(ctx), context.Canceled)
			id, done := task.importer.job.Current()
			assert.Equal(t, "job1", id)
			assert.False(t, done)
			assert.Equal(t, 1, local.count("create"))
			assert.Zero(t, local.count("commit"))
			assert.Equal(t, tc.wantAborts, local.count("abort"))

			if tc.enableResume {
				require.NoError(t, task.Execute(t.Context()))
				id, done = task.importer.job.Current()
				assert.Equal(t, "job1", id)
				assert.True(t, done)
				assert.Equal(t, 1, local.count("create"))
			}
		})
	}
}

func TestTwoPCResumeWaitingAfterCommitRetainsID(t *testing.T) {
	for _, tc := range []struct {
		phase           string
		commitRequested bool
	}{
		{"Committing", false},
		{"Importing", true},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("primary", tc.phase, "Failed")
			mirror := h.cluster("mirror", "Completed")
			task := newTwoPCTask(t, true, local, mirror)
			task.importer.job.Bind("old")
			if tc.commitRequested {
				task.importer.job.MarkCommitRequested()
			}

			assert.ErrorIs(t, task.Execute(t.Context()), milvus.ErrRemoteJobFailed)
			assert.True(t, task.importer.job.CommitRequested())
			assert.ErrorIs(t, task.Execute(t.Context()), milvus.ErrRemoteJobFailed)
			id, done := task.importer.job.Current()
			assert.Equal(t, "old", id)
			assert.False(t, done)
			assert.Empty(t, h.events)
		})
	}
}

func TestRESTTwoPhaseMirrorPolling(t *testing.T) {
	for _, tc := range []struct {
		name         string
		enableResume bool
		states       []string
		wantDuration time.Duration
		wantError    string
		wantCommits  int
	}{
		{"UnknownThenReady", false, []string{"FutureState", "Uncommitted", "Completed"}, _bulkInsertCheckInterval, "", 1},
		{"ResumeRejectsUnknown", true, []string{"FutureState"}, 0, "unknown state", 0},
		{"MissingThenCompleted", false, []string{"Uncommitted", "missing", "Completed"}, _bulkInsertCheckInterval, "", 1},
		{"MissingUntilCommitTimeout", false, []string{"Uncommitted", "missing"}, _secondaryCommitTimeout, "after the local commit", 1},
		{"ResumeRejectsMissingAfterCommit", true, []string{"Uncommitted", "missing"}, 0, "job1", 1},
		{"FailedWithGCReasonAfterCommit", false, []string{"Uncommitted", "Failed"}, 0, "job1", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newTwoPCHarness()
				primary := h.cluster("primary", "Uncommitted", "Completed")
				mirror := h.cluster("mirror", tc.states...)
				mirror.reason = "import job does not exist, jobID=job1"

				start := time.Now()
				err := newTwoPCTask(t, tc.enableResume, primary, mirror).Execute(t.Context())
				if tc.wantError == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tc.wantError)
				}
				assert.Equal(t, tc.wantDuration, time.Since(start))
				assert.Equal(t, 1, primary.count("create"))
				assert.Equal(t, tc.wantCommits, primary.count("commit"))
				assert.Zero(t, primary.count("abort"))
			})
		})
	}
}
