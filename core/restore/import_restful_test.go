package restore

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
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
)

// fakeRestful is a minimal in-memory milvus.Restful fake for unit testing
// core/restore's state mapping and resume logic without TCP sockets or HTTP retries.
type fakeRestful struct {
	milvus.Restful
	bulkInsert func(context.Context, milvus.BulkInsertV2Input) (string, error)
	getState   func(context.Context, string, string) (*milvus.GetProcessResp, error)
}

func (f *fakeRestful) BulkInsert(ctx context.Context, in milvus.BulkInsertV2Input) (string, error) {
	if f.bulkInsert != nil {
		return f.bulkInsert(ctx, in)
	}
	return f.Restful.BulkInsert(ctx, in)
}

func (f *fakeRestful) GetBulkInsertState(ctx context.Context, db, jobID string) (*milvus.GetProcessResp, error) {
	if f.getState != nil {
		return f.getState(ctx, db, jobID)
	}
	return f.Restful.GetBulkInsertState(ctx, db, jobID)
}

func newInMemImportArgs(t *testing.T, enableResume bool) (importTaskArgs, *jobstate.RestoreJobTracker) {
	t.Helper()
	target := collref.New("db", "coll")
	restoreTracker, err := jobstate.NewStore().AddRestoreTask("task1", enableResume)
	require.NoError(t, err)
	coll := restoreTracker.NewCollTracker(target, 10)
	args := importTaskArgs{
		taskID:        "task1",
		target:        target,
		milvusStorage: newTestStorageClient(t, cfg.ProviderMinio),
		jobs:          coll,
		logger:        zap.NewNop(),
	}
	job := args.registerImport("p1", dirGroup{}, []partitionDir{{insertLogDir: "insert", size: 10}})
	return args, job
}

func TestRESTImportPartialStaging(t *testing.T) {
	for _, tc := range []struct {
		name          string
		enableResume  bool
		keepTempFiles bool
		wantFiles     int
	}{
		{"DefaultCleansPartialCopy", false, false, 0},
		{"ResumableRetainsPartialCopy", true, false, 1},
		{"KeepTempFilesRetainsPartialCopy", false, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, _, stagedGlob := newLocalGRPCTask(t, tc.enableResume, tc.keepTempFiles)
			dir := local.dir
			// Listing a child of a regular file fails after the insert logs were copied.
			dir.deltaLogDir = filepath.Join(dir.insertLogDir, "file1", "delta") + "/"
			task := newRESTImportTask(local.args, local.job, "p1", dirGroup{}, []partitionDir{dir}, nil)
			assert.ErrorContains(t, task.Execute(t.Context()), "copy delta log dir")
			files, err := filepath.Glob(stagedGlob)
			require.NoError(t, err)
			assert.Len(t, files, tc.wantFiles)
		})
	}
}

func TestRESTImportResume(t *testing.T) {
	stateResp := func(code int, msg, jobID, state, reason string) *milvus.GetProcessResp {
		resp := &milvus.GetProcessResp{Code: code, Message: msg}
		resp.Data.JobId = jobID
		resp.Data.State = state
		resp.Data.Reason = reason
		return resp
	}

	for _, tc := range []struct {
		name    string
		oldResp *milvus.GetProcessResp
		oldErr  error
		replay  bool
		polls   int
		wantErr error
	}{
		{
			name:    "TerminalFailure",
			oldResp: stateResp(0, "", "42", string(milvus.ImportStateFailed), "job timed out"),
			replay:  true,
			polls:   2,
		},
		{
			name:    "MismatchedResponseID",
			oldResp: stateResp(0, "", "420", string(milvus.ImportStateFailed), "job timed out"),
			polls:   1,
		},
		{
			name:    "Missing",
			oldResp: stateResp(2101, "import job does not exist, jobID=42: importing data failed on server side", "", "", ""),
			polls:   1,
			wantErr: milvus.ErrImportJobNotFound,
		},
		{
			name:    "MissingDuringGC",
			oldResp: stateResp(0, "", "42", string(milvus.ImportStateFailed), "import job does not exist, jobID=42"),
			polls:   1,
			wantErr: milvus.ErrImportJobNotFound,
		},
		{
			name:    "QueryError",
			oldResp: stateResp(2100, "failed to read import metadata", "", "", ""),
			polls:   1,
		},
		{
			name:    "TransportError",
			oldErr:  assert.AnError,
			polls:   1,
			wantErr: assert.AnError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var creates, polls atomic.Int32
			cli := &fakeRestful{
				getState: func(_ context.Context, db, jobID string) (*milvus.GetProcessResp, error) {
					polls.Add(1)
					assert.Equal(t, "db", db)
					if jobID == "42" {
						return tc.oldResp, tc.oldErr
					}
					assert.Equal(t, "43", jobID)
					return stateResp(0, "", "43", string(milvus.ImportStateCompleted), ""), nil
				},
				bulkInsert: func(_ context.Context, in milvus.BulkInsertV2Input) (string, error) {
					creates.Add(1)
					assert.Equal(t, milvus.BulkInsertV2Input{
						DB:             "db",
						CollectionName: "coll",
						PartitionName:  "p1",
						Paths:          [][]string{{"a", "b"}, {"c"}},
						BackupTS:       7,
						StorageVersion: 2,
					}, in)
					return "43", nil
				},
			}

			target := collref.New("db", "coll")
			restoreTracker, err := jobstate.NewStore().AddRestoreTask("restore", true)
			require.NoError(t, err)
			coll := restoreTracker.NewCollTracker(target, 10)
			args := importTaskArgs{
				target:        target,
				jobs:          coll,
				restfulCli:    cli,
				logger:        zap.NewNop(),
				milvusStorage: newTestStorageClient(t, cfg.ProviderMinio),
			}
			dirs := []partitionDir{{insertLogDir: "a", deltaLogDir: "b"}, {insertLogDir: "c"}}
			args.registerImport("p1", dirGroup{timestamp: 7, storageVersion: 2}, dirs)
			stored := coll.TrackersForBinlogImports()[0]
			stored.Tracker.Bind("42")
			task := args.importTask(StrategyMergedSeg, stored, nil)

			err = task.Execute(t.Context())
			id, done := stored.Tracker.Current()
			if tc.replay {
				require.NoError(t, err)
				assert.Equal(t, "43", id)
				assert.True(t, done)
				// Subsequent execution on a completed job is a no-op.
				require.NoError(t, task.Execute(t.Context()))
				assert.EqualValues(t, 1, creates.Load())
			} else {
				require.Error(t, err)
				if tc.wantErr != nil {
					assert.ErrorIs(t, err, tc.wantErr)
				}
				assert.Equal(t, "42", id)
				assert.False(t, done)
				assert.Zero(t, creates.Load())
			}
			assert.EqualValues(t, tc.polls, polls.Load())
		})
	}
}

func TestRESTfulImportPlannerPlanTasks(t *testing.T) {
	// planning only assembles tasks, so no client is touched; the job halves it
	// mints land on a throwaway tracker.
	newPlanner := func(maxSegs int, multiL0 bool, secondaries ...importSecondary) *restfulImportPlanner {
		restoreTracker, addErr := jobstate.NewStore().AddRestoreTask("task-1", false)
		require.NoError(t, addErr)
		jobs := restoreTracker.NewCollTracker(collref.New("db", "coll"), 0)
		return &restfulImportPlanner{
			args:            importTaskArgs{maxSegsPerImportJob: maxSegs, jobs: jobs, logger: zap.NewNop()},
			multiL0InOneJob: multiL0,
			secondaries:     secondaries,
		}
	}

	dirs := func(n int) []partitionDir {
		ds := make([]partitionDir, 0, n)
		for range n {
			ds = append(ds, partitionDir{insertLogDir: "insert", size: 1})
		}
		return ds
	}

	// 10 dirs chunk into 5 tasks of 2 dirs each
	t.Run("ChunkByMaxSegsPerImportJob", func(t *testing.T) {
		tasks := newPlanner(2, true).planTasks("p1", []dirGroup{{dirs: dirs(10)}})
		require.Len(t, tasks, 5)
		for _, tk := range tasks {
			assert.Len(t, tk.(*importViaRESTFulTask).importer.dirs, 2)
		}
	})

	// the group's request parameters ride along on every task
	t.Run("GroupParamsRideAlong", func(t *testing.T) {
		tasks := newPlanner(256, true).planTasks("p1",
			[]dirGroup{{timestamp: 7, storageVersion: 2, isL0: true, dirs: dirs(3)}})
		require.Len(t, tasks, 1)
		im := tasks[0].(*importViaRESTFulTask).importer
		assert.Equal(t, "p1", im.partitionName)
		assert.Equal(t, uint64(7), im.timestamp)
		assert.Equal(t, int64(2), im.storageVersion)
		assert.True(t, im.isL0)
	})

	// a target below 2.6.5 takes one L0 segment per job, so each L0 dir
	// becomes a task of its own
	t.Run("L0SingleDirPerTask", func(t *testing.T) {
		tasks := newPlanner(2, false).planTasks("p1", []dirGroup{{isL0: true, dirs: dirs(10)}})
		require.Len(t, tasks, 10)
		for _, tk := range tasks {
			assert.Len(t, tk.(*importViaRESTFulTask).importer.dirs, 1)
		}
	})

	// with secondaries the same import rides the two-phase task, driving the
	// same importer device
	t.Run("WithSecondariesUses2PC", func(t *testing.T) {
		h := newTwoPCHarness()
		secondaries := []importSecondary{{
			addr: "secondary",
			cli:  h.cluster("secondary", string(milvus.ImportStateUncommitted)),
		}}
		tasks := newPlanner(2, true, secondaries...).planTasks("p1", []dirGroup{{dirs: dirs(1)}})
		require.Len(t, tasks, 1)
		twoPC, ok := tasks[0].(*importViaRESTFul2PCTask)
		require.True(t, ok)
		assert.Equal(t, secondaries, twoPC.secondaries)
		assert.NotNil(t, twoPC.importer)
	})
}

func TestToPaths(t *testing.T) {
	// a non-local target keeps the bucket-relative paths as-is
	importer := &restfulImporter{args: importTaskArgs{milvusStorage: newTestStorageClient(t, cfg.ProviderMinio)}}

	// normal
	dir := partitionDir{insertLogDir: "insert", deltaLogDir: "delta"}
	assert.Equal(t, []string{"insert", "delta"}, importer.toPaths(dir))

	// without delta
	dir = partitionDir{insertLogDir: "insert"}
	assert.Equal(t, []string{"insert"}, importer.toPaths(dir))

	// without insert
	dir = partitionDir{deltaLogDir: "delta"}
	assert.Equal(t, []string{"delta"}, importer.toPaths(dir))

	// empty
	dir = partitionDir{}
	assert.Empty(t, importer.toPaths(dir))

	// a local target resolves import paths against the path Milvus sees
	importer = &restfulImporter{args: importTaskArgs{
		milvusStorage:   newTestStorageClient(t, cfg.ProviderLocal),
		milvusLocalPath: "/var/lib/milvus/data",
	}}
	dir = partitionDir{insertLogDir: "insert", deltaLogDir: "delta"}
	assert.Equal(t, []string{"/var/lib/milvus/data/insert", "/var/lib/milvus/data/delta"}, importer.toPaths(dir))

	// paths already absolute are left alone (a same-directory local backup)
	dir = partitionDir{insertLogDir: "/data/insert"}
	assert.Equal(t, []string{"/data/insert"}, importer.toPaths(dir))

	// a trailing slash is kept: the LocalChunkManager globs the prefix
	dir = partitionDir{insertLogDir: "insert/"}
	assert.Equal(t, []string{"/var/lib/milvus/data/insert/"}, importer.toPaths(dir))
}

func TestRESTResumeWaitFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTwoPCHarness()
		cli := h.cluster("target", "Importing", "Failed")
		args, tracker := newInMemImportArgs(t, true)
		args.restfulCli = cli
		task := newRESTImportTask(args, tracker, "p1", dirGroup{}, []partitionDir{{insertLogDir: "insert"}}, nil)
		tracker.Bind("old")

		assert.ErrorIs(t, task.Execute(t.Context()), milvus.ErrRemoteJobFailed)
		id, done := tracker.Current()
		assert.Equal(t, "old", id)
		assert.False(t, done)
		assert.Zero(t, cli.count("create"))

		// The initial lookup now confirms failure; replace once, even if
		// that replacement also fails immediately.
		assert.ErrorIs(t, task.Execute(t.Context()), milvus.ErrRemoteJobFailed)
		id, done = tracker.Current()
		assert.Equal(t, "job1", id)
		assert.False(t, done)
		assert.Equal(t, 1, cli.count("create"))

		cli.states, cli.calls = []string{"Failed", "Completed"}, 0
		assert.NoError(t, task.Execute(t.Context()))
		id, done = tracker.Current()
		assert.Equal(t, "job2", id)
		assert.True(t, done)
		assert.Equal(t, 2, cli.count("create"))
	})
}

func TestCompletedBinlogResumeKeepsResult(t *testing.T) {
	for _, protocol := range []string{"GRPC", "REST"} {
		t.Run(protocol, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				target := collref.New("db", "coll")
				tracker, addErr := jobstate.NewStore().AddRestoreTask("task", true)
				require.NoError(t, addErr)
				coll := tracker.NewCollTracker(target, 1)
				job := coll.NewJob(1)
				job.Bind("42")
				job.SetCompleted()
				before := tracker.Snapshot().Colls[target].Jobs[0]
				time.Sleep(time.Second)

				args := importTaskArgs{target: target, jobs: coll, logger: zap.NewNop()}
				if protocol == "GRPC" {
					task := newGRPCImportTask(args, job, "", dirGroup{}, partitionDir{})
					require.NoError(t, task.Execute(t.Context()))
				} else {
					task := newRESTImportTask(args, job, "", dirGroup{}, nil, nil)
					require.NoError(t, task.Execute(t.Context()))
				}
				assert.Equal(t, before, tracker.Snapshot().Colls[target].Jobs[0])
			})
		})
	}
}

func TestRESTImportPollsUnknownStates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTwoPCHarness()
		cli := h.cluster("primary", "None", "", "FutureState", "Completed")
		cli.progress = 73

		got, err := restfulJobState(zap.NewNop(), cli, "db", "42", milvus.ImportStateCompleted)(t.Context())
		require.NoError(t, err)
		assert.Equal(t, 73, got.progress)
		assert.False(t, got.completed)

		cli.calls = 0
		args, job := newInMemImportArgs(t, true)
		args.restfulCli = cli
		job.Bind("42")
		task := newRESTImportTask(args, job, "p1", dirGroup{}, []partitionDir{{insertLogDir: "insert"}}, nil)
		require.NoError(t, task.Execute(t.Context()))
		id, done := job.Current()
		assert.Equal(t, "42", id)
		assert.True(t, done)
		assert.Equal(t, 4, cli.calls)
		assert.Zero(t, cli.count("create"))
	})
}

func TestRESTResumeLookupErrorRetainsID(t *testing.T) {
	for _, tc := range []struct {
		name  string
		twoPC bool
	}{
		{name: "SinglePhase"},
		{name: "TwoPhaseCommit", twoPC: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)

			h := newTwoPCHarness()
			primary := h.cluster("primary")
			var calls atomic.Int32
			client := &fakeRestful{
				Restful: primary,
				getState: func(callCtx context.Context, _ string, jobID string) (*milvus.GetProcessResp, error) {
					assert.Equal(t, "old", jobID)
					if calls.Add(1) == 1 {
						cancel(fmt.Errorf("sibling import: %w", milvus.ErrRemoteJobFailed))
						return nil, context.Cause(callCtx)
					}
					resp := &milvus.GetProcessResp{}
					resp.Data.State = string(milvus.ImportStateCompleted)
					return resp, nil
				},
			}

			args, job := newInMemImportArgs(t, true)
			args.restfulCli = client
			var mirrors []importSecondary
			if tc.twoPC {
				mirrors = []importSecondary{{addr: "mirror", cli: h.cluster("mirror", string(milvus.ImportStateCompleted))}}
			}
			task := newRESTImportTask(args, job, "p1", dirGroup{}, []partitionDir{{insertLogDir: "insert"}}, mirrors)
			job.Bind("old")

			err := task.Execute(ctx)
			require.ErrorIs(t, err, milvus.ErrRemoteJobFailed)
			id, done := job.Current()
			require.Equal(t, "old", id)
			assert.False(t, done)
			assert.Empty(t, h.events)

			require.NoError(t, task.Execute(t.Context()))
			id, done = job.Current()
			assert.Equal(t, "old", id)
			assert.True(t, done)
			assert.Empty(t, h.events)
		})
	}
}
