package restore

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/restoreplan"
)

// Kill the initial restore after submission and its first Resume after
// completion. Neither process can execute Finish or a deferred save.
func TestProgressProcessCrash(t *testing.T) {
	const env = "MILVUS_BACKUP_TEST_CHECKPOINT_DIR"
	dir := os.Getenv(env)
	child := dir != ""
	if !child {
		dir = t.TempDir()
	}
	config := cfg.New().Restore.Persistence
	config.Enabled.Val = true
	config.SaveOnProgress.Val = true
	config.Storage.Provider.Val = cfg.ProviderLocal
	config.Storage.RootPath.Val = dir
	store := jobstate.NewStore()
	store.ConfigurePersistence(config)
	target := collref.New("db", "coll")
	if child {
		var job *jobstate.RestoreJobTracker
		if os.Getenv("MILVUS_BACKUP_TEST_RESUME") == "yes" {
			tr, _, err := store.StartResume("crash")
			require.NoError(t, err)
			job = tr.TrackerForCollection(target).TrackerForSingleJob()
		} else {
			tr, err := store.AddRestoreTask("crash", true)
			require.NoError(t, err)
			require.True(t, tr.Start())
			c := tr.NewCollTracker(target, 1)
			c.DDL()
			job = c.NewBinlogImport(restoreplan.BinlogImportBatch{PartitionName: "p"}).Tracker
			tr.SavePlan(&restoreplan.Plan{Strategy: restoreplan.StrategyPerSeg, Option: restoreplan.Option{EnableResume: true}, Collections: []restoreplan.Collection{{Target: target, Metadata: &backuppb.CollectionBackupInfo{CollectionId: 123}}}})
		}
		id, done, err := startImport(t.Context(), job, func(context.Context) (string, error) {
			assert.NotEqual(t, "yes", os.Getenv("MILVUS_BACKUP_TEST_RESUME"))
			return "123", nil
		}, func(_ context.Context, id string) (importJobState, error) {
			require.Equal(t, "123", id)
			return importJobState{completed: true}, nil
		})
		require.NoError(t, err)
		require.Equal(t, "123", id)
		require.Equal(t, os.Getenv("MILVUS_BACKUP_TEST_RESUME") == "yes", done)
		if done {
			job.SetCompleted()
		}
		fmt.Println("checkpoint-ready")
		// Block until the parent kills us. Never settle the task.
		_, err = os.Stdin.Read(make([]byte, 1))
		require.NoError(t, err)
		return
	}
	for _, resume := range []string{"no", "yes"} {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProgressProcessCrash$")
		cmd.Env = append(os.Environ(), env+"="+dir, "MILVUS_BACKUP_TEST_RESUME="+resume)
		cmd.Stderr = os.Stderr
		stdin, err := cmd.StdinPipe()
		require.NoError(t, err)
		stdout, err := cmd.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, cmd.Start())
		scanner := bufio.NewScanner(stdout)
		ready := false
		for scanner.Scan() {
			if scanner.Text() == "checkpoint-ready" {
				ready = true
				assert.NoError(t, cmd.Process.Kill())
				break
			}
			t.Log(scanner.Text())
		}
		err = cmd.Wait()
		cancel()
		_ = stdin.Close()
		require.True(t, ready)
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit)
		require.Equal(t, -1, exit.ExitCode())
	}
	tr, _, err := store.StartResume("crash")
	require.NoError(t, err)
	id, done := tr.TrackerForCollection(target).TrackerForSingleJob().Current()
	assert.Equal(t, "123", id)
	assert.True(t, done)
	assert.Equal(t, jobstate.RestoreStateSuccess, tr.Finish(nil).State)
	cold := jobstate.NewStore()
	cold.ConfigurePersistence(config)
	_, err = cold.GetRestoreTask("crash")
	assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
}

// After cleanup the failed job ID must stay cleared even when the
// replacement submission loses its reply. A later Resume must not drop again.
func TestSnapshotReplacementDoesNotRepeatDrop(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "Default", true: "SaveOnProgress"}[enabled], func(t *testing.T) {
			cli := milvus.NewMockGrpc(t)
			task, _ := newTestCollSnapshotTask(t, cli, true)
			task.enableResume = true
			c := cfg.New().Restore.Persistence
			c.Storage.Provider.Val = cfg.ProviderLocal
			c.Enabled.Val = true
			c.SaveOnProgress.Val = enabled
			c.Storage.RootPath.Val = t.TempDir()
			cold := func() *jobstate.Store {
				s := jobstate.NewStore()
				s.ConfigurePersistence(c)
				return s
			}
			tr, err := cold().AddRestoreTask("job", true)
			require.NoError(t, err)
			require.True(t, tr.Start())
			task.tracker = tr.NewCollTracker(task.target, 10).NewSnapshotRestoreJob(10)
			tr.SavePlan(&restoreplan.Plan{Strategy: restoreplan.StrategyRestoreSnap, Option: restoreplan.Option{EnableResume: true, DropExistCollection: true}, Collections: []restoreplan.Collection{{Target: task.target, Metadata: task.collBackup}}})
			task.tracker.Bind("9000")
			task.tracker.MarkSnapshotTargetPrepared()
			tr.Finish(assert.AnError)
			cli.EXPECT().GetRestoreSnapshotState(mock.Anything, int64(9000)).Return(&milvuspb.RestoreSnapshotInfo{State: milvuspb.RestoreSnapshotState_RestoreSnapshotFailed}, nil)
			cli.EXPECT().HasCollection(mock.Anything, "db2", "coll2").Return(true, nil)
			cli.EXPECT().DropCollection(mock.Anything, "db2", "coll2").Return(nil)
			cli.EXPECT().RestoreExternalSnapshot(mock.Anything, mock.Anything).Return(int64(0), assert.AnError)
			for range 2 {
				tr, _, err := cold().StartResume("job")
				require.NoError(t, err)
				task.tracker = tr.TrackerForCollection(task.target).TrackerForSingleJob()
				err = task.Execute(t.Context())
				require.Error(t, err)
				tr.Finish(err)
			}
			cli.AssertNumberOfCalls(t, "DropCollection", 1)
			cli.AssertNumberOfCalls(t, "RestoreExternalSnapshot", 2)
		})
	}
}
