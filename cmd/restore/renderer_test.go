package restore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vbauerster/mpb/v8"

	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

func newDiscardProgress(t *testing.T) *mpb.Progress {
	t.Helper()
	p := mpb.New(mpb.WithOutput(io.Discard))
	t.Cleanup(p.Shutdown)
	return p
}

// schemaHalf builds a collection snapshot with just a schema half (meta_only).
func schemaHalf(state jobstate.RestoreDDLState) jobstate.RestoreCollStatus {
	return jobstate.RestoreCollStatus{DDL: &jobstate.RestoreDDLStatus{State: state}}
}

// withJobs builds a collection snapshot with the given schema half and job
// halves; a nil ddl is the snapshot plan, which runs no DDL of its own.
func withJobs(ddl *jobstate.RestoreDDLStatus, jobs ...jobstate.RestoreJobStatus) jobstate.RestoreCollStatus {
	return jobstate.RestoreCollStatus{DDL: ddl, Jobs: jobs}
}

func ddl(state jobstate.RestoreDDLState) *jobstate.RestoreDDLStatus {
	return &jobstate.RestoreDDLStatus{State: state}
}

func TestRestoreCollStageOf(t *testing.T) {
	cases := []struct {
		name string
		coll jobstate.RestoreCollStatus
		want collStage
	}{
		{"SchemaRunningIsSchema", schemaHalf(jobstate.RestoreDDLExecuting), collStageSchema},
		{"MetaOnlySettlesOnSchemaAlone", schemaHalf(jobstate.RestoreDDLSuccess), collStageSettled},
		{"DataWinsOverSchema", withJobs(ddl(jobstate.RestoreDDLExecuting), jobstate.RestoreJobStatus{State: jobstate.RestoreJobRunning}), collStageData},
		{"SchemaDoneJobsQueuedIsDormant", withJobs(ddl(jobstate.RestoreDDLSuccess), jobstate.RestoreJobStatus{State: jobstate.RestoreJobPending}), collStageDormant},
		{"AllJobsCompletedIsSettled", withJobs(ddl(jobstate.RestoreDDLSuccess), jobstate.RestoreJobStatus{State: jobstate.RestoreJobCompleted}, jobstate.RestoreJobStatus{State: jobstate.RestoreJobCompleted}), collStageSettled},
		{"SnapshotPlanRunningIsData", withJobs(nil, jobstate.RestoreJobStatus{State: jobstate.RestoreJobRunning}), collStageData},
		{"SnapshotPlanCompletedIsSettled", withJobs(nil, jobstate.RestoreJobStatus{State: jobstate.RestoreJobCompleted}), collStageSettled},
		{"FailOnJobIsFailed", withJobs(ddl(jobstate.RestoreDDLSuccess), jobstate.RestoreJobStatus{State: jobstate.RestoreJobFailed}), collStageFailed},
		{"FailOnDDLIsFailed", withJobs(ddl(jobstate.RestoreDDLFail), jobstate.RestoreJobStatus{State: jobstate.RestoreJobPending}), collStageFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, restoreCollStageOf(tc.coll))
		})
	}
}

func TestRestoreStageAndPhase(t *testing.T) {
	c1, c2 := collref.New("db1", "c1"), collref.New("db1", "c2")

	stageCases := []struct {
		name   string
		status jobstate.RestoreStatus
		want   string
	}{
		{"Initial", jobstate.RestoreStatus{State: jobstate.RestoreStateInitial}, "starting      "},
		{"ExecutingWithoutCollections", jobstate.RestoreStatus{State: jobstate.RestoreStateExecuting}, "preparing     "},
		{"ExecutingImporting", jobstate.RestoreStatus{State: jobstate.RestoreStateExecuting, Colls: map[collref.Name]jobstate.RestoreCollStatus{
			c1: withJobs(ddl(jobstate.RestoreDDLSuccess), jobstate.RestoreJobStatus{State: jobstate.RestoreJobRunning}),
		}}, "importing     "},
		{"ExecutingRestoring", jobstate.RestoreStatus{State: jobstate.RestoreStateExecuting, Colls: map[collref.Name]jobstate.RestoreCollStatus{
			c1: withJobs(nil, jobstate.RestoreJobStatus{State: jobstate.RestoreJobRunning}),
		}}, "restoring     "},
		{"Success", jobstate.RestoreStatus{State: jobstate.RestoreStateSuccess}, "done          "},
		{"Fail", jobstate.RestoreStatus{State: jobstate.RestoreStateFail}, "failed        "},
	}
	for _, tc := range stageCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, restoreStage(tc.status))
		})
	}

	phaseCases := []struct {
		name   string
		status jobstate.RestoreStatus
		want   string
	}{
		{"NoCollectionsIsPreparing", jobstate.RestoreStatus{}, "preparing"},
		{"DataOutranksSchema", jobstate.RestoreStatus{Colls: map[collref.Name]jobstate.RestoreCollStatus{
			c1: schemaHalf(jobstate.RestoreDDLExecuting),
			c2: withJobs(ddl(jobstate.RestoreDDLSuccess), jobstate.RestoreJobStatus{State: jobstate.RestoreJobRunning}),
		}}, "importing"},
		{"AllSettledIsFinalizing", jobstate.RestoreStatus{Colls: map[collref.Name]jobstate.RestoreCollStatus{
			c1: schemaHalf(jobstate.RestoreDDLSuccess),
			c2: withJobs(nil, jobstate.RestoreJobStatus{State: jobstate.RestoreJobCompleted}),
		}}, "finalizing"},
		{"QueuedOnlyIsPreparing", jobstate.RestoreStatus{Colls: map[collref.Name]jobstate.RestoreCollStatus{
			c1: withJobs(ddl(jobstate.RestoreDDLSuccess), jobstate.RestoreJobStatus{State: jobstate.RestoreJobPending}),
		}}, "preparing"},
	}
	for _, tc := range phaseCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, restoreCollPhase(tc.status))
		})
	}
}

func TestRestoreTotalCounters(t *testing.T) {
	t.Run("BlankBeforeCollections", func(t *testing.T) {
		assert.Empty(t, restoreTotalCounters(jobstate.RestoreStatus{}))
	})
	t.Run("CountsSettled", func(t *testing.T) {
		s := jobstate.RestoreStatus{Colls: map[collref.Name]jobstate.RestoreCollStatus{
			collref.New("db1", "c1"): schemaHalf(jobstate.RestoreDDLSuccess),
			collref.New("db1", "c2"): withJobs(nil, jobstate.RestoreJobStatus{State: jobstate.RestoreJobCompleted}),
			collref.New("db1", "c3"): withJobs(ddl(jobstate.RestoreDDLSuccess), jobstate.RestoreJobStatus{State: jobstate.RestoreJobRunning}),
		}}
		assert.Equal(t, "2 / 3", restoreTotalCounters(s))
	})
}

func TestRestoreCollPercent(t *testing.T) {
	cases := []struct {
		name string
		coll jobstate.RestoreCollStatus
		want int32
	}{
		{"WeightedByJobSize", jobstate.RestoreCollStatus{TotalSize: 100, Jobs: []jobstate.RestoreJobStatus{
			{State: jobstate.RestoreJobRunning, Size: 10, Progress: 100},
			{State: jobstate.RestoreJobRunning, Size: 20, Progress: 50},
			{State: jobstate.RestoreJobRunning, Size: 30, Progress: 0},
		}}, 20},
		// Completed job counts fully regardless of its last polled progress.
		{"CompletedCountsFull", jobstate.RestoreCollStatus{TotalSize: 100, Jobs: []jobstate.RestoreJobStatus{
			{State: jobstate.RestoreJobCompleted, Size: 50, Progress: 30},
			{State: jobstate.RestoreJobPending, Size: 50},
		}}, 50},
		{"ClampedToFull", jobstate.RestoreCollStatus{TotalSize: 100, Jobs: []jobstate.RestoreJobStatus{
			{State: jobstate.RestoreJobRunning, Size: 200, Progress: 100},
		}}, 100},
		{"ZeroTotalSize", jobstate.RestoreCollStatus{Jobs: []jobstate.RestoreJobStatus{{State: jobstate.RestoreJobRunning}}}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, restoreCollPercent(tc.coll))
		})
	}
}

func TestRestoreCollLabelsAndStats(t *testing.T) {
	labelCases := []struct {
		name string
		coll jobstate.RestoreCollStatus
		want string
	}{
		{"LabelSchema", schemaHalf(jobstate.RestoreDDLExecuting), "schema   "},
		{"LabelImporting", withJobs(ddl(jobstate.RestoreDDLSuccess), jobstate.RestoreJobStatus{State: jobstate.RestoreJobRunning}), "importing"},
		{"LabelRestoring", withJobs(nil, jobstate.RestoreJobStatus{State: jobstate.RestoreJobRunning}), "restoring"},
		{"LabelSettledIsBlank", schemaHalf(jobstate.RestoreDDLSuccess), "         "},
	}
	for _, tc := range labelCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, restoreCollStageLabel(tc.coll))
		})
	}

	statsCases := []struct {
		name string
		coll jobstate.RestoreCollStatus
		want string
	}{
		{"StatsBlankOutsideDataPhase", schemaHalf(jobstate.RestoreDDLExecuting), ""},
		{"StatsSingleJobIsPercentOnly", jobstate.RestoreCollStatus{TotalSize: 100, Jobs: []jobstate.RestoreJobStatus{
			{State: jobstate.RestoreJobRunning, Size: 100, Progress: 42},
		}}, "42%"},
		{"StatsMultipleJobsAddCounters", jobstate.RestoreCollStatus{TotalSize: 100, Jobs: []jobstate.RestoreJobStatus{
			{State: jobstate.RestoreJobCompleted, Size: 50},
			{State: jobstate.RestoreJobRunning, Size: 50, Progress: 20},
		}}, "60% 1 / 2 jobs"},
	}
	for _, tc := range statsCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, restoreCollStatsLine(tc.coll))
		})
	}
}

func TestFitName(t *testing.T) {
	for _, tc := range []struct {
		name  string
		in    string
		width int
		want  string
	}{
		{"PadsShortName", "db1.c1", 12, "db1.c1      "},
		{"TruncatesLongName", "db1.verylongcollection", 12, "db1.verylon…"},
		{"KeepsExactFit", "db1.coll", 8, "db1.coll"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, fitName(tc.in, tc.width))
		})
	}
}

func TestReconcileRestoreCollBars(t *testing.T) {
	t.Run("CapsShownBars", func(t *testing.T) {
		p := newDiscardProgress(t)
		bars := make(map[collref.Name]*mpb.Bar)
		status := jobstate.RestoreStatus{Colls: map[collref.Name]jobstate.RestoreCollStatus{
			collref.New("db1", "c1"): withJobs(ddl(jobstate.RestoreDDLExecuting)),
			collref.New("db1", "c2"): withJobs(ddl(jobstate.RestoreDDLExecuting)),
			collref.New("db1", "c3"): withJobs(ddl(jobstate.RestoreDDLExecuting)),
		}}
		latest := &atomic.Value{}
		latest.Store(status)

		reconcileRestoreCollBars(p, latest, bars, status, 2)
		assert.Len(t, bars, 2)
		// The cap keeps the sorted head, so the shown set is stable across ticks.
		reconcileRestoreCollBars(p, latest, bars, status, 2)
		assert.Len(t, bars, 2)
		assert.Contains(t, bars, collref.New("db1", "c1"))
		assert.Contains(t, bars, collref.New("db1", "c2"))
	})

	t.Run("DormantAndSettledBarsLeave", func(t *testing.T) {
		p := newDiscardProgress(t)
		bars := make(map[collref.Name]*mpb.Bar)
		c1 := collref.New("db1", "c1")
		status := jobstate.RestoreStatus{Colls: map[collref.Name]jobstate.RestoreCollStatus{
			c1: schemaHalf(jobstate.RestoreDDLExecuting),
		}}
		latest := &atomic.Value{}
		latest.Store(status)
		reconcileRestoreCollBars(p, latest, bars, status, 4)
		require.Len(t, bars, 1)

		status.Colls[c1] = schemaHalf(jobstate.RestoreDDLSuccess)
		reconcileRestoreCollBars(p, latest, bars, status, 4)
		assert.Empty(t, bars)
	})
}

func TestRenderRestore(t *testing.T) {
	type outcome struct {
		status jobstate.RestoreStatus
		err    error
	}

	t.Run("SuccessSettlesFromSnapshots", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := jobstate.NewStore()
			tracker, addErr := store.AddRestoreTask("t1", false)
			require.NoError(t, addErr)
			collRef := collref.New("db1", "coll1")
			coll := tracker.NewCollTracker(collRef, 100)
			tracker.SetExecuting()
			ddl := coll.DDL()
			ddl.SetExecuting()

			p := newDiscardProgress(t)
			done := make(chan outcome, 1)
			go func() {
				status, err := renderRestore(context.Background(), p, store, "t1", time.Millisecond, 4)
				done <- outcome{status, err}
			}()
			synctest.Wait()

			job := coll.NewJob(100)
			job.Bind("job-1")
			ddl.SetSuccess()
			job.SetProgress(40)
			time.Sleep(time.Millisecond)
			synctest.Wait()

			job.SetCompleted()
			tracker.SetSuccess()

			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, jobstate.RestoreStateSuccess, got.status.State)
			assert.Equal(t, collStageSettled, restoreCollStageOf(got.status.Colls[collRef]))
		})
	})

	t.Run("FailureCarriesMessage", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := jobstate.NewStore()
			tracker, addErr := store.AddRestoreTask("t2", false)
			require.NoError(t, addErr)
			tracker.SetExecuting()

			p := newDiscardProgress(t)
			done := make(chan outcome, 1)
			go func() {
				status, err := renderRestore(context.Background(), p, store, "t2", time.Millisecond, 4)
				done <- outcome{status, err}
			}()
			synctest.Wait()

			tracker.SetFail(errors.New("boom"))
			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, jobstate.RestoreStateFail, got.status.State)
			assert.Equal(t, "boom", got.status.ErrorMessage)

			// Already-failed task settles on the first poll without creating bars.
			early, addErr := store.AddRestoreTask("t3", false)
			require.NoError(t, addErr)
			early.SetFail(errors.New("early boom"))

			status, err := renderRestore(context.Background(), p, store, "t3", time.Millisecond, 4)
			require.NoError(t, err)
			assert.Equal(t, jobstate.RestoreStateFail, status.State)
			assert.Equal(t, "early boom", status.ErrorMessage)
		})
	})

	t.Run("UnknownTaskID", func(t *testing.T) {
		_, err := renderRestore(context.Background(), newDiscardProgress(t), jobstate.NewStore(), "nope", time.Millisecond, 4)
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})

	t.Run("ContextCancelAborts", func(t *testing.T) {
		store := jobstate.NewStore()
		tracker, addErr := store.AddRestoreTask("t4", false)
		require.NoError(t, addErr)
		tracker.SetExecuting()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := renderRestore(ctx, newDiscardProgress(t), store, "t4", time.Millisecond, 4)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

// mpb only renders frames when auto-refresh is on (a terminal output implies
// it); with a plain buffer output and no auto-refresh nothing is ever
// written, which is exactly how a 0x0 pty swallowed every frame in the wild.
func TestRenderRestoreEmitsFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := jobstate.NewStore()
		tracker, addErr := store.AddRestoreTask("frames", false)
		require.NoError(t, addErr)
		collRef := collref.New("db1", "coll1")
		coll := tracker.NewCollTracker(collRef, 100)

		var buf bytes.Buffer
		p := mpb.New(mpb.WithOutput(&buf), mpb.WithAutoRefresh())

		result := make(chan error, 1)
		go func() {
			_, err := renderRestore(context.Background(), p, store, "frames", 20*time.Millisecond, 4)
			result <- err
		}()

		tracker.SetExecuting()
		ddl := coll.DDL()
		ddl.SetExecuting()
		time.Sleep(50 * time.Millisecond)
		ddl.SetSuccess()
		job := coll.NewJob(100)
		job.Bind("job-1")
		for i := range 10 {
			job.SetProgress(int32((i + 1) * 10))
			time.Sleep(30 * time.Millisecond)
		}
		job.SetCompleted()
		tracker.SetSuccess()

		err := <-result
		// The render goroutine keeps writing to buf until the container shuts
		// down, so Shutdown must precede any read of buf and bubble return.
		p.Shutdown()
		require.NoError(t, err)

		assert.Contains(t, buf.String(), "db1.coll1")
		assert.Contains(t, buf.String(), "importing")
		// The collection bar's right side carries the percent; the exact number
		// depends on which refresh frames landed, so only its presence is pinned.
		assert.Contains(t, buf.String(), "%")
	})
}
