package migrate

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

	"github.com/zilliztech/milvus-backup/internal/cli/ui"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

func newDiscardSession(t *testing.T) *ui.Session {
	t.Helper()
	sess := ui.NewSessionWithOutput(io.Discard)
	t.Cleanup(sess.Close)
	return sess
}

func TestMigrateCounters(t *testing.T) {
	for _, tc := range []struct {
		name          string
		copied, total int64
		want          string
	}{
		{"MarksTotalApproximate", 512 << 20, 1 << 30, "512.00 MiB / ~1.00 GiB"},
		{"SubKiB", 512, 1024, "512.00 b / ~1.00 KiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, migrateCounters(jobstate.MigrateStatus{CopiedSize: tc.copied, TotalSize: tc.total}))
		})
	}
}

func TestMigrateSpeed(t *testing.T) {
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
		copied  int64
		want    string
	}{
		{"BlankBelowOneBytePerSecond", 0, 0, ""},
		{"RendersWithUnit", 10 * time.Second, 15 << 20, "1.50 MiB/s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := jobstate.MigrateStatus{StartTime: time.Now().Add(-tc.elapsed), CopiedSize: tc.copied}
				assert.Equal(t, tc.want, migrateSpeed(s))
			})
		})
	}
}

func TestMigrateETA(t *testing.T) {
	for _, tc := range []struct {
		name          string
		copied, total int64
		want          string
	}{
		{"BlankWhenNothingCopied", 0, 1500, ""},
		// Total excludes partition L0 and meta, so copy can pass it near the end.
		{"BlankWhenTotalPassed", 1001, 1000, ""},
		{"CountsDownFromRate", 1000, 1500, "ETA 5s"}, // 100 B/s, 500 to go -> 5s
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := jobstate.MigrateStatus{StartTime: time.Now().Add(-10 * time.Second), TotalSize: tc.total, CopiedSize: tc.copied}
				assert.Equal(t, tc.want, migrateETA(s))
			})
		})
	}
}

func TestMigrateStatsLine(t *testing.T) {
	for _, tc := range []struct {
		name          string
		elapsed       time.Duration
		copied, total int64
		want          string
	}{
		{"BlankSpeedAndETAWhenNothingCopied", 0, 100, 1024, "100.00 b / ~1.00 KiB"},
		{"JoinsCountersSpeedETA", 10 * time.Second, 15 << 20, 30 << 20, "15.00 MiB / ~30.00 MiB 1.50 MiB/s ETA 10s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var start time.Time
				if tc.elapsed > 0 {
					start = time.Now().Add(-tc.elapsed)
				}
				assert.Equal(t, tc.want, migrateStatsLine(jobstate.MigrateStatus{StartTime: start, CopiedSize: tc.copied, TotalSize: tc.total}))
			})
		})
	}
}

func TestRenderMigrate(t *testing.T) {
	type outcome struct {
		status jobstate.MigrateStatus
		err    error
	}

	t.Run("SuccessSettlesFromSnapshots", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := jobstate.NewStore()
			tracker := store.AddMigrateTask("t1", 1<<20)
			tracker.SetRunning()
			tracker.SetCopyStart()

			sess := newDiscardSession(t)
			done := make(chan outcome, 1)
			go func() {
				status, err := renderMigrate(context.Background(), sess, store, "t1", time.Millisecond)
				done <- outcome{status, err}
			}()
			synctest.Wait()

			var copied atomic.Int64
			tracker.SetCopiedSource(copied.Load)
			copied.Store(1 << 20)
			tracker.SetCopyDone()
			tracker.SetJobID("job-42")
			tracker.SetSuccess()

			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, jobstate.MigrateStateSuccess, got.status.State)
			assert.Equal(t, int64(1<<20), got.status.CopiedSize)
			assert.Equal(t, "job-42", got.status.MigrateJobID)
		})
	})

	t.Run("FailureCarriesMessage", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := jobstate.NewStore()
			tracker := store.AddMigrateTask("t2", 1<<20)
			tracker.SetRunning()
			tracker.SetCopyStart()

			sess := newDiscardSession(t)
			done := make(chan outcome, 1)
			go func() {
				status, err := renderMigrate(context.Background(), sess, store, "t2", time.Millisecond)
				done <- outcome{status, err}
			}()
			synctest.Wait()

			tracker.SetFail(errors.New("boom"))
			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, jobstate.MigrateStateFail, got.status.State)
			assert.Equal(t, "boom", got.status.ErrorMessage)

			// Failing before copy start settles on the first poll without creating a bar.
			early := store.AddMigrateTask("t3", 1<<20)
			early.SetRunning()
			early.SetFail(errors.New("early boom"))

			status, err := renderMigrate(context.Background(), sess, store, "t3", time.Millisecond)
			require.NoError(t, err)
			assert.Equal(t, jobstate.MigrateStateFail, status.State)
			assert.Equal(t, "early boom", status.ErrorMessage)
		})
	})

	t.Run("UnknownTaskID", func(t *testing.T) {
		_, err := renderMigrate(context.Background(), newDiscardSession(t), jobstate.NewStore(), "nope", time.Millisecond)
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})

	t.Run("ContextCancelAborts", func(t *testing.T) {
		store := jobstate.NewStore()
		tracker := store.AddMigrateTask("t4", 1<<20)
		tracker.SetRunning()
		tracker.SetCopyStart()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := renderMigrate(ctx, newDiscardSession(t), store, "t4", time.Millisecond)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestRenderMigrateEmitsFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := jobstate.NewStore()
		tracker := store.AddMigrateTask("frames", 104857600)
		tracker.SetRunning()
		tracker.SetCopyStart()

		var buf bytes.Buffer
		sess := ui.NewSessionWithOutput(&buf)

		result := make(chan error, 1)
		go func() {
			_, err := renderMigrate(context.Background(), sess, store, "frames", 20*time.Millisecond)
			result <- err
		}()

		var copied atomic.Int64
		tracker.SetCopiedSource(copied.Load)
		for range 20 {
			copied.Add(5 << 20)
			time.Sleep(50 * time.Millisecond)
		}
		tracker.SetCopyDone()
		tracker.SetSuccess()

		err := <-result
		sess.Close()
		require.NoError(t, err)

		assert.Contains(t, buf.String(), "Uploading")
		assert.Contains(t, buf.String(), "MiB/s ETA")
	})
}
