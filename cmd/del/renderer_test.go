package del

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"

	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

func newDiscardProgress(t *testing.T) *mpb.Progress {
	t.Helper()
	p := mpb.New(mpb.WithOutput(io.Discard))
	t.Cleanup(p.Shutdown)
	return p
}

func TestCommas(t *testing.T) {
	for _, c := range []struct {
		in   int64
		want string
	}{
		{0, "0"},
		{12, "12"},
		{123, "123"},
		{1234, "1,234"},
		{1234567, "1,234,567"},
	} {
		assert.Equal(t, c.want, commas(c.in))
	}
}

func TestDeleteFiller(t *testing.T) {
	stat := decor.Statistics{Total: 100, Current: 50, AvailableWidth: 60, RequestedWidth: 60}
	for _, tc := range []struct {
		name        string
		listingDone bool
		wantGraphic bool
	}{
		{"NoGraphicWhileListing", false, false},
		{"GraphicOnceListingDone", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filler := deleteFiller(func() jobstate.DeleteStatus { return jobstate.DeleteStatus{ListingDone: tc.listingDone} })
			var buf strings.Builder
			require.NoError(t, filler.Fill(&buf, stat))
			if tc.wantGraphic {
				assert.Contains(t, buf.String(), "[")
			} else {
				assert.Empty(t, buf.String())
			}
		})
	}
}

func TestDeleteCounters(t *testing.T) {
	cases := []struct {
		name   string
		status jobstate.DeleteStatus
		want   string
	}{
		{"ListingMarksTotalApproximate", jobstate.DeleteStatus{Discovered: 8902, Deleted: 4231}, "~8,902 found · 4,231 deleted"},
		{"ListingDoneLocksDenominator", jobstate.DeleteStatus{ListingDone: true, Discovered: 9344, Deleted: 8120}, "8,120 / 9,344"},
		{"DeletedBeyondDiscoveredIsClamped", jobstate.DeleteStatus{ListingDone: true, Discovered: 100, Deleted: 101}, "100 / 100"},
		// Deleter runs its own listing and can be briefly ahead; progress line keeps deleted <= found.
		{"DeletedBeyondDiscoveredIsClampedWhileListing", jobstate.DeleteStatus{Discovered: 8, Deleted: 19}, "~8 found · 8 deleted"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, deleteCounters(tc.status))
		})
	}
}

func TestDeleteSpeed(t *testing.T) {
	cases := []struct {
		name    string
		elapsed time.Duration
		deleted int64
		want    string
	}{
		{"BlankBelowOnePerSecond", 0, 0, ""},
		{"RoundsToWholeObjects", 10 * time.Second, 3524, "352 obj/s"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := jobstate.DeleteStatus{StartTime: time.Now().Add(-tc.elapsed), Deleted: tc.deleted}
				assert.Equal(t, tc.want, deleteSpeed(s))
			})
		})
	}
}

func TestDeleteETA(t *testing.T) {
	cases := []struct {
		name                string
		listingDone         bool
		discovered, deleted int64
		want                string
	}{
		{"BlankWhileListing", false, 9344, 8120, ""},
		{"BlankWhenNothingRemains", true, 9344, 9344, ""},
		{"CountsDownFromRate", true, 1500, 1000, "ETA 5s"}, // 100 obj/s, 500 to go -> 5s
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := jobstate.DeleteStatus{
					ListingDone: tc.listingDone,
					StartTime:   time.Now().Add(-10 * time.Second),
					Discovered:  tc.discovered,
					Deleted:     tc.deleted,
				}
				assert.Equal(t, tc.want, deleteETA(s))
			})
		})
	}
}

func TestDeleteSummaryLine(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		deleted int64
		cost    time.Duration
		want    string
	}{
		{"SecondsAndUp", 9344, 27*time.Second + 567*time.Millisecond, `delete backup "my_backup" done: 9,344 objects in 27s`},
		{"SubSecondReportsMillis", 41, 912345 * time.Microsecond, `delete backup "my_backup" done: 41 objects in 912ms`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := jobstate.DeleteStatus{Name: "my_backup", Deleted: tc.deleted, StartTime: start, EndTime: start.Add(tc.cost)}
			assert.Equal(t, tc.want, deleteSummaryLine(s))
		})
	}
}

func TestRenderDelete(t *testing.T) {
	type outcome struct {
		status jobstate.DeleteStatus
		err    error
	}

	t.Run("SuccessSettlesFromSnapshots", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := jobstate.NewStore()
			tracker, err := store.AddDeleteTask("t1", "b1")
			require.NoError(t, err)
			tracker.SetRunning()
			tracker.AddDiscovered(100)

			p := newDiscardProgress(t)
			done := make(chan outcome, 1)
			go func() {
				status, err := renderDelete(context.Background(), p, store, "t1", time.Millisecond)
				done <- outcome{status, err}
			}()
			synctest.Wait()

			tracker.SetListingDone()
			for range 100 {
				tracker.AddDeleted(1)
			}
			tracker.SetSuccess()

			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, jobstate.DeleteStateSuccess, got.status.State)
			assert.Equal(t, int64(100), got.status.Deleted)
			assert.Equal(t, "b1", got.status.Name)
		})
	})

	t.Run("FailureCarriesMessage", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := jobstate.NewStore()
			tracker, err := store.AddDeleteTask("t2", "b2")
			require.NoError(t, err)
			tracker.SetRunning()

			p := newDiscardProgress(t)
			done := make(chan outcome, 1)
			go func() {
				status, err := renderDelete(context.Background(), p, store, "t2", time.Millisecond)
				done <- outcome{status, err}
			}()
			synctest.Wait()

			tracker.SetFail(errors.New("boom"))
			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, jobstate.DeleteStateFail, got.status.State)
			assert.Equal(t, "boom", got.status.ErrorMessage)

			// Already-failed task settles on the first poll without creating a bar.
			early, err := store.AddDeleteTask("t3", "b3")
			require.NoError(t, err)
			early.SetFail(errors.New("early boom"))

			status, err := renderDelete(context.Background(), p, store, "t3", time.Millisecond)
			require.NoError(t, err)
			assert.Equal(t, jobstate.DeleteStateFail, status.State)
			assert.Equal(t, "early boom", status.ErrorMessage)
		})
	})

	t.Run("ContextCancelAborts", func(t *testing.T) {
		store := jobstate.NewStore()
		_, err := store.AddDeleteTask("t3", "b3")
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err = renderDelete(ctx, newDiscardProgress(t), store, "t3", time.Millisecond)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("UnknownTask", func(t *testing.T) {
		_, err := renderDelete(context.Background(), newDiscardProgress(t), jobstate.NewStore(), "nope", time.Millisecond)
		assert.ErrorIs(t, err, jobstate.ErrTaskNotFound)
	})
}
