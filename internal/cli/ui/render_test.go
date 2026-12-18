package ui

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/task"
)

type stubMeterTask struct {
	unit  task.WorkUnit
	runFn func(context.Context) error
	done  atomic.Int64
	total atomic.Int64
	exact atomic.Bool
	phase atomic.Value
}

func (s *stubMeterTask) Execute(ctx context.Context) error { return s.runFn(ctx) }

func (s *stubMeterTask) Meter() task.Meter {
	phase, _ := s.phase.Load().(string)
	return task.Meter{
		Unit:       s.unit,
		Done:       s.done.Load(),
		Total:      s.total.Load(),
		TotalExact: s.exact.Load(),
		Phase:      phase,
	}
}

func newDiscardSession(t *testing.T) *Session {
	t.Helper()
	sess := NewSessionWithOutput(io.Discard)
	t.Cleanup(sess.Close)
	return sess
}

func TestProjectFrameAndFormatting(t *testing.T) {
	t0 := time.Unix(1000, 0)
	debounce := 200 * time.Millisecond

	t.Run("FormatCountAndMeterStats", func(t *testing.T) {
		assert.Equal(t, "0", FormatCount(0))
		assert.Equal(t, "9,344", FormatCount(9344))
		assert.Equal(t, "1,000,000", FormatCount(1_000_000))

		approx := task.Meter{
			Unit:       task.UnitObjects,
			Done:       800,
			Total:      1200,
			TotalExact: false,
			Phase:      "listing objects",
		}
		show, _, _, stats := meterBarFields(approx, t0, t0.Add(500*time.Millisecond))
		assert.False(t, show)
		assert.Equal(t, "800 / ~1,200", stats)

		_, _, _, stats = meterBarFields(approx, t0, t0.Add(2*time.Second))
		assert.Equal(t, "800 / ~1,200  400 obj/s", stats)

		exactBytes := task.Meter{
			Unit:       task.UnitBytes,
			Done:       1 << 30,
			Total:      3 << 30,
			TotalExact: true,
		}
		show, _, _, stats = meterBarFields(exactBytes, t0, t0.Add(2*time.Second))
		assert.True(t, show)
		assert.Equal(t, "1.00 GiB / 3.00 GiB  512.00 MiB/s  ETA 4s", stats)
	})

	t.Run("FitLabelPreservesUTF8AndDisplayWidth", func(t *testing.T) {
		assert.Equal(t, "...efghij", fitLabel("abcdefghij", 9))
		assert.Equal(t, "abc", fitLabel("abcdef", 3))
		assert.Equal(t, "ab   ", fitLabel("ab", 5))
		assert.Empty(t, fitLabel("abc", 0))

		cjk := fitLabel("备份任务/集合名称很长", 10)
		assert.True(t, utf8.ValidString(cjk))
		assert.Equal(t, 10, asciiWidth.StringWidth(cjk))
		assert.Equal(t, "...称很长 ", cjk)

		shortWidth := fitLabel("备份任务", 3)
		assert.True(t, utf8.ValidString(shortWidth))
		assert.Equal(t, 3, asciiWidth.StringWidth(shortWidth))
	})

	t.Run("SingleLeafDeduplicatesChildList", func(t *testing.T) {
		m := task.Meter{Unit: task.UnitObjects, Done: 10, Total: 20, Phase: "listing objects"}
		root := task.NodeSnapshot{
			Name:  "b1",
			State: task.StateRunning,
			Meter: &m,
		}
		frame := projectFrame(root, t0, debounce)
		assert.Equal(t, []string{""}, frame.order)
		assert.Equal(t, "listing objects  ", frame.rows[""].phase)
		assert.Equal(t, "10 / ~20", frame.rows[""].stats)
	})

	t.Run("DebouncesFastNonMeteredLeavesAndCapsVisible", func(t *testing.T) {
		m := task.Meter{Unit: task.UnitBytes, Done: 1024, Total: 4096, TotalExact: true}
		children := []task.NodeSnapshot{
			{Name: "fast-ddl", Path: "fast-ddl", State: task.StateRunning, StartTime: t0.Add(-50 * time.Millisecond)},
			{Name: "flush-all", Path: "flush-all", State: task.StateRunning, StartTime: t0.Add(-2 * time.Second)},
			{Name: "done-ddl", Path: "done-ddl", State: task.StateSucceeded},
		}
		for i := range 9 {
			path := fmt.Sprintf("coll-%d", i)
			children = append(children, task.NodeSnapshot{
				Name:      path,
				Path:      path,
				State:     task.StateRunning,
				StartTime: t0,
				Meter:     &m,
			})
		}

		frame := projectFrame(task.NodeSnapshot{
			Name:     "backup1",
			State:    task.StateRunning,
			Meter:    &m,
			Children: children,
		}, t0, debounce)

		assert.Len(t, frame.order, 1+maxVisibleLeaves)
		assert.Equal(t, "flush-all", frame.order[1])
		assert.NotContains(t, frame.rows[""].stats, "(1/12)")
		assert.Contains(t, frame.rows[""].stats, "+2 active")
	})

	t.Run("UnknownEmptyTotalShowsPhaseOnly", func(t *testing.T) {
		show, _, _, stats := meterBarFields(task.Meter{Unit: task.UnitObjects}, t0, t0.Add(2*time.Second))
		assert.False(t, show)
		assert.Empty(t, stats)

		m := task.Meter{Unit: task.UnitObjects, Phase: "listing objects"}
		frame := projectFrame(task.NodeSnapshot{Name: "b1", State: task.StateRunning, Meter: &m}, t0, debounce)
		assert.Equal(t, []string{""}, frame.order)
		assert.Equal(t, "listing objects  ", frame.rows[""].phase)
		assert.Empty(t, frame.rows[""].stats)

		_, _, _, stats = meterBarFields(task.Meter{Unit: task.UnitObjects, TotalExact: true}, t0, t0)
		assert.Equal(t, "0 / 0", stats)
	})

	t.Run("SerialSingleActiveLeafCollapsesIntoRoot", func(t *testing.T) {
		leafMeter := task.Meter{Unit: task.UnitObjects, Done: 2520, Total: 10000, TotalExact: true, Phase: "deleting objects"}
		rootMeter := task.Meter{Unit: task.UnitObjects, Done: 2520, Total: 10000, TotalExact: true}
		frame := projectFrame(task.NodeSnapshot{
			Name:  "demo",
			State: task.StateRunning,
			Meter: &rootMeter,
			Children: []task.NodeSnapshot{
				{Name: "delete-objects", Path: "delete-objects", State: task.StateRunning, StartTime: t0, Meter: &leafMeter},
				{Name: "clean-empty-dirs", Path: "clean-empty-dirs", State: task.StatePending},
			},
		}, t0, debounce)

		assert.Equal(t, []string{""}, frame.order)
		root := frame.rows[""]
		assert.Equal(t, "demo  ", root.label)
		assert.Equal(t, "deleting objects  ", root.phase)
		assert.Equal(t, "2,520 / 10,000", root.stats)
		assert.True(t, root.showBar)
	})

	t.Run("SerialUnmeteredTailKeepsRootMeterWithoutPhase", func(t *testing.T) {
		leafMeter := task.Meter{Unit: task.UnitObjects, Done: 10000, Total: 10000, TotalExact: true}
		frame := projectFrame(task.NodeSnapshot{
			Name:  "demo",
			State: task.StateRunning,
			Meter: &leafMeter,
			Children: []task.NodeSnapshot{
				{Name: "delete-objects", Path: "delete-objects", State: task.StateSucceeded, Meter: &leafMeter},
				{Name: "clean-empty-dirs", Path: "clean-empty-dirs", State: task.StateRunning, StartTime: t0.Add(-2 * time.Second)},
			},
		}, t0, debounce)

		assert.Equal(t, []string{""}, frame.order)
		assert.Empty(t, frame.rows[""].phase)
		assert.Equal(t, "10,000 / 10,000", frame.rows[""].stats)
	})

	t.Run("ParallelActiveLeavesExpandWithoutLeafCount", func(t *testing.T) {
		a := task.Meter{Unit: task.UnitObjects, Done: 10, Total: 100, TotalExact: true}
		b := task.Meter{Unit: task.UnitObjects, Done: 50, Total: 100, TotalExact: true}
		rootMeter := task.Meter{Unit: task.UnitObjects, Done: 60, Total: 200, TotalExact: true}
		frame := projectFrame(task.NodeSnapshot{
			Name:  "backup1",
			State: task.StateRunning,
			Meter: &rootMeter,
			Children: []task.NodeSnapshot{
				{Name: "coll-a", Path: "coll-a", State: task.StateRunning, StartTime: t0, Meter: &a},
				{Name: "coll-b", Path: "coll-b", State: task.StateRunning, StartTime: t0, Meter: &b},
			},
		}, t0, debounce)

		assert.Equal(t, []string{"", "coll-a", "coll-b"}, frame.order)
		assert.Equal(t, "60 / 200", frame.rows[""].stats)
	})

	t.Run("FallsBackToLeafCountsWhenRootHasNoMeter", func(t *testing.T) {
		frame := projectFrame(task.NodeSnapshot{
			Name:  "meta_backup",
			State: task.StateRunning,
			Children: []task.NodeSnapshot{
				{Name: "c1", Path: "c1", State: task.StateSucceeded},
				{Name: "c2", Path: "c2", State: task.StateRunning, StartTime: t0},
			},
		}, t0, debounce)

		assert.True(t, frame.rows[""].showBar)
		assert.Equal(t, "1 / 2 tasks", frame.rows[""].stats)
	})
}

func TestRenderTreeLifecycle(t *testing.T) {
	type outcome struct {
		snap task.NodeSnapshot
		err  error
	}

	t.Run("SingleAndMultiLeafSettleFromManager", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mgr := task.NewManager()
			gate1 := make(chan struct{})
			gate2 := make(chan struct{})

			mt := &stubMeterTask{
				unit: task.UnitObjects,
				runFn: func(context.Context) error {
					<-gate1
					return nil
				},
			}
			mt.total.Store(100)
			mt.phase.Store("listing objects")

			tree, err := task.NewTree(task.Serial("b1",
				task.Leaf("delete-objects", mt),
				task.LeafFunc("clean-empty-dirs", func(context.Context) error {
					<-gate2
					return nil
				}),
			))
			require.NoError(t, err)
			require.NoError(t, mgr.Submit("t1", tree))

			sess := newDiscardSession(t)
			done := make(chan outcome, 1)
			go func() {
				snap, err := renderTree(context.Background(), sess, mgr, "t1", time.Millisecond)
				done <- outcome{snap, err}
			}()
			synctest.Wait()

			mt.exact.Store(true)
			mt.phase.Store("deleting objects")
			mt.done.Store(100)
			close(gate1)
			time.Sleep(5 * time.Millisecond)
			synctest.Wait()

			close(gate2)
			got := <-done
			require.NoError(t, got.err)
			assert.Equal(t, task.StateSucceeded, got.snap.State)
			require.NotNil(t, got.snap.Meter)
			assert.EqualValues(t, 100, got.snap.Meter.Done)
		})
	})

	t.Run("FailureAndContextCancelAndUnknownTask", func(t *testing.T) {
		mgr := task.NewManager()
		_, err := renderTree(context.Background(), newDiscardSession(t), mgr, "missing", time.Millisecond)
		assert.ErrorIs(t, err, task.ErrNotFound)

		failTree, err := task.NewTree(task.LeafFunc("b2", func(context.Context) error {
			return errors.New("boom")
		}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("t2", failTree))
		_, err = mgr.Wait(context.Background(), "t2")
		require.NoError(t, err)

		snap, err := renderTree(context.Background(), newDiscardSession(t), mgr, "t2", time.Millisecond)
		require.NoError(t, err)
		assert.Equal(t, task.StateFailed, snap.State)
		assert.ErrorContains(t, snap.Error, "boom")

		gate := make(chan struct{})
		defer close(gate)
		slowTree, err := task.NewTree(task.LeafFunc("b3", func(context.Context) error {
			<-gate
			return nil
		}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("t3", slowTree))

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = renderTree(ctx, newDiscardSession(t), mgr, "t3", time.Millisecond)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("WaitNonTTYAndEmitsRenderedFrames", func(t *testing.T) {
		mgr := task.NewManager()
		fast, err := task.NewTree(task.LeafFunc("b4", func(context.Context) error { return nil }))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("t4", fast))

		snap, err := Wait(context.Background(), mgr, "t4")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)

		synctest.Test(t, func(t *testing.T) {
			localMgr := task.NewManager()
			gate := make(chan struct{})
			mt := &stubMeterTask{
				unit: task.UnitObjects,
				runFn: func(context.Context) error {
					<-gate
					return nil
				},
			}
			mt.done.Store(5)
			mt.total.Store(10)
			mt.exact.Store(true)
			mt.phase.Store("deleting objects")

			multiTree, err := task.NewTree(task.Parallel("b5",
				task.Leaf("part-a", mt),
				task.LeafFunc("part-b", func(context.Context) error {
					<-gate
					return nil
				}),
			))
			require.NoError(t, err)
			require.NoError(t, localMgr.Submit("t5", multiTree))

			var buf bytes.Buffer
			sess := NewSessionWithOutput(&buf)
			done := make(chan outcome, 1)
			go func() {
				s, rErr := renderTree(context.Background(), sess, localMgr, "t5", 10*time.Millisecond)
				done <- outcome{s, rErr}
			}()

			time.Sleep(25 * time.Millisecond)
			synctest.Wait()
			close(gate)
			got := <-done
			sess.Close()

			require.NoError(t, got.err)
			assert.Equal(t, task.StateSucceeded, got.snap.State)

			rendered := buf.String()
			assert.Contains(t, rendered, "b5")
			assert.Contains(t, rendered, "part-a")
			assert.Contains(t, rendered, "deleting objects")
			assert.Contains(t, rendered, "5 / 10")
			assert.Contains(t, rendered, "[=")
		})
	})
}
