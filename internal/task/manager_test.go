package task

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubPhasedMeterTask struct {
	runFn func(context.Context) error
	done  atomic.Int64
	total atomic.Int64
	exact atomic.Bool
	phase atomic.Value
}

func (s *stubPhasedMeterTask) Execute(ctx context.Context) error { return s.runFn(ctx) }

func (s *stubPhasedMeterTask) Meter() Meter {
	phase, _ := s.phase.Load().(string)
	return Meter{
		Unit:       UnitObjects,
		Done:       s.done.Load(),
		Total:      s.total.Load(),
		TotalExact: s.exact.Load(),
		Phase:      phase,
	}
}

func TestSnapshotPathAndPhaseInvariants(t *testing.T) {
	gate := make(chan struct{})
	running := make(chan struct{})
	mt := &stubPhasedMeterTask{
		runFn: func(context.Context) error {
			close(running)
			<-gate
			return nil
		},
	}
	mt.done.Store(50)
	mt.total.Store(30) // Done > Total while !TotalExact must clamp Total upward to 50
	mt.phase.Store("listing objects")

	tree, err := NewTree(Serial("root",
		Parallel("group",
			Leaf("work", mt),
			LeafFunc("noop", func(context.Context) error { return nil }),
		),
	))
	require.NoError(t, err)

	pre := tree.Snapshot()
	assert.Equal(t, "", pre.Path)
	assert.Equal(t, "group", pre.Children[0].Path)
	assert.Equal(t, "group/work", pre.Children[0].Children[0].Path)
	assert.Equal(t, "", pre.Children[0].Children[0].Meter.Phase)

	done := make(chan error, 1)
	go func() { done <- tree.Run(context.Background()) }()
	<-running

	mid := tree.Snapshot()
	workSnap := mid.Children[0].Children[0]
	require.NotNil(t, workSnap.Meter)
	assert.Equal(t, "listing objects", workSnap.Meter.Phase)
	assert.EqualValues(t, 50, workSnap.Meter.Done)
	assert.EqualValues(t, 50, workSnap.Meter.Total)
	require.NotNil(t, mid.Meter)
	assert.Equal(t, "", mid.Meter.Phase)

	close(gate)
	require.NoError(t, <-done)

	post := tree.Snapshot()
	assert.Equal(t, "", post.Children[0].Children[0].Meter.Phase)
}

func TestManagerLifecycle(t *testing.T) {
	t.Run("RejectsEmptyIDAndNilTree", func(t *testing.T) {
		mgr := NewManager()
		tree, err := NewTree(LeafFunc("ok", func(context.Context) error { return nil }))
		require.NoError(t, err)

		assert.ErrorContains(t, mgr.Submit("", tree), "empty task id")
		assert.ErrorContains(t, mgr.Submit("t1", nil), "nil task tree")
	})

	t.Run("EnforcesIDAndExclusiveKeyConflictsUntilSettled", func(t *testing.T) {
		mgr := NewManager()
		gate := make(chan struct{})

		tree1, err := NewTree(LeafFunc("b1", func(context.Context) error {
			<-gate
			return errors.New("boom")
		}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("t1", tree1, WithExclusiveKey("backup:b1")))

		tree2, err := NewTree(LeafFunc("b1", func(context.Context) error { return nil }))
		require.NoError(t, err)

		err = mgr.Submit("t1", tree2)
		assert.ErrorIs(t, err, ErrConflict)

		err = mgr.Submit("t2", tree2, WithExclusiveKey("backup:b1"))
		assert.ErrorIs(t, err, ErrConflict)
		assert.ErrorContains(t, err, "backup:b1")

		close(gate)
		snap, err := mgr.Wait(context.Background(), "t1")
		require.NoError(t, err)
		assert.Equal(t, StateFailed, snap.State)
		assert.ErrorContains(t, snap.Error, "boom")

		require.NoError(t, mgr.Submit("t2", tree2, WithExclusiveKey("backup:b1")))
		snap, err = mgr.Wait(context.Background(), "t2")
		require.NoError(t, err)
		assert.Equal(t, StateSucceeded, snap.State)
	})

	t.Run("NotFoundAndDetachedWaitCancellation", func(t *testing.T) {
		mgr := NewManager()

		_, err := mgr.Snapshot("missing")
		assert.ErrorIs(t, err, ErrNotFound)
		_, err = mgr.Wait(context.Background(), "missing")
		assert.ErrorIs(t, err, ErrNotFound)

		gate := make(chan struct{})
		tree, err := NewTree(LeafFunc("b1", func(ctx context.Context) error {
			<-gate
			return ctx.Err()
		}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("t1", tree))

		waitCtx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = mgr.Wait(waitCtx, "t1")
		assert.ErrorIs(t, err, context.Canceled)

		close(gate)
		snap, err := mgr.Wait(context.Background(), "t1")
		require.NoError(t, err)
		assert.Equal(t, StateSucceeded, snap.State)
	})
}
