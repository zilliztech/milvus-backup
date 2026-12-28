package task

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
