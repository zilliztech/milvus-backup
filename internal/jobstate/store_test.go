package jobstate

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/tasktree"
)

func TestAddBackupTask_DuplicateName(t *testing.T) {
	store := NewStore()

	tracker, err := store.AddBackupTask("task1", "backupA")
	require.NoError(t, err)

	// A second create with the same name fails while the first is still running.
	_, err = store.AddBackupTask("task2", "backupA")
	assert.Error(t, err)

	// A succeeded backup still blocks reusing the name.
	tracker.SetSuccess()
	_, err = store.AddBackupTask("task3", "backupA")
	assert.Error(t, err)
}

func TestAddDeleteTask_DuplicateName(t *testing.T) {
	store := NewStore()

	assert.ErrorContains(t, store.AddDeleteTask("nil", "backup-1", nil), "nil delete task tree")

	tree1, err := tasktree.New(tasktree.LeafFunc("delete", func(context.Context) error {
		return errors.New("boom")
	}))
	require.NoError(t, err)
	require.NoError(t, store.AddDeleteTask("task-1", "backup-1", tree1))

	// A second delete for the same name is refused while the first is pending/running.
	tree2, err := tasktree.New(tasktree.LeafFunc("delete", func(context.Context) error {
		return nil
	}))
	require.NoError(t, err)
	err = store.AddDeleteTask("task-2", "backup-1", tree2)
	assert.ErrorContains(t, err, "backup-1")

	// A finished job does not block a retry.
	assert.ErrorContains(t, tree1.Run(context.Background()), "boom")
	require.NoError(t, store.AddDeleteTask("task-2", "backup-1", tree2))
}
