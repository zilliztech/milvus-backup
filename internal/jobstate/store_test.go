package jobstate

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

	tracker, err := store.AddDeleteTask("task-1", "backup-1")
	require.NoError(t, err)

	// A second delete for the same name is refused while the first runs.
	_, err = store.AddDeleteTask("task-2", "backup-1")
	assert.ErrorContains(t, err, "backup-1")

	// A finished job does not block a retry.
	tracker.SetFail(errors.New("boom"))
	_, err = store.AddDeleteTask("task-2", "backup-1")
	assert.NoError(t, err)
}
