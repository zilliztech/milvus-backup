package jobstate

import (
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
