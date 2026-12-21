package migrate

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMigrateOptionsAndOutput(t *testing.T) {
	t.Run("RequiresClusterIDAndBackupName", func(t *testing.T) {
		var o options
		assert.ErrorContains(t, o.validate(), "cluster id is required")

		o.clusterID = "in01-abc"
		assert.ErrorContains(t, o.validate(), "backup name is required")

		o.backupName = "backup_1"
		require.NoError(t, o.validate())
	})

	t.Run("FormatsCompletionLines", func(t *testing.T) {
		var buf bytes.Buffer
		writeMigrateCompletion(&buf, "my_backup", "in01-abc", "job-42")
		assert.Equal(t,
			"Successfully triggered migration with backup name: my_backup target cluster: in01-abc \n"+
				"migration job id: job-42. \n"+
				"You can check the progress of the migration job in Zilliz Cloud console.\n",
			buf.String(),
		)
	})
}
