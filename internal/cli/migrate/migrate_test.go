package migrate

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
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

func TestMigrateExplain(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)

	backupDir := mpath.BackupDir(root, "b1")
	require.NoError(t, meta.Write(ctx, cli, backupDir, &backuppb.BackupInfo{Id: "id-1", Name: "b1"}))

	var params cfg.Config
	params.Backup.Storage.Provider.Val = cfg.ProviderLocal
	params.Backup.Storage.RootPath.Val = root
	params.Transfer.Concurrency.Val = 4

	cmd := NewCmd(func() (*cfg.Config, error) { return &params, nil })
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetArgs([]string{"--name", "b1", "--cluster_id", "in01-abc", "--explain"})

	require.NoError(t, cmd.Execute())
	assert.Equal(t,
		"Migrate [serial] (backup=b1)\n"+
			"├── Apply Volume (cluster=in01-abc)\n"+
			"├── Upload (src="+backupDir+", mode=streaming, concurrency=4)\n"+
			"└── Start Migrate (cluster=in01-abc)\n",
		stdout.String(),
	)
}
