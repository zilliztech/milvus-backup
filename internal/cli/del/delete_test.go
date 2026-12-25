package del

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestDeleteOptionsAndSummaryLine(t *testing.T) {
	t.Run("RequiresBackupName", func(t *testing.T) {
		var o options
		assert.ErrorContains(t, o.validate(), "backup name is required")
		o.name = "b1"
		assert.NoError(t, o.validate())
	})

	t.Run("FormatsSummaryLine", func(t *testing.T) {
		t0 := time.Unix(100, 0)
		m1 := task.Meter{Unit: task.UnitObjects, Done: 9344}
		assert.Equal(t, `delete backup "my_backup" done: 9,344 objects in 27s`,
			deleteSummaryLine("my_backup", task.NodeSnapshot{
				StartTime: t0,
				EndTime:   t0.Add(27*time.Second + 567*time.Millisecond),
				Meter:     &m1,
			}))

		m2 := task.Meter{Unit: task.UnitObjects, Done: 41}
		assert.Equal(t, `delete backup "my_backup" done: 41 objects in 912ms`,
			deleteSummaryLine("my_backup", task.NodeSnapshot{
				StartTime: t0,
				EndTime:   t0.Add(912345 * time.Microsecond),
				Meter:     &m2,
			}))
	})
}

func TestDeleteExplain(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)

	backupDir := mpath.BackupDir(root, "b1")
	require.NoError(t, meta.Write(ctx, cli, backupDir, &backuppb.BackupInfo{Id: "id-1", Name: "b1"}))
	dataFile := filepath.Join(backupDir, "binlogs", "seg1")
	require.NoError(t, storage.Write(ctx, cli, dataFile, []byte("payload")))

	var params cfg.Config
	params.Backup.Storage.Provider.Val = cfg.ProviderLocal
	params.Backup.Storage.RootPath.Val = root

	cmd := NewCmd(func() (*cfg.Config, error) { return &params, nil })
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetArgs([]string{"--name", "b1", "--explain"})

	require.NoError(t, cmd.Execute())
	assert.Equal(t,
		"Delete [serial]\n"+
			"├── Delete Objects (prefix="+backupDir+")\n"+
			"└── Clean Empty Dirs (prefix="+backupDir+")\n",
		stdout.String(),
	)
	assert.FileExists(t, dataFile)
}
