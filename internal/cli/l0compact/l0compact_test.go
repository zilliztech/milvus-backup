package l0compact

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
)

func TestValidateRejectsBadNames(t *testing.T) {
	// --output that would escape or nest outside a normal backup dir.
	for _, bad := range []string{"../victim", "a/b", "..", "/abs", ".hidden"} {
		o := &options{name: "src", output: bad}
		assert.Error(t, o.validate(), "validate() accepted invalid --output %q", bad)
	}
	// --name is validated the same way.
	assert.Error(t, (&options{name: "../x", output: "out"}).validate(), "validate() accepted invalid --name ../x")
	// A valid name/output pair passes.
	assert.NoError(t, (&options{name: "src", output: "src_l0c"}).validate())
	// Default output is also validated (derived from a valid name).
	o := &options{name: "src"}
	assert.NoError(t, o.validate())
	assert.Equal(t, "src_l0compacted", o.output)
}

func TestL0CompactExplain(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)

	srcDir := mpath.BackupDir(root, "b1")
	require.NoError(t, meta.Write(ctx, cli, srcDir, &backuppb.BackupInfo{
		Id:   "id-1",
		Name: "b1",
		CollectionBackups: []*backuppb.CollectionBackupInfo{{
			CollectionId: 1,
			L0Segments:   []*backuppb.SegmentBackupInfo{{SegmentId: 100, VChannel: "vch0"}},
			PartitionBackups: []*backuppb.PartitionBackupInfo{{
				PartitionId:    10,
				SegmentBackups: []*backuppb.SegmentBackupInfo{{SegmentId: 200, VChannel: "vch0"}},
			}},
		}},
	}))

	var params cfg.Config
	params.Backup.Storage.Provider.Val = cfg.ProviderLocal
	params.Backup.Storage.RootPath.Val = root

	t.Run("FreshDestination", func(t *testing.T) {
		dstDir := mpath.BackupDir(root, "b1_l0compacted")

		cmd := NewCmd(func() (*cfg.Config, error) { return &params, nil })
		var stdout bytes.Buffer
		cmd.SetOut(&stdout)
		cmd.SetArgs([]string{"--name", "b1", "--explain"})

		require.NoError(t, cmd.Execute())
		assert.Equal(t,
			"L0 Compact [serial] (backup=b1, output=b1_l0compacted)\n"+
				"├── Copy Binlogs (src="+mpath.BackupBinlogDir(srcDir)+", dst="+mpath.BackupBinlogDir(dstDir)+", concurrency=10)\n"+
				"├── Fold L0 (l0_segments=1, target_segments=1)\n"+
				"├── Cleanup L0 Orphans (l0_segments=1)\n"+
				"└── Write Meta (dst="+mpath.MetaDir(dstDir)+")\n",
			stdout.String(),
		)
		assert.NoDirExists(t, filepath.Join(root, "b1_l0compacted"))
	})

	t.Run("NonEmptyDestinationRequiresForceAndDoesNotDelete", func(t *testing.T) {
		dstDir := mpath.BackupDir(root, "b1_out")
		stale := filepath.Join(dstDir, "stale")
		require.NoError(t, storage.Write(ctx, cli, stale, []byte("old")))

		cmd := NewCmd(func() (*cfg.Config, error) { return &params, nil })
		var stdout bytes.Buffer
		cmd.SetOut(&stdout)
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetArgs([]string{"--name", "b1", "--output", "b1_out", "--explain"})
		assert.ErrorContains(t, cmd.Execute(), "not empty")
		assert.FileExists(t, stale)

		cmd = NewCmd(func() (*cfg.Config, error) { return &params, nil })
		stdout.Reset()
		cmd.SetOut(&stdout)
		cmd.SetArgs([]string{"--name", "b1", "--output", "b1_out", "--force", "--explain"})

		require.NoError(t, cmd.Execute())
		assert.Equal(t,
			"L0 Compact [serial] (backup=b1, output=b1_out)\n"+
				"├── Clear Dst [serial]\n"+
				"│   ├── Delete Objects (prefix="+dstDir+")\n"+
				"│   └── Clean Empty Dirs (prefix="+dstDir+")\n"+
				"├── Copy Binlogs (src="+mpath.BackupBinlogDir(srcDir)+", dst="+mpath.BackupBinlogDir(dstDir)+", concurrency=10)\n"+
				"├── Fold L0 (l0_segments=1, target_segments=1)\n"+
				"├── Cleanup L0 Orphans (l0_segments=1)\n"+
				"└── Write Meta (dst="+mpath.MetaDir(dstDir)+")\n",
			stdout.String(),
		)
		assert.FileExists(t, stale)
	})
}
