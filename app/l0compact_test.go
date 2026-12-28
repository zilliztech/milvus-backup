package app

import (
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
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestStartL0Compact(t *testing.T) {
	newLocalEnv := func(t *testing.T) (storage.Client, string) {
		t.Helper()
		ctx := context.Background()
		cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)
		root := t.TempDir()
		srcDir := mpath.BackupDir(root, "src")
		require.NoError(t, meta.Write(ctx, cli, srcDir, &backuppb.BackupInfo{
			Id:   "src-id",
			Name: "src",
		}))
		return cli, root
	}

	t.Run("RejectsNonEmptyDestinationWithoutForceAndClearsWithForce", func(t *testing.T) {
		ctx := context.Background()
		cli, root := newLocalEnv(t)
		dstDir := mpath.BackupDir(root, "dst")
		require.NoError(t, storage.Write(ctx, cli, filepath.Join(dstDir, "stale"), []byte("old")))

		mgr := task.NewManager()
		err := startL0Compact(ctx, mgr, cli, "bkt", root, L0CompactRequest{
			TaskID:     "task-1",
			BackupName: "src",
			OutputName: "dst",
			Force:      false,
		})
		require.Error(t, err)
		assert.ErrorContains(t, err, "not empty")
		_, snapErr := mgr.Snapshot("task-1")
		assert.ErrorIs(t, snapErr, task.ErrNotFound)

		require.NoError(t, startL0Compact(ctx, mgr, cli, "bkt", root, L0CompactRequest{
			TaskID:     "task-2",
			BackupName: "src",
			OutputName: "dst",
			Force:      true,
		}))

		snap, err := mgr.Wait(ctx, "task-2")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)
		assert.Equal(t, task.Labels{L0CompactSourceLabel: "src"}, snap.Labels)
		require.Len(t, snap.Children, 5)
		assert.Equal(t, "clear-dst", snap.Children[0].Name)

		_, err = storage.Read(ctx, cli, filepath.Join(dstDir, "stale"))
		assert.Error(t, err)

		out, err := meta.Read(ctx, cli, dstDir)
		require.NoError(t, err)
		assert.Equal(t, "dst", out.GetName())
	})

	t.Run("SkipsClearDstWhenDestinationEmptyEvenWithForce", func(t *testing.T) {
		ctx := context.Background()
		cli, root := newLocalEnv(t)

		mgr := task.NewManager()
		require.NoError(t, startL0Compact(ctx, mgr, cli, "bkt", root, L0CompactRequest{
			TaskID:     "task-empty",
			BackupName: "src",
			OutputName: "dst",
			Force:      true,
		}))

		snap, err := mgr.Wait(ctx, "task-empty")
		require.NoError(t, err)
		assert.Equal(t, task.StateSucceeded, snap.State)
		require.Len(t, snap.Children, 4)
		assert.Equal(t, "copy-binlogs", snap.Children[0].Name)
	})

	t.Run("RefusesConcurrentWriteToSameOutput", func(t *testing.T) {
		ctx := context.Background()
		cli, root := newLocalEnv(t)

		mgr := task.NewManager()
		gate := make(chan struct{})
		defer close(gate)

		existing, err := task.NewTree(task.LeafFunc("dst", func(context.Context) error {
			<-gate
			return nil
		}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("task-0", existing, task.WithExclusiveKey(l0CompactExclusiveKey("bkt", root, "dst"))))

		err = startL0Compact(ctx, mgr, cli, "bkt", root, L0CompactRequest{
			TaskID:     "task-1",
			BackupName: "src",
			OutputName: "dst",
			Force:      true,
		})
		assert.ErrorIs(t, err, task.ErrConflict)
	})

	t.Run("RefusesInvalidNamesAndMissingSource", func(t *testing.T) {
		ctx := context.Background()
		cli, root := newLocalEnv(t)
		mgr := task.NewManager()

		assert.Error(t, startL0Compact(ctx, mgr, cli, "bkt", root, L0CompactRequest{
			TaskID: "t1", BackupName: "src", OutputName: "src",
		}))
		assert.Error(t, startL0Compact(ctx, mgr, cli, "bkt", root, L0CompactRequest{
			TaskID: "t2", BackupName: "missing", OutputName: "dst",
		}))
	})
}

func TestPlanL0Compact(t *testing.T) {
	newLocalEnv := func(t *testing.T) (storage.Client, string) {
		t.Helper()
		ctx := context.Background()
		cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)
		root := t.TempDir()
		srcDir := mpath.BackupDir(root, "src")
		require.NoError(t, meta.Write(ctx, cli, srcDir, &backuppb.BackupInfo{
			Id:   "src-id",
			Name: "src",
			CollectionBackups: []*backuppb.CollectionBackupInfo{{
				CollectionId: 1,
				L0Segments:   []*backuppb.SegmentBackupInfo{{SegmentId: 100, VChannel: "vch0"}},
				PartitionBackups: []*backuppb.PartitionBackupInfo{{
					PartitionId:    10,
					SegmentBackups: []*backuppb.SegmentBackupInfo{{SegmentId: 200, VChannel: "vch0"}},
				}},
			}},
		}))
		return cli, root
	}

	t.Run("BuildsTreeWithoutMutatingDestination", func(t *testing.T) {
		ctx := context.Background()
		cli, root := newLocalEnv(t)

		tree, err := planL0Compact(ctx, cli, root, L0CompactRequest{
			BackupName: "src",
			OutputName: "dst",
		})
		require.NoError(t, err)

		snap := tree.Snapshot()
		assert.Equal(t, "l0-compact", snap.Name)
		assert.Equal(t, task.KindSerial, snap.Kind)
		assert.Equal(t, "backup=src, output=dst", snap.Desc)
		assert.Equal(t, task.StatePending, snap.State)
		assert.Equal(t, task.Labels{L0CompactSourceLabel: "src"}, snap.Labels)
		require.Len(t, snap.Children, 4)
		assert.Equal(t, "copy-binlogs", snap.Children[0].Name)
		assert.Equal(t, "l0_segments=1, target_segments=1", snap.Children[1].Desc)
		assert.NoDirExists(t, filepath.Join(root, "dst"))
	})

	t.Run("IncludesClearDstWithoutDeletingStaleFilesWhenForced", func(t *testing.T) {
		ctx := context.Background()
		cli, root := newLocalEnv(t)
		dstDir := mpath.BackupDir(root, "dst")
		stale := filepath.Join(dstDir, "stale")
		require.NoError(t, storage.Write(ctx, cli, stale, []byte("old")))

		_, err := planL0Compact(ctx, cli, root, L0CompactRequest{
			BackupName: "src",
			OutputName: "dst",
			Force:      false,
		})
		assert.ErrorContains(t, err, "not empty")

		tree, err := planL0Compact(ctx, cli, root, L0CompactRequest{
			BackupName: "src",
			OutputName: "dst",
			Force:      true,
		})
		require.NoError(t, err)

		snap := tree.Snapshot()
		assert.Equal(t, task.StatePending, snap.State)
		require.Len(t, snap.Children, 5)
		assert.Equal(t, "clear-dst", snap.Children[0].Name)
		assert.FileExists(t, stale)
	})

	t.Run("RefusesInvalidNamesAndMissingSource", func(t *testing.T) {
		ctx := context.Background()
		cli, root := newLocalEnv(t)

		_, err := planL0Compact(ctx, cli, root, L0CompactRequest{BackupName: "src", OutputName: "src"})
		assert.Error(t, err)
		_, err = planL0Compact(ctx, cli, root, L0CompactRequest{BackupName: "missing", OutputName: "dst"})
		assert.Error(t, err)
	})
}

func TestHasL0AndOutputExists(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	params, err := cfg.Load("", map[string]string{
		"backup.storage.provider": cfg.ProviderLocal,
		"backup.storage.rootPath": root,
	})
	require.NoError(t, err)

	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)

	cleanDir := mpath.BackupDir(root, "clean")
	require.NoError(t, meta.Write(ctx, cli, cleanDir, &backuppb.BackupInfo{Name: "clean"}))

	has, err := HasL0(ctx, params, "clean")
	require.NoError(t, err)
	assert.False(t, has)

	exists, err := L0CompactOutputExists(ctx, params, "clean")
	require.NoError(t, err)
	assert.True(t, exists)

	exists, err = L0CompactOutputExists(ctx, params, "missing")
	require.NoError(t, err)
	assert.False(t, exists)

	l0Dir := mpath.BackupDir(root, "with_l0")
	require.NoError(t, meta.Write(ctx, cli, l0Dir, &backuppb.BackupInfo{
		Name: "with_l0",
		CollectionBackups: []*backuppb.CollectionBackupInfo{{
			L0Segments: []*backuppb.SegmentBackupInfo{{SegmentId: 100}},
		}},
	}))

	has, err = HasL0(ctx, params, "with_l0")
	require.NoError(t, err)
	assert.True(t, has)
}
