package l0compact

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
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestPlanFoldsAndDropsL0(t *testing.T) {
	ctx := context.Background()
	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	dstDir := filepath.Join(tmp, "dst")

	info := buildSyntheticV2Backup(ctx, t, cli, srcDir)
	require.NoError(t, meta.Write(ctx, cli, srcDir, info))

	tree, err := task.NewTree(Plan(PlanArgs{
		BackupName: "src",
		OutputName: "dst",
		Cli:        cli,
		SrcDir:     srcDir,
		DstDir:     dstDir,
		Info:       info,
	}))
	require.NoError(t, err)
	require.NoError(t, tree.Run(ctx))

	snap := tree.Snapshot()
	assert.Equal(t, task.StateSucceeded, snap.State)
	assert.Equal(t, task.Labels{LabelSource: "src"}, snap.Labels)
	require.Len(t, snap.Children, 4)
	assert.Equal(t, "copy-binlogs", snap.Children[0].Name)
	require.NotNil(t, snap.Children[0].Meter)
	assert.Equal(t, task.UnitBytes, snap.Children[0].Meter.Unit)
	assert.Greater(t, snap.Children[0].Meter.Done, int64(0))
	assert.Equal(t, snap.Children[0].Meter.Total, snap.Children[0].Meter.Done)
	assert.True(t, snap.Children[0].Meter.TotalExact)

	assert.Equal(t, "fold-l0", snap.Children[1].Name)
	require.NotNil(t, snap.Children[1].Meter)
	assert.Equal(t, task.UnitObjects, snap.Children[1].Meter.Unit)
	assert.Equal(t, int64(1), snap.Children[1].Meter.Done)
	assert.Equal(t, int64(1), snap.Children[1].Meter.Total)
	assert.True(t, snap.Children[1].Meter.TotalExact)

	assert.Equal(t, "cleanup-l0-orphans", snap.Children[2].Name)
	assert.Equal(t, "write-meta", snap.Children[3].Name)

	out, err := meta.Read(ctx, cli, dstDir)
	require.NoError(t, err)
	require.Len(t, out.GetCollectionBackups(), 1)
	assert.Equal(t, "dst", out.GetName())
	assert.NotEqual(t, "bk-1", out.GetId())

	// Caller's source BackupInfo must remain untouched.
	assert.Equal(t, "src", info.GetName())
	assert.Equal(t, "bk-1", info.GetId())
	assert.True(t, HasL0(info))
	assert.Empty(t, findSeg(info, 200).GetDeltalogs())

	// L0 gone: no collection-level L0Segments and no IsL0 partition segments.
	assert.Nil(t, out.GetCollectionBackups()[0].GetL0Segments())
	for _, p := range out.GetCollectionBackups()[0].GetPartitionBackups() {
		for _, s := range p.GetSegmentBackups() {
			assert.False(t, s.GetIsL0())
		}
	}

	// The washed backup must be complete: the source data segment's INSERT
	// binlog must physically exist under dstDir at the reconstructed key, so
	// restore can reconstruct import paths. This guards against forgetting to
	// copy the source data objects into the destination.
	dstInsertBlob, err := storage.Read(ctx, cli, insertKey(dstDir, findSeg(out, 200), 0, 1))
	assert.NoError(t, err)
	assert.NotEmpty(t, dstInsertBlob)

	// The L0 segment's delta objects were copied under dstDir but dropL0 removed
	// the segment from the meta; those orphaned objects must be cleaned up so no
	// wasted delta_log objects are left behind for the dropped L0 segment.
	l0Seg := &backuppb.SegmentBackupInfo{SegmentId: 100, CollectionId: 1, PartitionId: 10}
	_, err = storage.Read(ctx, cli, deltaKey(dstDir, l0Seg, 1))
	assert.Error(t, err)

	// Data segment 200 now has a deltalog; read it back and verify it deletes pk=2.
	seg := findSeg(out, 200)
	require.NotNil(t, seg)
	require.NotEmpty(t, seg.GetDeltalogs())
	require.NotEmpty(t, seg.GetDeltalogs()[0].GetBinlogs())
	blob, err := storage.Read(ctx, cli, seg.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
	require.NoError(t, err)
	// Fold deltalogs are always written in v1 envelope format (Milvus import reads
	// deltalogs with the v1 reader regardless of segment storage version).
	entries, err := ReadDeltalog(blob, KindV1, PKInt64)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, int64(2), entries[0].PK.Int)
	assert.Equal(t, uint64(50), entries[0].Ts)
}

func TestPlanCollectionL0Channels(t *testing.T) {
	for _, tc := range []struct {
		name, target, l0 string
		folds            int64
	}{
		{"Matching", "a", "a", 1},
		{"Different", "a", "b", 0},
		{"MissingTarget", "", "b", 1},
		{"MissingL0", "a", "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
			require.NoError(t, err)
			src, dst := t.TempDir(), t.TempDir()
			info := buildSyntheticV2Backup(ctx, t, cli, src)
			coll := info.CollectionBackups[0]
			part := coll.PartitionBackups[0]
			data, l0 := part.SegmentBackups[0], part.SegmentBackups[1]
			data.VChannel, l0.VChannel = tc.target, tc.l0
			part.SegmentBackups = []*backuppb.SegmentBackupInfo{data}
			l0.PartitionId = -1
			coll.L0Segments = []*backuppb.SegmentBackupInfo{l0}

			// Only PK 2 belongs to the target, even when channel pruning is unavailable.
			hit := DeleteEntry{PK: PrimaryKey{Type: PKInt64, Int: 2}, Ts: 50}
			miss := DeleteEntry{PK: PrimaryKey{Type: PKInt64, Int: 99}, Ts: 60}
			blob, err := WriteDeltalog([]DeleteEntry{hit, miss}, KindV2, PKInt64)
			require.NoError(t, err)
			require.NoError(t, storage.Write(ctx, cli, deltaKey(src, l0, 1), blob))
			tree, err := task.NewTree(Plan(PlanArgs{OutputName: "dst", Cli: cli, SrcDir: src, DstDir: dst, Info: info}))
			require.NoError(t, err)
			require.NoError(t, tree.Run(ctx))
			meter := tree.Snapshot().Children[1].Meter
			assert.Equal(t, tc.folds, meter.Total)
			assert.Equal(t, tc.folds, meter.Done)
			out, err := meta.Read(ctx, cli, dst)
			require.NoError(t, err)
			assert.False(t, HasL0(out))
			logs := findSeg(out, 200).GetDeltalogs()
			require.Len(t, logs, int(tc.folds))
			if tc.folds == 0 {
				return
			}
			blob, err = storage.Read(ctx, cli, logs[0].GetBinlogs()[0].GetLogPath())
			require.NoError(t, err)
			entries, err := ReadDeltalog(blob, KindV1, PKInt64)
			require.NoError(t, err)
			assert.Equal(t, []DeleteEntry{hit}, entries)
		})
	}
}

func TestPlanClearDstRemovesStaleObjects(t *testing.T) {
	ctx := context.Background()
	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	dstDir := filepath.Join(tmp, "dst")
	info := buildSyntheticV2Backup(ctx, t, cli, srcDir)
	require.NoError(t, meta.Write(ctx, cli, srcDir, info))

	// A leftover object from a previous run sits in the destination.
	require.NoError(t, storage.Write(ctx, cli, filepath.Join(dstDir, "leftover"), []byte("stale")))

	tree, err := task.NewTree(Plan(PlanArgs{
		OutputName: "dst",
		Cli:        cli,
		SrcDir:     srcDir,
		DstDir:     dstDir,
		Info:       info,
		ClearDst:   true,
	}))
	require.NoError(t, err)
	require.NoError(t, tree.Run(ctx))

	snap := tree.Snapshot()
	assert.Equal(t, task.StateSucceeded, snap.State)
	require.Len(t, snap.Children, 5)
	assert.Equal(t, "clear-dst", snap.Children[0].Name)

	out, err := meta.Read(ctx, cli, dstDir)
	require.NoError(t, err)
	require.Len(t, out.GetCollectionBackups(), 1)
	assert.Nil(t, out.GetCollectionBackups()[0].GetL0Segments())
	// The stale object was removed by clear-dst.
	_, err = storage.Read(ctx, cli, filepath.Join(dstDir, "leftover"))
	assert.Error(t, err)
}

func TestPlanDescribesNodes(t *testing.T) {
	info := &backuppb.BackupInfo{
		Name: "src",
		CollectionBackups: []*backuppb.CollectionBackupInfo{{
			CollectionId: 1,
			L0Segments:   []*backuppb.SegmentBackupInfo{{SegmentId: 100, VChannel: "vch0"}},
			PartitionBackups: []*backuppb.PartitionBackupInfo{{
				PartitionId: 10,
				SegmentBackups: []*backuppb.SegmentBackupInfo{
					{SegmentId: 200, VChannel: "vch0"},
					{SegmentId: 201, VChannel: "vch0"},
					{SegmentId: 101, VChannel: "vch0", IsL0: true},
				},
			}},
		}},
	}

	s3Cli := storagetest.NewMockClient(t)
	s3Cli.EXPECT().Config().Return(storage.Config{
		Provider: cfg.ProviderS3,
		Bucket:   "my-bucket",
	}).Maybe()

	t.Run("IncludesClearDstWhenRequested", func(t *testing.T) {
		tree, err := task.NewTree(Plan(PlanArgs{
			BackupName: "src",
			OutputName: "dst",
			Cli:        s3Cli,
			SrcDir:     "root/src/",
			DstDir:     "root/dst/",
			Info:       info,
			ClearDst:   true,
		}))
		require.NoError(t, err)

		snap := tree.Snapshot()
		assert.Equal(t, "l0-compact", snap.Name)
		assert.Equal(t, task.KindSerial, snap.Kind)
		assert.Equal(t, "backup=src, output=dst", snap.Desc)
		require.Len(t, snap.Children, 5)
		assert.Equal(t, "clear-dst", snap.Children[0].Name)
		assert.Equal(t, "prefix=s3://my-bucket/root/dst/", snap.Children[0].Desc)
		assert.Equal(t, "copy-binlogs", snap.Children[1].Name)
		assert.Equal(t, "src=s3://my-bucket/root/src/binlogs/, dst=s3://my-bucket/root/dst/binlogs/, concurrency=10", snap.Children[1].Desc)
		assert.Equal(t, "fold-l0", snap.Children[2].Name)
		assert.Equal(t, "l0_segments=2, target_segments=2", snap.Children[2].Desc)
		assert.Equal(t, "cleanup-l0-orphans", snap.Children[3].Name)
		assert.Equal(t, "l0_segments=2", snap.Children[3].Desc)
		assert.Equal(t, "write-meta", snap.Children[4].Name)
		assert.Equal(t, "dst=s3://my-bucket/root/dst/meta/", snap.Children[4].Desc)
	})

	t.Run("OmitsClearDstAndBackupNameWhenEmpty", func(t *testing.T) {
		tree, err := task.NewTree(Plan(PlanArgs{
			OutputName: "dst",
			SrcDir:     "root/src/",
			DstDir:     "root/dst/",
		}))
		require.NoError(t, err)

		snap := tree.Snapshot()
		assert.Equal(t, "l0-compact", snap.Name)
		assert.Equal(t, "output=dst", snap.Desc)
		require.Len(t, snap.Children, 4)
		assert.Equal(t, "src=root/src/binlogs/, dst=root/dst/binlogs/, concurrency=10", snap.Children[0].Desc)
		assert.Equal(t, "l0_segments=0, target_segments=0", snap.Children[1].Desc)
		assert.Equal(t, "l0_segments=0", snap.Children[2].Desc)
		assert.Equal(t, "dst=root/dst/meta/", snap.Children[3].Desc)
	})
}

// buildSyntheticV2Backup writes insert + delta blobs to storage using only the
// exported codec funcs (v2-storage format, PK field id 0) and returns the meta
// tree pointing at them. Data segment 200 holds pks {1,2,3}; a partition-level
// L0 segment 100 deletes pk=2 at ts=50.
func buildSyntheticV2Backup(ctx context.Context, t *testing.T, cli storage.Client, srcDir string) *backuppb.BackupInfo {
	t.Helper()

	dataSeg := &backuppb.SegmentBackupInfo{
		SegmentId:    200,
		CollectionId: 1,
		PartitionId:  10,
		// Real v2 data segments carry GroupId == SegmentId (see backup's groupID),
		// so the reconstructed insert/delta keys include the group element. A
		// group-less seg (GroupId == 0) would instead omit it (old-writer layout).
		GroupId:        200,
		VChannel:       "vch0",
		StorageVersion: 2,
		IsL0:           false,
		// LogPath is the ORIGINAL milvus source path (bogus here), NOT the backup
		// key — reads must reconstruct from backupDir, so a bogus LogPath proves
		// reconstruction is used and guards against reading via LogPath.
		Binlogs: []*backuppb.FieldBinlog{{
			FieldID: 0,
			Binlogs: []*backuppb.Binlog{{LogId: 1, LogPath: "milvus-src/insert_log/does-not-exist"}},
		}},
	}
	l0Seg := &backuppb.SegmentBackupInfo{
		SegmentId:      100,
		CollectionId:   1,
		PartitionId:    10,
		VChannel:       "vch0",
		StorageVersion: 2,
		IsL0:           true,
		Deltalogs: []*backuppb.FieldBinlog{{
			FieldID: 0,
			Binlogs: []*backuppb.Binlog{{LogId: 1, LogPath: "milvus-src/delta_log/does-not-exist"}},
		}},
	}

	// Write the blobs at the reconstructed backup keys (where fold/restore look).
	insertBlob, err := WriteParquetPKTs(
		[]PrimaryKey{{Int: 1}, {Int: 2}, {Int: 3}},
		[]uint64{0, 0, 0}, PKInt64)
	require.NoError(t, err)
	require.NoError(t, storage.Write(ctx, cli, insertKey(srcDir, dataSeg, 0, 1), insertBlob))

	// L0 deltalog blob: deletes pk=2 at ts=50.
	deltaBlob, err := WriteDeltalog(
		[]DeleteEntry{{PK: PrimaryKey{Type: PKInt64, Int: 2}, Ts: 50}},
		KindV2, PKInt64)
	require.NoError(t, err)
	require.NoError(t, storage.Write(ctx, cli, deltaKey(srcDir, l0Seg, 1), deltaBlob))

	return &backuppb.BackupInfo{
		Id:   "bk-1",
		Name: "src",
		CollectionBackups: []*backuppb.CollectionBackupInfo{{
			CollectionId: 1,
			Schema: &backuppb.CollectionSchema{
				Fields: []*backuppb.FieldSchema{
					{FieldID: 0, Name: "pk", IsPrimaryKey: true, DataType: backuppb.DataType_Int64},
				},
			},
			PartitionBackups: []*backuppb.PartitionBackupInfo{{
				CollectionId:   1,
				PartitionId:    10,
				SegmentBackups: []*backuppb.SegmentBackupInfo{dataSeg, l0Seg},
			}},
		}},
	}
}

func findSeg(info *backuppb.BackupInfo, id int64) *backuppb.SegmentBackupInfo {
	for _, coll := range info.GetCollectionBackups() {
		for _, part := range coll.GetPartitionBackups() {
			for _, seg := range part.GetSegmentBackups() {
				if seg.GetSegmentId() == id {
					return seg
				}
			}
		}
	}
	return nil
}
