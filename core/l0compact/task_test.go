package l0compact

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/l0compact"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
)

func TestExecuteFoldsAndDropsL0(t *testing.T) {
	ctx := context.Background()
	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	dstDir := filepath.Join(tmp, "dst")

	info := buildSyntheticV2Backup(ctx, t, cli, srcDir)
	require.NoError(t, meta.Write(ctx, cli, srcDir, info))

	task := NewTask(cli, srcDir, dstDir)
	require.NoError(t, task.Execute(ctx))

	out, err := meta.Read(ctx, cli, dstDir)
	require.NoError(t, err)
	require.Len(t, out.GetCollectionBackups(), 1)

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
	dstInsertBlob, err := storage.Read(ctx, cli, insertKey(dstDir, findSeg(info, 200), 0, 1))
	assert.NoError(t, err)
	assert.NotEmpty(t, dstInsertBlob)

	// The L0 segment's delta objects were copied under dstDir but dropL0 removed
	// the segment from the meta; those orphaned objects must be cleaned up so no
	// wasted delta_log objects are left behind for the dropped L0 segment.
	_, err = storage.Read(ctx, cli, deltaKey(dstDir, findSeg(info, 100), 1))
	assert.Error(t, err)

	// data segment 200 now has a deltalog; read it back and verify it deletes pk=2.
	seg := findSeg(out, 200)
	require.NotNil(t, seg)
	require.NotEmpty(t, seg.GetDeltalogs())
	require.NotEmpty(t, seg.GetDeltalogs()[0].GetBinlogs())
	blob, err := storage.Read(ctx, cli, seg.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
	require.NoError(t, err)
	// fold deltalogs are always written in v1 envelope format (Milvus import reads
	// deltalogs with the v1 reader regardless of segment storage version).
	entries, err := l0compact.ReadDeltalog(blob, l0compact.KindV1, l0compact.PKInt64)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, int64(2), entries[0].PK.Int)
	assert.Equal(t, uint64(50), entries[0].Ts)
}

func TestExecuteForceClearsDestination(t *testing.T) {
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

	// Without --force, a non-empty destination is rejected.
	assert.Error(t, NewTask(cli, srcDir, dstDir).Execute(ctx))

	// With --force, the destination is cleared and the run succeeds.
	require.NoError(t, NewTask(cli, srcDir, dstDir, WithForce(true)).Execute(ctx))
	out, err := meta.Read(ctx, cli, dstDir)
	require.NoError(t, err)
	require.Len(t, out.GetCollectionBackups(), 1)
	assert.Nil(t, out.GetCollectionBackups()[0].GetL0Segments())
	// The stale object was removed by the force clear.
	_, err = storage.Read(ctx, cli, filepath.Join(dstDir, "leftover"))
	assert.Error(t, err)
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
	insertBlob, err := l0compact.WriteParquetPKTs(
		[]l0compact.PrimaryKey{{Int: 1}, {Int: 2}, {Int: 3}},
		[]uint64{0, 0, 0}, l0compact.PKInt64)
	require.NoError(t, err)
	require.NoError(t, storage.Write(ctx, cli, insertKey(srcDir, dataSeg, 0, 1), insertBlob))

	// L0 deltalog blob: deletes pk=2 at ts=50.
	deltaBlob, err := l0compact.WriteDeltalog(
		[]l0compact.DeleteEntry{{PK: l0compact.PrimaryKey{Type: l0compact.PKInt64, Int: 2}, Ts: 50}},
		l0compact.KindV2, l0compact.PKInt64)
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
