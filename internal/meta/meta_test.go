package meta

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
)

func TestLevelToTree(t *testing.T) {
	level := &levelBackupInfo{
		backupInfo: &backuppb.BackupInfo{Id: "backup1"},
		collectionInfo: &backuppb.CollectionLevelBackupInfo{Infos: []*backuppb.CollectionBackupInfo{
			{CollectionId: 1},
			{CollectionId: 2},
		}},
		partitionInfo: &backuppb.PartitionLevelBackupInfo{Infos: []*backuppb.PartitionBackupInfo{
			{CollectionId: 1, PartitionId: 1},
			{CollectionId: 1, PartitionId: 2},
			{CollectionId: 2, PartitionId: 1},
			{CollectionId: 2, PartitionId: 2},
		}},
		segmentInfo: &backuppb.SegmentLevelBackupInfo{Infos: []*backuppb.SegmentBackupInfo{
			{CollectionId: 1, PartitionId: 1, SegmentId: 1, Size: 10},
			{CollectionId: 1, PartitionId: 1, SegmentId: 2, Size: 20},
			{CollectionId: 1, PartitionId: 2, SegmentId: 3, Size: 30},
			{CollectionId: 1, PartitionId: 2, SegmentId: 4, Size: 40},
			{CollectionId: 2, PartitionId: 1, SegmentId: 5, Size: 50},
			{CollectionId: 2, PartitionId: 1, SegmentId: 6, Size: 60},
			{CollectionId: 2, PartitionId: 2, SegmentId: 7, Size: 70},
			{CollectionId: 2, PartitionId: 2, SegmentId: 8, Size: 80},
		}},
	}

	backupInfo := levelToTree(level)
	assert.Equal(t, "backup1", backupInfo.GetId())
	assert.Equal(t, int64(360), backupInfo.GetSize())
	require.Len(t, backupInfo.GetCollectionBackups(), 2)

	wantCollSizes := []int64{100, 260}
	wantPartSizes := [][]int64{{30, 70}, {110, 150}}
	for i, coll := range backupInfo.GetCollectionBackups() {
		assert.Equal(t, wantCollSizes[i], coll.GetSize())
		require.Len(t, coll.GetPartitionBackups(), 2)
		for j, part := range coll.GetPartitionBackups() {
			assert.Equal(t, wantPartSizes[i][j], part.GetSize())
			assert.Len(t, part.GetSegmentBackups(), 2)
		}
	}
}

func TestWriteReadRoundTrip(t *testing.T) {
	ctx := context.Background()
	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	backupDir := filepath.Join(t.TempDir(), "mybackup")

	exist, err := Exist(ctx, cli, backupDir)
	require.NoError(t, err)
	assert.False(t, exist)

	info := &backuppb.BackupInfo{
		Id:   "bk-1",
		Name: "mybackup",
		Size: 360,
		CollectionBackups: []*backuppb.CollectionBackupInfo{
			{
				CollectionId: 1,
				Size:         100,
				PartitionBackups: []*backuppb.PartitionBackupInfo{
					{
						CollectionId: 1, PartitionId: 11, Size: 30,
						SegmentBackups: []*backuppb.SegmentBackupInfo{
							{SegmentId: 101, CollectionId: 1, PartitionId: 11, Size: 10},
							{SegmentId: 102, CollectionId: 1, PartitionId: 11, Size: 20},
						},
					},
					{
						CollectionId: 1, PartitionId: 12, Size: 70,
						SegmentBackups: []*backuppb.SegmentBackupInfo{
							{SegmentId: 103, CollectionId: 1, PartitionId: 12, Size: 30},
							{SegmentId: 104, CollectionId: 1, PartitionId: 12, Size: 40},
						},
					},
				},
			},
			{
				CollectionId: 2,
				Size:         260,
				PartitionBackups: []*backuppb.PartitionBackupInfo{
					{
						CollectionId: 2, PartitionId: 21, Size: 110,
						SegmentBackups: []*backuppb.SegmentBackupInfo{
							{SegmentId: 201, CollectionId: 2, PartitionId: 21, Size: 50},
							{SegmentId: 202, CollectionId: 2, PartitionId: 21, Size: 60},
						},
					},
					{
						CollectionId: 2, PartitionId: 22, Size: 150,
						SegmentBackups: []*backuppb.SegmentBackupInfo{
							{SegmentId: 203, CollectionId: 2, PartitionId: 22, Size: 70},
							{SegmentId: 204, CollectionId: 2, PartitionId: 22, Size: 80},
						},
					},
				},
			},
		},
	}
	require.NoError(t, Write(ctx, cli, backupDir, info))

	exist, err = Exist(ctx, cli, backupDir)
	require.NoError(t, err)
	assert.True(t, exist)

	assertTree := func(t *testing.T, got *backuppb.BackupInfo) {
		t.Helper()
		assert.Equal(t, "bk-1", got.GetId())
		assert.Equal(t, int64(360), got.GetSize())
		require.Len(t, got.GetCollectionBackups(), 2)
		wantCollSizes := []int64{100, 260}
		wantPartSizes := [][]int64{{30, 70}, {110, 150}}
		for i, coll := range got.GetCollectionBackups() {
			assert.Equal(t, wantCollSizes[i], coll.GetSize())
			require.Len(t, coll.GetPartitionBackups(), 2)
			for j, part := range coll.GetPartitionBackups() {
				assert.Equal(t, wantPartSizes[i][j], part.GetSize())
				assert.Len(t, part.GetSegmentBackups(), 2)
			}
		}
	}

	got, err := Read(ctx, cli, backupDir)
	require.NoError(t, err)
	assertTree(t, got)

	// Remove full_meta -> Read must reassemble from leveled files and roll up sizes.
	require.NoError(t, cli.DeleteObject(ctx, mpath.MetaKey(backupDir, mpath.FullMeta)))
	got2, err := Read(ctx, cli, backupDir)
	require.NoError(t, err)
	assertTree(t, got2)
}

func TestWriteSnapshotFormat(t *testing.T) {
	ctx := context.Background()
	cli, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	backupDir := filepath.Join(t.TempDir(), "mybackup")

	info := &backuppb.BackupInfo{
		Id: "bk-1", Name: "mybackup", Format: FormatSnapshot,
		CollectionBackups: []*backuppb.CollectionBackupInfo{{
			CollectionId: 1, CollectionName: "coll",
			SnapshotBackup: &backuppb.SnapshotBackupInfo{
				MetadataPath: "snapshots/1/metadata/2.json",
				TotalFiles:   3,
				TotalBytes:   4096,
			},
		}},
	}
	require.NoError(t, Write(ctx, cli, backupDir, info))

	t.Run("StopsAfterCollectionMeta", func(t *testing.T) {
		for _, metaType := range []mpath.MetaType{mpath.FullMeta, mpath.BackupMeta, mpath.CollectionMeta} {
			exist, err := storage.Exist(ctx, cli, mpath.MetaKey(backupDir, metaType))
			require.NoError(t, err)
			assert.True(t, exist, metaType)
		}

		// The partition and segment files are asserted absent rather than left
		// unchecked. They would hold empty lists, and writing them would give this
		// backup a second read path through levelToTree, which derives a collection's
		// size by summing segments and would report zero for this format.
		for _, metaType := range []mpath.MetaType{mpath.PartitionMeta, mpath.SegmentMeta} {
			exist, err := storage.Exist(ctx, cli, mpath.MetaKey(backupDir, metaType))
			require.NoError(t, err)
			assert.False(t, exist, metaType)
		}
	})

	// backup_meta.json is what marks a directory as holding a backup, in either format.
	t.Run("Exist", func(t *testing.T) {
		exist, err := Exist(ctx, cli, backupDir)
		require.NoError(t, err)
		assert.True(t, exist)
	})

	// The top-level view carries the format too, so a reader that only fetches
	// backup_meta.json still knows what it is looking at.
	t.Run("BackupMetaCarriesTheFormat", func(t *testing.T) {
		byts, err := storage.Read(ctx, cli, mpath.MetaKey(backupDir, mpath.BackupMeta))
		require.NoError(t, err)

		var got backuppb.BackupInfo
		require.NoError(t, json.Unmarshal(byts, &got))
		assert.Equal(t, FormatSnapshot, got.GetFormat())
		assert.Empty(t, got.GetCollectionBackups())
	})

	t.Run("RoundTrip", func(t *testing.T) {
		got, err := Read(ctx, cli, backupDir)
		require.NoError(t, err)
		assert.Equal(t, FormatSnapshot, got.GetFormat())
		require.Len(t, got.GetCollectionBackups(), 1)

		snapshot := got.GetCollectionBackups()[0].GetSnapshotBackup()
		require.NotNil(t, snapshot)
		assert.Equal(t, "snapshots/1/metadata/2.json", snapshot.GetMetadataPath())
		assert.EqualValues(t, 3, snapshot.GetTotalFiles())
		assert.EqualValues(t, 4096, snapshot.GetTotalBytes())
	})

	// format is a string so that the stored file says what it is without the .proto
	// to decode it — this meta is json, and an enum would land here as a bare integer.
	t.Run("FormatIsReadableInTheStoredJSON", func(t *testing.T) {
		byts, err := storage.Read(ctx, cli, mpath.MetaKey(backupDir, mpath.FullMeta))
		require.NoError(t, err)
		assert.Contains(t, string(byts), `"format":"snapshot"`)
	})
}
