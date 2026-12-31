package backup

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/meta"
)

func TestBuildMeta(t *testing.T) {
	// backup_meta.json is the top-level view, and a reader that fetches only it still has
	// to be able to tell which format the backup is in.
	t.Run("BackupMetaCarriesFormat", func(t *testing.T) {
		builder := newTestMetaBuilder(t)
		builder.setFormat(meta.FormatSnapshot)

		byts, err := builder.buildBackupMeta()
		require.NoError(t, err)

		var got backuppb.BackupInfo
		require.NoError(t, json.Unmarshal(byts, &got))
		assert.Equal(t, meta.FormatSnapshot, got.GetFormat())
	})

	t.Run("CollectionMetaStripsSegments", func(t *testing.T) {
		builder := newTestMetaBuilder(t)

		data, err := builder.buildCollectionMeta()
		require.NoError(t, err)

		var result backuppb.CollectionLevelBackupInfo
		require.NoError(t, json.Unmarshal(data, &result))

		require.Len(t, result.Infos, 1)
		coll := result.Infos[0]
		assert.Equal(t, int64(1), coll.GetCollectionId())
		assert.Equal(t, "coll1", coll.GetCollectionName())
		// Partitions are kept but without nested segments
		assert.Len(t, coll.GetPartitionBackups(), 2)
		for _, part := range coll.GetPartitionBackups() {
			assert.Empty(t, part.GetSegmentBackups())
		}
		// L0 segments must be stripped
		assert.Empty(t, coll.GetL0Segments())
	})

	t.Run("PartitionMetaStripsSegments", func(t *testing.T) {
		builder := newTestMetaBuilder(t)

		data, err := builder.buildPartitionMeta()
		require.NoError(t, err)

		var result backuppb.PartitionLevelBackupInfo
		require.NoError(t, json.Unmarshal(data, &result))

		assert.Len(t, result.Infos, 2)
		for _, part := range result.Infos {
			assert.Equal(t, int64(1), part.GetCollectionId())
			// Must not contain nested segments
			assert.Empty(t, part.GetSegmentBackups())
		}
	})

	t.Run("SegmentMetaContainsAllSegments", func(t *testing.T) {
		builder := newTestMetaBuilder(t)

		data, err := builder.buildSegmentMeta()
		require.NoError(t, err)

		var result backuppb.SegmentLevelBackupInfo
		require.NoError(t, json.Unmarshal(data, &result))

		// 2 regular segments (L0 segments are stored at collection level, not partition level)
		assert.Len(t, result.Infos, 2)
		ids := make([]int64, 0, len(result.Infos))
		for _, seg := range result.Infos {
			ids = append(ids, seg.GetSegmentId())
			assert.NotEmpty(t, seg.GetBinlogs())
		}
		assert.ElementsMatch(t, []int64{100, 101}, ids)
	})

	t.Run("SequentialBuildDoesNotCorruptData", func(t *testing.T) {
		builder := newTestMetaBuilder(t)

		// Simulate production call order: collection → partition → segment → full
		_, err := builder.buildCollectionMeta()
		require.NoError(t, err)
		_, err = builder.buildPartitionMeta()
		require.NoError(t, err)
		_, err = builder.buildSegmentMeta()
		require.NoError(t, err)

		data, err := builder.buildFullMeta()
		require.NoError(t, err)

		var result backuppb.BackupInfo
		require.NoError(t, json.Unmarshal(data, &result))

		require.Len(t, result.GetCollectionBackups(), 1)
		coll := result.GetCollectionBackups()[0]
		assert.Len(t, coll.GetPartitionBackups(), 2)
		require.Len(t, coll.GetL0Segments(), 1)
		assert.Equal(t, int64(200), coll.GetL0Segments()[0].GetSegmentId())

		var totalSegs int
		for _, part := range coll.GetPartitionBackups() {
			totalSegs += len(part.GetSegmentBackups())
		}
		assert.Equal(t, 2, totalSegs)
	})
}
