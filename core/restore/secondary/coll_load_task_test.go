package secondary

import (
	"testing"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/stretchr/testify/assert"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
)

func TestCollLoadTask_buildHeader(t *testing.T) {
	task := &collLoadTask{
		dbBackup: &backuppb.DatabaseBackupInfo{DbId: 7},
		collBackup: &backuppb.CollectionBackupInfo{
			CollectionId: 42,
			PartitionBackups: []*backuppb.PartitionBackupInfo{
				{PartitionId: 30},
				{PartitionId: 10},
				{PartitionId: 20},
			},
			Schema: &backuppb.CollectionSchema{
				Fields: []*backuppb.FieldSchema{
					{FieldID: 100},
					{FieldID: 101},
					{FieldID: 102},
				},
			},
			IndexInfos: []*backuppb.IndexInfo{
				{FieldId: 101, IndexId: 9002},
				{FieldId: 100, IndexId: 9001},
			},
		},
	}

	got := task.buildHeader()
	assert.Equal(t, int64(7), got.GetDbId())
	assert.Equal(t, int64(42), got.GetCollectionId())
	assert.Equal(t, []int64{10, 20, 30}, got.GetPartitionIds())
	assert.True(t, got.GetUseLocalReplicaConfig())
	assert.Equal(t, []*messagespb.LoadFieldConfig{
		{FieldId: 100, IndexId: 9001},
		{FieldId: 101, IndexId: 9002},
		{FieldId: 102, IndexId: 0},
	}, got.GetLoadFields())
}
