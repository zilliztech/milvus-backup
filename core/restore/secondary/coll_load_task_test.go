package secondary

import (
	"testing"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/stretchr/testify/assert"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
)

func TestBuildHeaderMatchesIndexesByFieldID(t *testing.T) {
	task := &collLoadTask{collBackup: &backuppb.CollectionBackupInfo{
		Schema: &backuppb.CollectionSchema{Fields: []*backuppb.FieldSchema{
			{FieldID: 100}, {FieldID: 101}, {FieldID: 102},
		}},
		IndexInfos: []*backuppb.IndexInfo{
			{FieldId: 101, IndexId: 9002},
			{FieldId: 100, IndexId: 9001},
		},
	}}

	assert.Equal(t, []*messagespb.LoadFieldConfig{
		{FieldId: 100, IndexId: 9001},
		{FieldId: 101, IndexId: 9002},
		{FieldId: 102, IndexId: 0},
	}, task.buildHeader().LoadFields)
}
