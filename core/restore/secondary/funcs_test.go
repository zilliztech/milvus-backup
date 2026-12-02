package secondary

import (
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
)

func TestCheckDynamicField(t *testing.T) {
	t.Run("DynamicDisabled", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "coll",
			EnableDynamicField: false,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk"},
			},
		}
		assert.NoError(t, checkDynamicField(schema))
	})

	t.Run("DynamicEnabledAndPresent", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "coll",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk"},
				{FieldID: 101, Name: "$meta", IsDynamic: true},
			},
		}
		assert.NoError(t, checkDynamicField(schema))
	})

	t.Run("DynamicEnabledButMissing", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "coll",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk"},
			},
		}
		err := checkDynamicField(schema)
		require.Error(t, err)
		assert.ErrorContains(t, err, `"coll"`)
	})
}

func TestCheckIndexExtra(t *testing.T) {
	withExtra := func(name string) *backuppb.IndexInfo {
		return &backuppb.IndexInfo{
			FieldName:   "vec",
			IndexName:   name,
			FieldId:     101,
			IndexParams: []*backuppb.KeyValuePair{{Key: "index_type", Value: "IVF_FLAT"}},
		}
	}
	withoutExtra := func(name string) *backuppb.IndexInfo {
		return &backuppb.IndexInfo{FieldName: "vec", IndexName: name}
	}
	newBackup := func(indexes ...*backuppb.IndexInfo) *backuppb.BackupInfo {
		return &backuppb.BackupInfo{
			Name: "bak1",
			CollectionBackups: []*backuppb.CollectionBackupInfo{
				{DbName: "default", CollectionName: "coll1", IndexInfos: indexes},
			},
		}
	}

	t.Run("EveryIndexHasExtra", func(t *testing.T) {
		assert.NoError(t, checkIndexExtra(newBackup(withExtra("idx1"), withExtra("idx2"))))
	})

	t.Run("NoIndexHasExtra", func(t *testing.T) {
		err := checkIndexExtra(newBackup(withoutExtra("idx1"), withoutExtra("idx2")))
		require.Error(t, err)
		assert.ErrorContains(t, err, `"bak1"`)
		assert.ErrorContains(t, err, "default.coll1/idx1")
		assert.ErrorContains(t, err, "default.coll1/idx2")
		assert.ErrorContains(t, err, "--backup_index_extra")
	})

	t.Run("IndexParamsMissingCountsAsNoExtra", func(t *testing.T) {
		index := withExtra("idx1")
		index.IndexParams = nil
		err := checkIndexExtra(newBackup(index))
		require.Error(t, err)
		assert.ErrorContains(t, err, "default.coll1/idx1")
	})

	t.Run("NoIndexAtAll", func(t *testing.T) {
		assert.NoError(t, checkIndexExtra(newBackup()))
	})

	t.Run("NoCollection", func(t *testing.T) {
		assert.NoError(t, checkIndexExtra(&backuppb.BackupInfo{Name: "bak1"}))
	})

	t.Run("PartiallyPopulatedNamesBothSides", func(t *testing.T) {
		backup := &backuppb.BackupInfo{
			Name: "bak1",
			CollectionBackups: []*backuppb.CollectionBackupInfo{
				{DbName: "default", CollectionName: "coll1", IndexInfos: []*backuppb.IndexInfo{withExtra("good_idx")}},
				{DbName: "db2", CollectionName: "coll2", IndexInfos: []*backuppb.IndexInfo{withoutExtra("bad_idx")}},
			},
		}
		err := checkIndexExtra(backup)
		require.Error(t, err)
		assert.ErrorContains(t, err, `"bak1"`)
		assert.ErrorContains(t, err, "default.coll1/good_idx")
		assert.ErrorContains(t, err, "db2.coll2/bad_idx")
		assert.ErrorContains(t, err, "inconsistent")
		assert.ErrorContains(t, err, "--backup_index_extra")
	})
}
