package backup

import (
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/meta"
)

func newTestMetaBuilder(t *testing.T) *metaBuilder {
	builder := newMetaBuilder("task1", "backup1")

	collRef := collref.New("db1", "coll1")
	coll := &backuppb.CollectionBackupInfo{
		CollectionId:   1,
		DbName:         "db1",
		CollectionName: "coll1",
		PartitionBackups: []*backuppb.PartitionBackupInfo{
			{PartitionId: 10, PartitionName: "part1", CollectionId: 1},
			{PartitionId: 11, PartitionName: "part2", CollectionId: 1},
		},
	}
	require.NoError(t, builder.addCollection(collRef, coll))

	segments := []*backuppb.SegmentBackupInfo{
		{
			SegmentId:    100,
			CollectionId: 1,
			PartitionId:  10,
			NumOfRows:    1000,
			Size:         4096,
			Binlogs: []*backuppb.FieldBinlog{
				{FieldID: 1, Binlogs: []*backuppb.Binlog{{LogId: 1001, LogPath: "data/1/10/100/1/1001"}}},
			},
		},
		{
			SegmentId:    101,
			CollectionId: 1,
			PartitionId:  11,
			NumOfRows:    2000,
			Size:         8192,
			Binlogs: []*backuppb.FieldBinlog{
				{FieldID: 1, Binlogs: []*backuppb.Binlog{{LogId: 1002, LogPath: "data/1/11/101/1/1002"}}},
			},
		},
	}
	l0Segments := []*backuppb.SegmentBackupInfo{
		{
			SegmentId:    200,
			CollectionId: 1,
			PartitionId:  _allPartitionID,
			IsL0:         true,
			NumOfRows:    500,
			Size:         2048,
			Deltalogs: []*backuppb.FieldBinlog{
				{FieldID: 0, Binlogs: []*backuppb.Binlog{{LogId: 2001, LogPath: "delta/1/200/2001"}}},
			},
		},
	}
	builder.addSegments(append(segments, l0Segments...))

	return builder
}

func TestAddSegments(t *testing.T) {
	t.Run("BeforeCollectionAreDrained", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")

		// The data side of a collection can land before its schema side:
		// the segments wait in the pendings, and addCollection claims them
		// as it registers the collection.
		builder.addSegments([]*backuppb.SegmentBackupInfo{
			{SegmentId: 100, CollectionId: 1, PartitionId: 10, Size: 4096},
		})

		collRef := collref.New("db1", "coll1")
		require.NoError(t, builder.addCollection(collRef, &backuppb.CollectionBackupInfo{
			CollectionId: 1, DbName: "db1", CollectionName: "coll1",
			PartitionBackups: []*backuppb.PartitionBackupInfo{{PartitionId: 10, CollectionId: 1}},
		}))

		require.Len(t, builder.data.GetCollectionBackups(), 1)
		coll := builder.data.GetCollectionBackups()[0]
		assert.EqualValues(t, 4096, coll.GetSize())
		assert.EqualValues(t, 4096, builder.data.GetSize())
		require.Len(t, coll.GetPartitionBackups(), 1)
		require.Len(t, coll.GetPartitionBackups()[0].GetSegmentBackups(), 1)
		assert.Equal(t, int64(100), coll.GetPartitionBackups()[0].GetSegmentBackups()[0].GetSegmentId())

		_, err := builder.buildSegmentMeta()
		assert.NoError(t, err)
	})

	t.Run("UnclaimedFailsTheBuild", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		builder.addSegments([]*backuppb.SegmentBackupInfo{
			{SegmentId: 100, CollectionId: 999, PartitionId: 10, Size: 4096},
		})

		// Segments no collection ever claims mean a DDL failed while the job
		// went on; the build refuses instead of silently dropping them.
		_, err := builder.buildSegmentMeta()
		assert.ErrorContains(t, err, "never claimed")
	})
}

func TestAddPOS(t *testing.T) {
	t.Run("BeforeCollectionIsDrained", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")

		// The serial plan's flush can record the POS before the collection's
		// DDL lands; addCollection applies it on arrival.
		collRef := collref.New("db1", "coll1")
		builder.addPOS(collRef, map[string]string{"ch1": "cp1"}, 100, 200)

		require.NoError(t, builder.addCollection(collRef, &backuppb.CollectionBackupInfo{
			CollectionId: 1, DbName: "db1", CollectionName: "coll1",
		}))

		require.Len(t, builder.data.GetCollectionBackups(), 1)
		coll := builder.data.GetCollectionBackups()[0]
		assert.Equal(t, map[string]string{"ch1": "cp1"}, coll.GetChannelCheckpoints())
		assert.EqualValues(t, 100, coll.GetBackupTimestamp())
		assert.EqualValues(t, 200, coll.GetBackupPhysicalTimestamp())
	})
}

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

func TestAddDynamicFields(t *testing.T) {
	t.Run("InjectsDynamicFieldFromEtcd", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")

		collRef := collref.New("db1", "coll1")
		coll := &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbName:         "db1",
			CollectionName: "coll1",
			Schema: &backuppb.CollectionSchema{
				Name:               "coll1",
				EnableDynamicField: true,
				Fields: []*backuppb.FieldSchema{
					{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: backuppb.DataType_Int64},
					{FieldID: 101, Name: "vec", DataType: backuppb.DataType_FloatVector},
				},
			},
		}
		require.NoError(t, builder.addCollection(collRef, coll))

		defaultValue := &schemapb.ValueField{Data: &schemapb.ValueField_BytesData{BytesData: []byte("{}")}}
		dynField := &schemapb.FieldSchema{
			FieldID:      102,
			Name:         "$meta",
			DataType:     schemapb.DataType_JSON,
			IsDynamic:    true,
			Nullable:     true,
			DefaultValue: defaultValue,
			Description:  "dynamic schema",
		}
		require.NoError(t, builder.addDynamicFields(map[int64]*schemapb.FieldSchema{1: dynField}))

		fields := builder.collectionBackups[1].GetSchema().GetFields()
		require.Len(t, fields, 3)
		dyn := fields[2]
		assert.Equal(t, int64(102), dyn.GetFieldID())
		assert.Equal(t, "$meta", dyn.GetName())
		assert.True(t, dyn.GetIsDynamic())
		assert.True(t, dyn.GetNullable())
		assert.Equal(t, backuppb.DataType_JSON, dyn.GetDataType())

		// Default value round-trips through base64+proto.
		bytes, err := base64.StdEncoding.DecodeString(dyn.GetDefaultValueBase64())
		require.NoError(t, err)
		var got schemapb.ValueField
		require.NoError(t, proto.Unmarshal(bytes, &got))
		assert.Equal(t, []byte("{}"), got.GetBytesData())
	})

	t.Run("SkipsCollectionWithoutDynamicField", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		collRef := collref.New("db1", "coll1")
		coll := &backuppb.CollectionBackupInfo{
			CollectionId: 1,
			Schema: &backuppb.CollectionSchema{
				EnableDynamicField: false,
				Fields:             []*backuppb.FieldSchema{{FieldID: 100, Name: "pk"}},
			},
		}
		require.NoError(t, builder.addCollection(collRef, coll))

		dynField := &schemapb.FieldSchema{FieldID: 101, Name: "$meta", IsDynamic: true}
		require.NoError(t, builder.addDynamicFields(map[int64]*schemapb.FieldSchema{1: dynField}))

		// Schema must be untouched when EnableDynamicField is false.
		assert.Len(t, builder.collectionBackups[1].GetSchema().GetFields(), 1)
	})

	t.Run("ErrorsOnMissingEntryForCollection", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		collRef := collref.New("db1", "coll1")
		coll := &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			CollectionName: "coll1",
			Schema: &backuppb.CollectionSchema{
				EnableDynamicField: true,
				Fields:             []*backuppb.FieldSchema{{FieldID: 100, Name: "pk"}},
			},
		}
		require.NoError(t, builder.addCollection(collRef, coll))

		// etcd has no record for collection 1.
		err := builder.addDynamicFields(map[int64]*schemapb.FieldSchema{2: {FieldID: 101, IsDynamic: true}})
		assert.ErrorContains(t, err, `"coll1"`)
		// Schema must remain untouched on error.
		assert.Len(t, builder.collectionBackups[1].GetSchema().GetFields(), 1)
	})
}

func newIndexExtraTestBuilder(t *testing.T) *metaBuilder {
	builder := newMetaBuilder("task1", "backup1")
	collRef := collref.New("db1", "coll1")
	require.NoError(t, builder.addCollection(collRef, &backuppb.CollectionBackupInfo{
		CollectionId:   1,
		DbName:         "db1",
		CollectionName: "coll1",
		IndexInfos:     []*backuppb.IndexInfo{{IndexId: 100, FieldName: "vec", IndexName: "vec_idx"}},
	}))

	return builder
}

func TestAddIndexExtraInfo(t *testing.T) {
	t.Run("MergesExtraAttributes", func(t *testing.T) {
		builder := newIndexExtraTestBuilder(t)

		indexes := []*indexpb.FieldIndex{
			{
				IndexInfo:  &indexpb.IndexInfo{CollectionID: 1, IndexID: 100, FieldID: 7, IsAutoIndex: true, MinIndexVersion: 1, MaxIndexVersion: 2},
				CreateTime: 42,
			},
		}
		require.NoError(t, builder.addIndexExtraInfo(indexes))

		infos := builder.collectionBackups[1].GetIndexInfos()
		require.Len(t, infos, 1)
		got := infos[0]
		assert.Equal(t, int64(7), got.GetFieldId())
		assert.Equal(t, uint64(42), got.GetCreateTime())
		assert.True(t, got.GetIsAutoIndex())
		assert.Equal(t, int32(1), got.GetMinIndexVersion())
		assert.Equal(t, int32(2), got.GetMaxIndexVersion())
	})

	t.Run("EtcdOnlySupplementsFieldsSnapshotCannotProvide", func(t *testing.T) {
		builder := newIndexExtraTestBuilder(t)
		require.NoError(t, builder.addSnapshot(collref.New("db1", "coll1"), &backuppb.SnapshotBackupInfo{}, 456, nil, []*indexpb.IndexInfo{{
			CollectionID:    1,
			IndexID:         100,
			FieldID:         7,
			TypeParams:      []*commonpb.KeyValuePair{{Key: "source", Value: "snapshot"}},
			IndexParams:     []*commonpb.KeyValuePair{{Key: "source", Value: "snapshot"}},
			UserIndexParams: []*commonpb.KeyValuePair{{Key: "source", Value: "snapshot"}},
			IsAutoIndex:     false,
		}}))

		err := builder.addIndexExtraInfo([]*indexpb.FieldIndex{{
			IndexInfo: &indexpb.IndexInfo{
				CollectionID:    1,
				IndexID:         100,
				FieldID:         70,
				TypeParams:      []*commonpb.KeyValuePair{{Key: "source", Value: "etcd"}},
				IndexParams:     []*commonpb.KeyValuePair{{Key: "source", Value: "etcd"}},
				UserIndexParams: []*commonpb.KeyValuePair{{Key: "source", Value: "etcd"}},
				IsAutoIndex:     true,
				MinIndexVersion: 1,
				MaxIndexVersion: 2,
			},
			CreateTime: 42,
		}})
		require.NoError(t, err)

		infos := builder.collectionBackups[1].GetIndexInfos()
		require.Len(t, infos, 1)
		got := infos[0]
		assert.Equal(t, int64(7), got.GetFieldId())
		require.Len(t, got.GetTypeParams(), 1)
		require.Len(t, got.GetIndexParams(), 1)
		require.Len(t, got.GetUserIndexParams(), 1)
		assert.Equal(t, "snapshot", got.GetTypeParams()[0].GetValue())
		assert.Equal(t, "snapshot", got.GetIndexParams()[0].GetValue())
		assert.Equal(t, "snapshot", got.GetUserIndexParams()[0].GetValue())
		assert.False(t, got.GetIsAutoIndex())
		assert.Equal(t, uint64(42), got.GetCreateTime())
		assert.Equal(t, int32(1), got.GetMinIndexVersion())
		assert.Equal(t, int32(2), got.GetMaxIndexVersion())
		assert.Equal(t, "vec", got.GetFieldName())
	})

	t.Run("UnknownCollectionID", func(t *testing.T) {
		builder := newIndexExtraTestBuilder(t)

		indexes := []*indexpb.FieldIndex{
			{IndexInfo: &indexpb.IndexInfo{CollectionID: 999, IndexID: 100}},
		}
		err := builder.addIndexExtraInfo(indexes)
		assert.ErrorContains(t, err, "collection 999 not in backup")
	})

	t.Run("IndexNotInBackupInfos", func(t *testing.T) {
		builder := newIndexExtraTestBuilder(t)

		indexes := []*indexpb.FieldIndex{
			{IndexInfo: &indexpb.IndexInfo{CollectionID: 1, IndexID: 300}},
		}
		err := builder.addIndexExtraInfo(indexes)
		assert.ErrorContains(t, err, "not in backup index infos")
	})
}

func TestAddSnapshot(t *testing.T) {
	collRef := collref.New("db1", "coll1")
	snapshot := &backuppb.SnapshotBackupInfo{
		MetadataPath: "snapshots/1/metadata/2.json",
		TotalFiles:   3,
		TotalBytes:   4096,
	}
	// The DDL half reads the schema through DescribeCollection, which hides the
	// dynamic field; the bundle's schema is the internal one and carries it.
	bundleSchema := &schemapb.CollectionSchema{
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
			{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true, Nullable: true},
		},
	}
	newDynColl := func() *backuppb.CollectionBackupInfo {
		return &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbName:         "db1",
			CollectionName: "coll1",
			Schema: &backuppb.CollectionSchema{
				EnableDynamicField: true,
				Fields: []*backuppb.FieldSchema{
					{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: backuppb.DataType_Int64},
					{FieldID: 101, Name: "vec", DataType: backuppb.DataType_FloatVector},
				},
			},
		}
	}

	t.Run("RecordsMetadataSizeAndTimestamp", func(t *testing.T) {
		builder := newTestMetaBuilder(t)
		require.NoError(t, builder.addSnapshot(collRef, snapshot, 456, nil, nil))

		require.Len(t, builder.data.GetCollectionBackups(), 1)
		coll := builder.data.GetCollectionBackups()[0]
		assert.Equal(t, "snapshots/1/metadata/2.json", coll.GetSnapshotBackup().GetMetadataPath())
		// In this format the size is what the export job reported, and backup_timestamp is
		// the snapshot's own boundary.
		assert.EqualValues(t, 4096, coll.GetSize())
		assert.EqualValues(t, 456, coll.GetBackupTimestamp())
	})

	t.Run("BeforeCollectionIsDrained", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")

		// The export can finish before the collection's DDL lands; the bundle
		// waits in the pendings and addCollection applies its metadata, dynamic
		// field, and index extras together.
		require.NoError(t, builder.addSnapshot(collRef, snapshot, 789, bundleSchema, []*indexpb.IndexInfo{{
			CollectionID:    1,
			IndexID:         100,
			FieldID:         7,
			TypeParams:      []*commonpb.KeyValuePair{{Key: "source", Value: "snapshot"}},
			IndexParams:     []*commonpb.KeyValuePair{{Key: "source", Value: "snapshot"}},
			UserIndexParams: []*commonpb.KeyValuePair{{Key: "source", Value: "snapshot"}},
		}}))

		collInfo := newDynColl()
		collInfo.IndexInfos = []*backuppb.IndexInfo{{
			IndexId:   100,
			FieldName: "vec",
			IndexName: "vec_idx",
			Params:    map[string]string{"index_type": "HNSW"},
		}}
		require.NoError(t, builder.addCollection(collRef, collInfo))

		require.Len(t, builder.data.GetCollectionBackups(), 1)
		coll := builder.data.GetCollectionBackups()[0]
		assert.Equal(t, "snapshots/1/metadata/2.json", coll.GetSnapshotBackup().GetMetadataPath())
		assert.EqualValues(t, 4096, coll.GetSize())
		assert.EqualValues(t, 789, coll.GetBackupTimestamp())

		fields := coll.GetSchema().GetFields()
		require.Len(t, fields, 3)
		assert.True(t, fields[2].GetIsDynamic())

		infos := coll.GetIndexInfos()
		require.Len(t, infos, 1)
		got := infos[0]
		assert.Equal(t, int64(7), got.GetFieldId())
		require.Len(t, got.GetTypeParams(), 1)
		require.Len(t, got.GetIndexParams(), 1)
		require.Len(t, got.GetUserIndexParams(), 1)
		assert.Equal(t, "snapshot", got.GetTypeParams()[0].GetValue())
		assert.Equal(t, "snapshot", got.GetIndexParams()[0].GetValue())
		assert.Equal(t, "snapshot", got.GetUserIndexParams()[0].GetValue())
		assert.False(t, got.GetIsAutoIndex())
		assert.Equal(t, "vec", got.GetFieldName())
		assert.Equal(t, map[string]string{"index_type": "HNSW"}, got.GetParams())
	})

	t.Run("RecordsTheBundlesDynamicField", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collRef, newDynColl()))

		require.NoError(t, builder.addSnapshot(collRef, snapshot, 456, bundleSchema, nil))

		// Only the dynamic field is taken: the system fields are Milvus's own and
		// the user fields are already there from DescribeCollection.
		require.Len(t, builder.data.GetCollectionBackups(), 1)
		fields := builder.data.GetCollectionBackups()[0].GetSchema().GetFields()
		require.Len(t, fields, 3)
		dyn := fields[2]
		assert.Equal(t, int64(102), dyn.GetFieldID())
		assert.Equal(t, "$meta", dyn.GetName())
		assert.Equal(t, backuppb.DataType_JSON, dyn.GetDataType())
		assert.True(t, dyn.GetIsDynamic())
		assert.True(t, dyn.GetNullable())
	})

	t.Run("FailsABundleWhoseDynamicSchemaCarriesNoMetaField", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collRef, newDynColl()))

		// The bundle schema is catalog truth: enabled means $meta present. A
		// schema without the field would surface as a secondary restore that
		// cannot recreate the collection, so it fails the backup here.
		broken := &schemapb.CollectionSchema{
			EnableDynamicField: true,
			Fields:             []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", IsPrimaryKey: true}},
		}
		err := builder.addSnapshot(collRef, snapshot, 456, broken, nil)

		assert.ErrorContains(t, err, "enables dynamic field but carries no $meta field")
		require.Len(t, builder.data.GetCollectionBackups(), 1)
		assert.Len(t, builder.data.GetCollectionBackups()[0].GetSchema().GetFields(), 2)
	})

	t.Run("BundleWithoutADynamicFieldChangesNothing", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collRef, newDynColl()))

		plain := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk"}}}
		require.NoError(t, builder.addSnapshot(collRef, snapshot, 456, plain, nil))

		require.Len(t, builder.data.GetCollectionBackups(), 1)
		assert.Len(t, builder.data.GetCollectionBackups()[0].GetSchema().GetFields(), 2)
	})

	t.Run("RejectsUnknownIndex", func(t *testing.T) {
		builder := newIndexExtraTestBuilder(t)

		err := builder.addSnapshot(collRef, &backuppb.SnapshotBackupInfo{}, 456, nil, []*indexpb.IndexInfo{{
			CollectionID: 1,
			IndexID:      999,
			FieldID:      7,
		}})

		assert.ErrorContains(t, err, "snapshot index 999 of collection 1 not in backup index infos")
	})

	t.Run("RejectsIndexMissingFromSnapshot", func(t *testing.T) {
		builder := newIndexExtraTestBuilder(t)

		err := builder.addSnapshot(collRef, &backuppb.SnapshotBackupInfo{}, 456, nil, nil)

		assert.ErrorContains(t, err, "index 100 of collection 1 exists in backup index infos but not in snapshot")
	})

	t.Run("PendingOrderRejectsUnknownIndex", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addSnapshot(collRef, &backuppb.SnapshotBackupInfo{}, 456, nil, []*indexpb.IndexInfo{{
			CollectionID: 1,
			IndexID:      999,
			FieldID:      7,
		}}))

		err := builder.addCollection(collRef, &backuppb.CollectionBackupInfo{
			CollectionId: 1,
			IndexInfos:   []*backuppb.IndexInfo{{IndexId: 100}},
		})

		assert.ErrorContains(t, err, "snapshot index 999 of collection 1 not in backup index infos")
	})
}

func TestMetaBuilder_DynamicSchemaCollections(t *testing.T) {
	t.Run("NamesOnlyTheDynamicOnesSorted", func(t *testing.T) {
		b := newMetaBuilder("task", "backup")
		b.data.CollectionBackups = []*backuppb.CollectionBackupInfo{
			{DbName: "db2", CollectionName: "z", Schema: &backuppb.CollectionSchema{EnableDynamicField: true}},
			{DbName: "db1", CollectionName: "plain", Schema: &backuppb.CollectionSchema{}},
			{DbName: "db1", CollectionName: "a", Schema: &backuppb.CollectionSchema{EnableDynamicField: true}},
		}

		assert.Equal(t, []string{"db1.a", "db2.z"}, b.dynamicSchemaCollections())
	})

	t.Run("EmptyWhenNoneHasDynamicSchema", func(t *testing.T) {
		b := newMetaBuilder("task", "backup")
		b.data.CollectionBackups = []*backuppb.CollectionBackupInfo{
			{DbName: "db1", CollectionName: "plain", Schema: &backuppb.CollectionSchema{}},
		}

		assert.Empty(t, b.dynamicSchemaCollections())
	})
}

func TestAddSchemaVersions(t *testing.T) {
	t.Run("BackfillsZeroVersionAndPreservesNonzero", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		require.NoError(t, builder.addCollection(collref.New("db1", "coll_zero"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbId:           1,
			DbName:         "db1",
			CollectionName: "coll_zero",
			Schema:         &backuppb.CollectionSchema{Name: "coll_zero", Version: 0},
		}))
		require.NoError(t, builder.addCollection(collref.New("db1", "coll_set"), &backuppb.CollectionBackupInfo{
			CollectionId:   2,
			DbId:           1,
			DbName:         "db1",
			CollectionName: "coll_set",
			Schema:         &backuppb.CollectionSchema{Name: "coll_set", Version: 5},
		}))

		require.NoError(t, builder.addSchemaVersions(map[int64]int32{
			1: 3,
			2: 9,
		}))

		assert.Equal(t, int32(3), builder.collectionBackups[1].GetSchema().GetVersion())
		assert.Equal(t, int32(5), builder.collectionBackups[2].GetSchema().GetVersion())
	})

	t.Run("UnknownCollectionID", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		err := builder.addSchemaVersions(map[int64]int32{999: 2})
		assert.ErrorContains(t, err, "collection 999 not in backup")
	})
}

func TestMetaBuilder_CollectionsWithoutSchemaVersion(t *testing.T) {
	t.Run("FiltersNonzeroAndResolvesDBIDFromDatabaseBackup", func(t *testing.T) {
		builder := newMetaBuilder("task1", "backup1")
		builder.addDatabase(&backuppb.DatabaseBackupInfo{DbId: 42, DbName: "custom_db"})
		require.NoError(t, builder.addCollection(collref.New("custom_db", "needs_lookup"), &backuppb.CollectionBackupInfo{
			CollectionId:   1,
			DbId:           0,
			DbName:         "custom_db",
			CollectionName: "needs_lookup",
			Schema:         &backuppb.CollectionSchema{Name: "needs_lookup", Version: 0},
		}))
		require.NoError(t, builder.addCollection(collref.New("default", "already_has_version"), &backuppb.CollectionBackupInfo{
			CollectionId:   2,
			DbId:           1,
			DbName:         "default",
			CollectionName: "already_has_version",
			Schema:         &backuppb.CollectionSchema{Name: "already_has_version", Version: 4},
		}))

		got := builder.collectionsWithoutSchemaVersion()
		require.Len(t, got, 1)
		assert.Equal(t, collEtcdRef{dbID: 42, collID: 1, dbName: "custom_db", name: "needs_lookup"}, got[0])
	})
}

func TestAddSnapshot_BackfillsSchemaVersion(t *testing.T) {
	collRef := collref.New("db1", "coll1")
	builder := newMetaBuilder("task1", "backup1")
	require.NoError(t, builder.addCollection(collRef, &backuppb.CollectionBackupInfo{
		CollectionId:   1,
		DbName:         "db1",
		CollectionName: "coll1",
		Schema:         &backuppb.CollectionSchema{Name: "coll1", Version: 0},
	}))

	bundleSchema := &schemapb.CollectionSchema{
		Name:    "coll1",
		Version: 6,
	}
	require.NoError(t, builder.addSnapshot(collRef, &backuppb.SnapshotBackupInfo{}, 456, bundleSchema, nil))
	assert.Equal(t, int32(6), builder.collectionBackups[1].GetSchema().GetVersion())
}
