package main

import (
	stdcmp "cmp"
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	mvccpb "go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"
)

// mockKV returns pre-configured responses keyed by prefix match.
// Prefix queries return entries in reverse key order so tests deterministically
// exercise ID sorting in loadCollectionDetail.
type mockKV struct {
	data map[string][]*mvccpb.KeyValue
}

func newMockKV() *mockKV {
	return &mockKV{data: make(map[string][]*mvccpb.KeyValue)}
}

func (m *mockKV) put(key string, msg proto.Message) {
	val, _ := proto.Marshal(msg)
	m.data[key] = append(m.data[key], &mvccpb.KeyValue{Key: []byte(key), Value: val})
}

func (m *mockKV) Get(_ context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	op := clientv3.OpGet(key, opts...)
	var kvs []*mvccpb.KeyValue
	if op.IsOptsWithPrefix() {
		for k, vs := range m.data {
			if strings.HasPrefix(k, key) {
				kvs = append(kvs, vs...)
			}
		}
		slices.SortFunc(kvs, func(a, b *mvccpb.KeyValue) int {
			return stdcmp.Compare(string(b.Key), string(a.Key))
		})
	} else {
		kvs = m.data[key]
	}
	return &clientv3.GetResponse{Kvs: kvs}, nil
}

// setupTestEtcd populates a mockKV with a full collection's metadata.
// Inline fields and etcd keys are intentionally unsorted so loadCollectionDetail
// must sort them by ID.
func setupTestEtcd() (*mockKV, *reader) {
	kv := newMockKV()

	kv.put("test-root/meta/root-coord/database/db-info/1", &etcdpb.DatabaseInfo{
		Id: 1, Name: "default", State: etcdpb.DatabaseState_DatabaseCreated,
	})

	kv.put("test-root/meta/root-coord/database/collection-info/1/100", &etcdpb.CollectionInfo{
		ID: 100, DbId: 1, ShardsNum: 2,
		Schema: &schemapb.CollectionSchema{
			Name: "test_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 2, Name: "vec", DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})

	kv.put("test-root/meta/root-coord/fields/100/2", &schemapb.FieldSchema{
		FieldID: 2, Name: "vec", DataType: schemapb.DataType_FloatVector,
		State: schemapb.FieldState_FieldCreated,
	})
	kv.put("test-root/meta/root-coord/fields/100/1", &schemapb.FieldSchema{
		FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64,
		IsPrimaryKey: true, State: schemapb.FieldState_FieldCreated,
	})

	kv.put("test-root/meta/root-coord/partitions/100/11", &etcdpb.PartitionInfo{
		PartitionID: 11, PartitionName: "part_a",
		State: etcdpb.PartitionState_PartitionCreated, CollectionId: 100,
	})
	kv.put("test-root/meta/root-coord/partitions/100/10", &etcdpb.PartitionInfo{
		PartitionID: 10, PartitionName: "_default",
		State: etcdpb.PartitionState_PartitionCreated, CollectionId: 100,
	})

	kv.put("test-root/meta/field-index/100/1", &indexpb.FieldIndex{
		IndexInfo: &indexpb.IndexInfo{
			CollectionID: 100, FieldID: 2, IndexID: 1, IndexName: "idx_vec",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: "index_type", Value: "IVF_FLAT"}, {Key: "nlist", Value: "128"},
			},
			State: commonpb.IndexState_Finished,
		},
	})

	kv.put("test-root/meta/root-coord/functions/100/1", &schemapb.FunctionSchema{
		Id: 1, Name: "bm25", Type: schemapb.FunctionType_BM25,
		InputFieldIds: []int64{3}, InputFieldNames: []string{"text"},
		OutputFieldIds: []int64{4}, OutputFieldNames: []string{"sparse"},
	})

	return kv, &reader{cli: kv, rootPath: "test-root"}
}

func TestBuildFieldDump(t *testing.T) {
	t.Run("ArrayWithElementType", func(t *testing.T) {
		fd := buildFieldDump(&schemapb.FieldSchema{
			FieldID: 102, Name: "tags",
			DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
		})
		assert.Equal(t, "VarChar", fd.ElementType)
	})

	t.Run("WithDefaultValue", func(t *testing.T) {
		fd := buildFieldDump(&schemapb.FieldSchema{
			FieldID: 106, Name: "status", DataType: schemapb.DataType_Int64,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 0}},
		})
		assert.NotEmpty(t, fd.DefaultValue)
	})
}

func TestMergeFields(t *testing.T) {
	t.Run("UpdateState", func(t *testing.T) {
		d := &CollectionDump{Fields: []FieldDump{{FieldID: 1, Name: "pk", State: ""}}}
		mergeFields(d, []*schemapb.FieldSchema{{FieldID: 1, State: schemapb.FieldState_FieldCreated}})
		require.Len(t, d.Fields, 1)
		assert.Equal(t, "FieldCreated", d.Fields[0].State)
	})

	t.Run("AddNewField", func(t *testing.T) {
		d := &CollectionDump{Fields: []FieldDump{{FieldID: 1, Name: "pk"}}}
		mergeFields(d, []*schemapb.FieldSchema{{FieldID: 2, Name: "vec", DataType: schemapb.DataType_FloatVector}})
		require.Len(t, d.Fields, 2)
		assert.Equal(t, "vec", d.Fields[1].Name)
	})

	t.Run("EmptyBoth", func(t *testing.T) {
		d := &CollectionDump{}
		mergeFields(d, nil)
		assert.Empty(t, d.Fields)
	})
}

func TestListDatabases(t *testing.T) {
	t.Run("Found", func(t *testing.T) {
		_, r := setupTestEtcd()
		dbs, err := r.listDatabases(context.Background())
		require.NoError(t, err)
		require.Len(t, dbs, 1)
		assert.Equal(t, "default", dbs[0].GetName())
	})

	t.Run("FallbackDefault", func(t *testing.T) {
		r := &reader{cli: newMockKV(), rootPath: "empty"}
		dbs, err := r.listDatabases(context.Background())
		require.NoError(t, err)
		require.Len(t, dbs, 1)
		assert.Equal(t, int64(0), dbs[0].GetId())
		assert.Equal(t, "default", dbs[0].GetName())
	})
}

func TestListCollections(t *testing.T) {
	t.Run("V25Path", func(t *testing.T) {
		_, r := setupTestEtcd()
		colls, err := r.listCollections(context.Background(), 1)
		require.NoError(t, err)
		require.Len(t, colls, 1)
		assert.Equal(t, "test_coll", colls[0].GetSchema().GetName())
	})

	t.Run("LegacyFallback", func(t *testing.T) {
		kv := newMockKV()
		kv.put("r/meta/root-coord/collection/100", &etcdpb.CollectionInfo{
			ID: 100, Schema: &schemapb.CollectionSchema{Name: "legacy_coll"},
		})
		r := &reader{cli: kv, rootPath: "r"}
		colls, err := r.listCollections(context.Background(), 0)
		require.NoError(t, err)
		require.Len(t, colls, 1)
		assert.Equal(t, "legacy_coll", colls[0].GetSchema().GetName())
	})

	t.Run("NoFallbackForNonZeroDB", func(t *testing.T) {
		r := &reader{cli: newMockKV(), rootPath: "empty"}
		colls, err := r.listCollections(context.Background(), 99)
		require.NoError(t, err)
		assert.Empty(t, colls)
	})
}

func TestLoadCollectionDetail(t *testing.T) {
	_, r := setupTestEtcd()
	coll := &etcdpb.CollectionInfo{
		ID: 100, DbId: 1, ShardsNum: 2,
		Schema: &schemapb.CollectionSchema{
			Name: "test_coll",
			// Intentionally unsorted to verify loadCollectionDetail sorts by ID.
			Fields: []*schemapb.FieldSchema{
				{FieldID: 2, Name: "vec", DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	}

	dump, err := r.loadCollectionDetail(context.Background(), coll)
	require.NoError(t, err)
	assert.Equal(t, int64(100), dump.ID)
	assert.Equal(t, "test_coll", dump.Name)
	assert.Equal(t, int32(2), dump.ShardsNum)

	require.Len(t, dump.Fields, 2)
	assert.Equal(t, int64(1), dump.Fields[0].FieldID)
	assert.Equal(t, "FieldCreated", dump.Fields[0].State)
	assert.Equal(t, int64(2), dump.Fields[1].FieldID)
	assert.Equal(t, map[string]string{"dim": "128"}, dump.Fields[1].TypeParams)

	require.Len(t, dump.Partitions, 2)
	assert.Equal(t, int64(10), dump.Partitions[0].PartitionID)
	assert.Equal(t, int64(11), dump.Partitions[1].PartitionID)

	require.Len(t, dump.Indexes, 1)
	assert.Equal(t, "idx_vec", dump.Indexes[0].IndexName)
	assert.Equal(t, "IVF_FLAT", dump.Indexes[0].IndexParams["index_type"])

	require.Len(t, dump.Functions, 1)
	assert.Equal(t, "bm25", dump.Functions[0].Name)
	assert.Equal(t, []int64{3}, dump.Functions[0].InputFieldIDs)
}

func TestFindCollection(t *testing.T) {
	_, r := setupTestEtcd()

	multiKV := newMockKV()
	multiKV.put("r/meta/root-coord/database/db-info/1", &etcdpb.DatabaseInfo{Id: 1, Name: "db1", State: etcdpb.DatabaseState_DatabaseCreated})
	multiKV.put("r/meta/root-coord/database/db-info/2", &etcdpb.DatabaseInfo{Id: 2, Name: "db2", State: etcdpb.DatabaseState_DatabaseCreated})
	multiKV.put("r/meta/root-coord/database/collection-info/1/100", &etcdpb.CollectionInfo{
		ID: 100, DbId: 1, Schema: &schemapb.CollectionSchema{Name: "dup"},
	})
	multiKV.put("r/meta/root-coord/database/collection-info/2/200", &etcdpb.CollectionInfo{
		ID: 200, DbId: 2, Schema: &schemapb.CollectionSchema{Name: "dup"},
	})
	multiR := &reader{cli: multiKV, rootPath: "r"}

	t.Run("Found", func(t *testing.T) {
		dump, err := r.findCollection(context.Background(), "", "test_coll")
		require.NoError(t, err)
		assert.Equal(t, int64(100), dump.ID)
	})

	t.Run("NotFound", func(t *testing.T) {
		_, err := r.findCollection(context.Background(), "", "nonexistent")
		assert.ErrorContains(t, err, "not found")
	})

	t.Run("FilterByDBNoMatch", func(t *testing.T) {
		_, err := r.findCollection(context.Background(), "other_db", "test_coll")
		assert.ErrorContains(t, err, "not found")
	})

	t.Run("FilterByDBMatch", func(t *testing.T) {
		dump, err := r.findCollection(context.Background(), "default", "test_coll")
		require.NoError(t, err)
		assert.Equal(t, "test_coll", dump.Name)
	})

	t.Run("MultipleDBsAmbiguous", func(t *testing.T) {
		_, err := multiR.findCollection(context.Background(), "", "dup")
		assert.ErrorContains(t, err, "multiple databases")
	})

	t.Run("MultipleDBsResolved", func(t *testing.T) {
		dump, err := multiR.findCollection(context.Background(), "db2", "dup")
		require.NoError(t, err)
		assert.Equal(t, int64(200), dump.ID)
	})
}
