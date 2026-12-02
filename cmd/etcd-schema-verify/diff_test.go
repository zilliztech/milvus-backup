package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDiffCollections(t *testing.T) {
	base := func() *CollectionDump {
		return &CollectionDump{
			ID: 100, DBID: 1, Name: "coll", Description: "old", State: "CollectionCreated",
			ShardsNum: 2, ConsistencyLevel: "Strong",
			Properties: map[string]string{"ttl": "3600"},
			Fields: []FieldDump{
				{FieldID: 1, Name: "pk", DataType: "Int64", IsPrimaryKey: true},
				{FieldID: 2, Name: "vec", DataType: "FloatVector", TypeParams: map[string]string{"dim": "128"}},
			},
			Partitions: []PartitionDump{{PartitionID: 10, PartitionName: "_default", State: "PartitionCreated"}},
			Indexes:    []IndexDump{{IndexID: 1, IndexName: "idx_vec", FieldID: 2, State: "Finished"}},
			Functions:  []FunctionDump{{ID: 1, Name: "bm25", Type: "BM25", InputFieldNames: []string{"text"}}},
		}
	}

	t.Run("Aligned", func(t *testing.T) {
		assert.Empty(t, diffCollections(base(), base()))
	})

	t.Run("CollectionLevelDiffs", func(t *testing.T) {
		dst := base()
		dst.ID, dst.DBID, dst.Description = 101, 2, "new"
		dst.ShardsNum, dst.ConsistencyLevel = 4, "Bounded"
		dst.Properties = map[string]string{"ttl": "7200"}

		dm := toDiffMap(diffCollections(base(), dst))
		assert.Equal(t, Diff{Path: "id", Src: "100", Dst: "101"}, dm["id"])
		assert.Equal(t, Diff{Path: "db_id", Src: "1", Dst: "2"}, dm["db_id"])
		assert.Equal(t, Diff{Path: "description", Src: "old", Dst: "new"}, dm["description"])
		assert.Equal(t, Diff{Path: "shards_num", Src: "2", Dst: "4"}, dm["shards_num"])
		assert.Equal(t, Diff{Path: "consistency_level", Src: "Strong", Dst: "Bounded"}, dm["consistency_level"])
		assert.Equal(t, Diff{Path: "properties.ttl", Src: "3600", Dst: "7200"}, dm["properties.ttl"])
	})
}

func assertDiffPaths(t *testing.T, diffs []Diff, wantPaths []string, wantSrc, wantDst string) {
	t.Helper()
	dm := toDiffMap(diffs)
	require.Len(t, diffs, len(wantPaths))
	for _, p := range wantPaths {
		assert.Contains(t, dm, p)
	}
	if wantSrc != "" {
		assert.Equal(t, wantSrc, diffs[0].Src)
		assert.Equal(t, wantDst, diffs[0].Dst)
	}
}

func TestDiffFields(t *testing.T) {
	tests := []struct {
		name             string
		src, dst         []FieldDump
		wantPaths        []string
		wantSrc, wantDst string
	}{
		{"MissingSrc", nil, []FieldDump{{FieldID: 1, Name: "pk"}}, []string{"fields[id=1,name=pk]"}, "<missing>", "pk"},
		{"MissingDst", []FieldDump{{FieldID: 1, Name: "pk"}}, nil, []string{"fields[id=1,name=pk]"}, "pk", "<missing>"},
		{
			name: "AllAttributesDiff",
			src: []FieldDump{{
				FieldID: 1, Name: "f", Description: "old", DataType: "FloatVector", ElementType: "Int64",
				TypeParams: map[string]string{"dim": "128"}, IndexParams: map[string]string{"a": "1"},
				IsPrimaryKey: true, AutoID: true, State: "FieldCreated", DefaultValue: "0",
			}},
			dst: []FieldDump{{
				FieldID: 1, Name: "f", Description: "new", DataType: "Float16Vector", ElementType: "VarChar",
				TypeParams: map[string]string{"dim": "256"}, IndexParams: map[string]string{"a": "2"},
				IsPartitionKey: true, IsClusteringKey: true, IsFunctionOutput: true, Nullable: true,
				State: "FieldDropping", DefaultValue: "1",
			}},
			wantPaths: []string{
				"fields[id=1,name=f].description", "fields[id=1,name=f].data_type", "fields[id=1,name=f].element_type",
				"fields[id=1,name=f].type_params.dim", "fields[id=1,name=f].index_params.a",
				"fields[id=1,name=f].is_primary_key", "fields[id=1,name=f].auto_id",
				"fields[id=1,name=f].is_partition_key", "fields[id=1,name=f].is_clustering_key",
				"fields[id=1,name=f].is_function_output", "fields[id=1,name=f].nullable",
				"fields[id=1,name=f].default_value", "fields[id=1,name=f].state",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var diffs []Diff
			diffFields(&diffs, tt.src, tt.dst)
			assertDiffPaths(t, diffs, tt.wantPaths, tt.wantSrc, tt.wantDst)
		})
	}
}

func TestDiffPartitions(t *testing.T) {
	tests := []struct {
		name             string
		src, dst         []PartitionDump
		wantPaths        []string
		wantSrc, wantDst string
	}{
		{"MissingSrc", nil, []PartitionDump{{PartitionID: 1, PartitionName: "p1"}}, []string{"partitions[id=1,name=p1]"}, "<missing>", "p1"},
		{"MissingDst", []PartitionDump{{PartitionID: 2, PartitionName: "part_a", State: "PartitionCreated"}}, nil, []string{"partitions[id=2,name=part_a]"}, "part_a", "<missing>"},
		{
			"NameAndStateDiff",
			[]PartitionDump{{PartitionID: 1, PartitionName: "p1", State: "PartitionCreated"}},
			[]PartitionDump{{PartitionID: 1, PartitionName: "p2", State: "PartitionDropping"}},
			[]string{"partitions[id=1,name=p1].partition_name", "partitions[id=1,name=p1].state"}, "", "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var diffs []Diff
			diffPartitions(&diffs, tt.src, tt.dst)
			assertDiffPaths(t, diffs, tt.wantPaths, tt.wantSrc, tt.wantDst)
		})
	}
}

func TestDiffIndexes(t *testing.T) {
	tests := []struct {
		name             string
		src, dst         []IndexDump
		wantPaths        []string
		wantSrc, wantDst string
	}{
		{"MissingSrc", nil, []IndexDump{{IndexID: 1, IndexName: "idx"}}, []string{"indexes[id=1,name=idx]"}, "<missing>", "idx"},
		{"MissingDst", []IndexDump{{IndexID: 1, IndexName: "idx"}}, nil, []string{"indexes[id=1,name=idx]"}, "idx", "<missing>"},
		{
			name: "AllFieldsDiff",
			src: []IndexDump{{IndexID: 1, IndexName: "a", FieldID: 2, State: "Finished",
				IndexParams: map[string]string{"nlist": "128"}, TypeParams: map[string]string{"t": "1"}, UserIndexParams: map[string]string{"u": "1"}}},
			dst: []IndexDump{{IndexID: 1, IndexName: "b", FieldID: 3, State: "InProgress", IsAutoIndex: true, Deleted: true,
				IndexParams: map[string]string{"nlist": "256"}, TypeParams: map[string]string{"t": "2"}, UserIndexParams: map[string]string{"u": "2"}}},
			wantPaths: []string{
				"indexes[id=1,name=a].index_name", "indexes[id=1,name=a].field_id", "indexes[id=1,name=a].state",
				"indexes[id=1,name=a].is_auto_index", "indexes[id=1,name=a].deleted",
				"indexes[id=1,name=a].index_params.nlist", "indexes[id=1,name=a].type_params.t", "indexes[id=1,name=a].user_index_params.u",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var diffs []Diff
			diffIndexes(&diffs, tt.src, tt.dst)
			assertDiffPaths(t, diffs, tt.wantPaths, tt.wantSrc, tt.wantDst)
		})
	}
}

func TestDiffFunctions(t *testing.T) {
	tests := []struct {
		name             string
		src, dst         []FunctionDump
		wantPaths        []string
		wantSrc, wantDst string
	}{
		{"MissingSrc", nil, []FunctionDump{{ID: 1, Name: "fn"}}, []string{"functions[id=1,name=fn]"}, "<missing>", "fn"},
		{"MissingDst", []FunctionDump{{ID: 1, Name: "fn"}}, nil, []string{"functions[id=1,name=fn]"}, "fn", "<missing>"},
		{
			name: "AllFieldsDiff",
			src: []FunctionDump{{ID: 1, Name: "fn", Description: "a", Type: "BM25",
				InputFieldIDs: []int64{3}, InputFieldNames: []string{"text"},
				OutputFieldIDs: []int64{4}, OutputFieldNames: []string{"sparse"}, Params: map[string]string{"k": "v1"}}},
			dst: []FunctionDump{{ID: 1, Name: "fn2", Description: "b", Type: "Embed",
				InputFieldIDs: []int64{5}, InputFieldNames: []string{"doc"},
				OutputFieldIDs: []int64{6}, OutputFieldNames: []string{"dense"}, Params: map[string]string{"k": "v2"}}},
			wantPaths: []string{
				"functions[id=1,name=fn].name", "functions[id=1,name=fn].description", "functions[id=1,name=fn].type",
				"functions[id=1,name=fn].input_field_ids", "functions[id=1,name=fn].input_field_names",
				"functions[id=1,name=fn].output_field_ids", "functions[id=1,name=fn].output_field_names",
				"functions[id=1,name=fn].params.k",
			},
		},
		// ["a,b"] and ["a", "b"] must not be conflated as equal.
		{
			"CommaInFieldNameNotConflated",
			[]FunctionDump{{ID: 1, Name: "fn", InputFieldNames: []string{"a,b"}}},
			[]FunctionDump{{ID: 1, Name: "fn", InputFieldNames: []string{"a", "b"}}},
			[]string{"functions[id=1,name=fn].input_field_names"}, "", "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var diffs []Diff
			diffFunctions(&diffs, tt.src, tt.dst)
			assertDiffPaths(t, diffs, tt.wantPaths, tt.wantSrc, tt.wantDst)
		})
	}
}

func TestDiffMap(t *testing.T) {
	tests := []struct {
		name     string
		src, dst map[string]string
		want     []Diff
	}{
		{"BothNil", nil, nil, nil},
		{"Equal", map[string]string{"k": "v"}, map[string]string{"k": "v"}, nil},
		{"SrcOnly", map[string]string{"a": "1"}, nil, []Diff{{Path: "p.a", Src: "1", Dst: "<missing>"}}},
		{"DstOnly", nil, map[string]string{"a": "1"}, []Diff{{Path: "p.a", Src: "<missing>", Dst: "1"}}},
		{"ValueDiff", map[string]string{"k": "v1"}, map[string]string{"k": "v2"}, []Diff{{Path: "p.k", Src: "v1", Dst: "v2"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var diffs []Diff
			diffMap(&diffs, "p", tt.src, tt.dst)
			assert.Equal(t, tt.want, diffs)
		})
	}
}

func toDiffMap(diffs []Diff) map[string]Diff {
	m := make(map[string]Diff, len(diffs))
	for _, d := range diffs {
		m[d.Path] = d
	}
	return m
}
