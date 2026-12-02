package l0compact

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPKTypeFromDataType(t *testing.T) {
	got, err := PKTypeFromDataType(5)
	assert.NoError(t, err)
	assert.Equal(t, PKInt64, got)

	got, err = PKTypeFromDataType(21)
	assert.NoError(t, err)
	assert.Equal(t, PKVarChar, got)

	_, err = PKTypeFromDataType(101)
	assert.Error(t, err, "want error for non-pk type")
}

// buildSingleInt64Parquet builds a bare single-column Int64 parquet blob,
// mirroring a v1 insert binlog payload (column 0 = the field's values).
func buildSingleInt64Parquet(t *testing.T, vals []int64) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "0", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	mem := memory.DefaultAllocator
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	fb := b.Field(0).(*array.Int64Builder)
	for _, v := range vals {
		fb.Append(v)
	}
	rec := b.NewRecord()
	defer rec.Release()
	blob, err := writeRecord(schema, rec)
	require.NoError(t, err)
	return blob
}

// buildTaggedParquetInt64 builds a parquet blob with one Int64 column per
// entry in cols, ordered by field id, each tagged with PARQUET:field_id.
func buildTaggedParquetInt64(t *testing.T, cols map[int64][]int64) []byte {
	t.Helper()

	fieldIDs := slices.Sorted(maps.Keys(cols))
	fields := make([]arrow.Field, len(fieldIDs))
	for i, fid := range fieldIDs {
		fields[i] = arrow.Field{
			Name:     fmt.Sprint(fid),
			Type:     arrow.PrimitiveTypes.Int64,
			Metadata: fieldIDMeta(fid),
		}
	}
	schema := arrow.NewSchema(fields, nil)

	mem := memory.DefaultAllocator
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	for i, fid := range fieldIDs {
		fb := b.Field(i).(*array.Int64Builder)
		for _, v := range cols[fid] {
			fb.Append(v)
		}
	}
	rec := b.NewRecord()
	defer rec.Release()

	blob, err := writeRecord(schema, rec)
	require.NoError(t, err)
	return blob
}

func TestReadInsertPKV1(t *testing.T) {
	// v1 insert: envelope (Insert event, PayloadDataType=Int64) wrapping a single Int64 column parquet.
	payload := buildSingleInt64Parquet(t, []int64{11, 22})
	blob, err := BuildV1Envelope(eventInsert, 5, 100, map[string]any{}, payload)
	require.NoError(t, err)
	pks, err := ReadInsertPK([][]byte{blob}, KindV1, 100, PKInt64)
	require.NoError(t, err)
	assert.Equal(t, []PrimaryKey{{Type: PKInt64, Int: 11}, {Type: PKInt64, Int: 22}}, pks)
}

func TestReadInsertPKV2ByFieldID(t *testing.T) {
	// v2/v3: two group parquets; PK field id 100 lives alongside system col 1 in the second group.
	g0 := buildTaggedParquetInt64(t, map[int64][]int64{0: {10, 20}}) // system col, no pk
	g1 := buildTaggedParquetInt64(t, map[int64][]int64{1: {1, 1, 1}, 100: {5, 6, 7}})
	pks, err := ReadInsertPK([][]byte{g0, g1}, KindV2, 100, PKInt64)
	require.NoError(t, err)
	assert.Equal(t, []PrimaryKey{
		{Type: PKInt64, Int: 5},
		{Type: PKInt64, Int: 6},
		{Type: PKInt64, Int: 7},
	}, pks)

	_, err = ReadInsertPK([][]byte{g0, g1}, KindV2, 999, PKInt64)
	assert.Error(t, err)
}
