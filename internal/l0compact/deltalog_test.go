package l0compact

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClassifyVersion(t *testing.T) {
	cases := map[int64]StorageKind{0: KindV1, 1: KindV1, 2: KindV2, 3: KindV2}
	for v, want := range cases {
		got, err := ClassifyVersion(v)
		assert.NoError(t, err)
		assert.Equal(t, want, got)
	}

	_, err := ClassifyVersion(4)
	assert.Error(t, err, "want fail-fast on version 4")
}

// Milvus stores nullable in the descriptor extras as a bool, next to string
// entries such as original_size, so the extra map is heterogeneous. See
// NewInsertBinlogWriter in milvus' internal/storage/binlog_writer.go.
func TestEnvelopeNonStringExtras(t *testing.T) {
	payload := []byte("PARQUET-BYTES-STANDIN")
	blob, err := BuildV1Envelope(eventInsert, 5, 100, map[string]any{
		"original_size": "12345",
		"nullable":      true,
	}, payload)
	require.NoError(t, err)

	desc, events, err := parseV1Envelope(blob)
	require.NoError(t, err)
	assert.Equal(t, "12345", desc.Extras["original_size"])
	assert.Equal(t, true, desc.Extras["nullable"])
	require.Len(t, events, 1)
	assert.Equal(t, payload, events[0].Payload)
}

func TestDeltalogV1JSONRoundTrip(t *testing.T) {
	in := []DeleteEntry{{PK: PrimaryKey{Type: PKInt64, Int: 42}, Ts: 100}}
	blob, err := WriteDeltalog(in, KindV1, PKInt64)
	require.NoError(t, err)
	out, err := ReadDeltalog(blob, KindV1, PKInt64)
	require.NoError(t, err)
	assert.Equal(t, in, out)
}

func TestDeltalogV2RoundTripVarChar(t *testing.T) {
	in := []DeleteEntry{{PK: PrimaryKey{Type: PKVarChar, Str: "k1"}, Ts: 7}}
	blob, err := WriteDeltalog(in, KindV2, PKVarChar)
	require.NoError(t, err)
	out, err := ReadDeltalog(blob, KindV2, PKVarChar)
	require.NoError(t, err)
	assert.Equal(t, in, out)
}

// TestDeltalogV1MultiEvent guards the fix for a v1 deltalog file that carries
// more than one delete event (real Milvus can flush multiple events into one
// file). The reader must accumulate deletes from ALL events; before the fix it
// read only events[0] and silently dropped the rest.
func TestDeltalogV1MultiEvent(t *testing.T) {
	// event 1 (via the normal writer): pk=1 @ ts=10
	blob, err := WriteDeltalog([]DeleteEntry{{PK: PrimaryKey{Type: PKInt64, Int: 1}, Ts: 10}}, KindV1, PKInt64)
	require.NoError(t, err)
	// append a second Delete event to the SAME file: pk=2 @ ts=20
	payload2, err := writeParquetStringColumn([]string{`{"pk":2,"ts":20,"pkType":5}`}, 0)
	require.NoError(t, err)
	blob = append(blob, buildDeltaEvent(payload2)...)

	out, err := ReadDeltalog(blob, KindV1, PKInt64)
	require.NoError(t, err)
	require.Len(t, out, 2, "want 2 entries from 2 events") // was 1 before the fix
	seen := map[int64]uint64{out[0].PK.Int: out[0].Ts, out[1].PK.Int: out[1].Ts}
	assert.Equal(t, map[int64]uint64{1: 10, 2: 20}, seen)
}

// buildDeltaEvent encodes one v1 Delete data event: 17B header + 16B fixpart + payload.
func buildDeltaEvent(payload []byte) []byte {
	var buf bytes.Buffer
	eventLen := int32(eventHeaderSize + dataEventFixPartSize + len(payload))
	_ = binary.Write(&buf, endian, eventHeader{TypeCode: eventDelete, EventLength: eventLen})
	_ = binary.Write(&buf, endian, struct{ StartTs, EndTs uint64 }{})
	buf.Write(payload)
	return buf.Bytes()
}

func TestDeltalogV1MultiFieldRead(t *testing.T) {
	// multi-field variant: envelope with version=MULTI_FIELD (alongside a bool extra)
	// wrapping a 2-col parquet.
	payload, err := WriteParquetPKTs(
		[]PrimaryKey{{Type: PKInt64, Int: 9}, {Type: PKInt64, Int: 10}},
		[]uint64{3, 4},
		PKInt64,
	)
	require.NoError(t, err)
	blob, err := BuildV1Envelope(eventDelete, 5 /*Int64*/, 0, map[string]any{
		"version":  "MULTI_FIELD",
		"nullable": false,
	}, payload)
	require.NoError(t, err)
	out, err := ReadDeltalog(blob, KindV1, PKInt64)
	require.NoError(t, err)
	assert.Equal(t, []DeleteEntry{
		{PK: PrimaryKey{Type: PKInt64, Int: 9}, Ts: 3},
		{PK: PrimaryKey{Type: PKInt64, Int: 10}, Ts: 4},
	}, out)
}
