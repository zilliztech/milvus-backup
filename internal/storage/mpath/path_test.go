package mpath

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var _baseVariants = []struct {
	base   string
	prefix string
}{
	{base: "", prefix: ""},
	{base: "base", prefix: "base/"},
	{base: "base/", prefix: "base/"},
	{base: "base/subdir", prefix: "base/subdir/"},
	{base: "base/subdir/", prefix: "base/subdir/"},
}

func TestRootDir(t *testing.T) {
	for _, bv := range _baseVariants {
		assert.Equal(t, bv.prefix, MilvusRootDir(bv.base), "MilvusRootDir(%q)", bv.base)
		assert.Equal(t, bv.prefix, BackupRootDir(bv.base), "BackupRootDir(%q)", bv.base)
	}
}

func TestMetaKey(t *testing.T) {
	assert.Equal(t, "base/backup/backup1/meta/backup_meta.json", MetaKey("base/backup/backup1", BackupMeta))
}

func TestMetaDir(t *testing.T) {
	assert.Equal(t, "base/backup/backup1/meta/", MetaDir("base/backup/backup1"))
}

func TestJoin(t *testing.T) {
	opts := []Option{CollectionID(1), PartitionID(2), SegmentID(3), FieldID(4), LogID(5)}
	assert.Equal(t, "base/binlogs/insert_log/1/2/3/4/5", Join("base/binlogs/insert_log", opts...))
}

func TestLogDirs(t *testing.T) {
	tests := []struct {
		name   string
		fn     func(base string) string
		suffix string
	}{
		{
			name:   "BackupInsertLogWithoutGroupID",
			fn:     func(base string) string { return BackupInsertLogDir(base, CollectionID(1), PartitionID(2)) },
			suffix: "binlogs/insert_log/1/2/",
		},
		{
			name:   "BackupInsertLogWithGroupID",
			fn:     func(base string) string { return BackupInsertLogDir(base, CollectionID(1), PartitionID(2), GroupID(3)) },
			suffix: "binlogs/insert_log/1/2/3/",
		},
		{
			name:   "BackupDeltaLogWithoutGroupID",
			fn:     func(base string) string { return BackupDeltaLogDir(base, CollectionID(1), PartitionID(2)) },
			suffix: "binlogs/delta_log/1/2/",
		},
		{
			name:   "BackupDeltaLogWithGroupID",
			fn:     func(base string) string { return BackupDeltaLogDir(base, CollectionID(1), PartitionID(2), GroupID(3)) },
			suffix: "binlogs/delta_log/1/2/3/",
		},
		{
			name: "BackupDeltaLogL0Segment",
			fn: func(base string) string {
				return BackupDeltaLogDir(base, CollectionID(1), PartitionID(2), SegmentID(4))
			},
			suffix: "binlogs/delta_log/1/2/4/",
		},
		{
			name: "MilvusInsertLog",
			fn: func(base string) string {
				return MilvusInsertLogDir(base, CollectionID(1), PartitionID(2), SegmentID(3))
			},
			suffix: "insert_log/1/2/3/",
		},
		{
			name: "MilvusDeltaLog",
			fn: func(base string) string {
				return MilvusDeltaLogDir(base, CollectionID(1), PartitionID(2), SegmentID(3))
			},
			suffix: "delta_log/1/2/3/",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, bv := range _baseVariants {
				assert.Equal(t, bv.prefix+tt.suffix, tt.fn(bv.base), "base=%q", bv.base)
			}
		})
	}
}

func TestParseInsertLogPath(t *testing.T) {
	t.Run("ValidPath", func(t *testing.T) {
		tests := []struct {
			path string
			want InsertLogPath
		}{
			{"base/insert_log/1/2/3/4/5", InsertLogPath{Root: "base", CollectionID: 1, PartitionID: 2, SegmentID: 3, FieldID: 4, LogID: 5}},
			{"base/subdir/insert_log/1/2/3/4/5", InsertLogPath{Root: "base/subdir", CollectionID: 1, PartitionID: 2, SegmentID: 3, FieldID: 4, LogID: 5}},
			{"insert_log/1/2/3/4/5", InsertLogPath{Root: "", CollectionID: 1, PartitionID: 2, SegmentID: 3, FieldID: 4, LogID: 5}},
		}
		for _, tt := range tests {
			got, err := ParseInsertLogPath(tt.path)
			require.NoError(t, err, "path=%q", tt.path)
			assert.Equal(t, tt.want, got)
		}
	})

	t.Run("InvalidPath", func(t *testing.T) {
		invalidPaths := []string{
			"base/invalid_log/1/2/3/4/5/",
			"base/insert_log/1/2/3/4",
			"base/insert_log/a/2/3/4/5",
			"base/insert_log/1/b/3/4/5",
			"base/insert_log/1/2/c/4/5",
			"base/insert_log/1/2/3/d/5",
			"base/insert_log/1/2/3/4/e",
			"base/delta_log/1/2/3/4/5",
		}
		for _, p := range invalidPaths {
			_, err := ParseInsertLogPath(p)
			assert.Error(t, err, "path=%q", p)
		}
	})

	t.Run("IDOverflow", func(t *testing.T) {
		// Not a scenario real milvus paths produce: the regex already restricts
		// ids to digits, so a range overflow is the only input that can reach
		// the ParseInt error branch at all — and thus the only way to test that
		// it reports the offending field instead of panicking.
		tests := []struct {
			path    string
			wantErr string
		}{
			{"base/insert_log/99999999999999999999/2/3/4/5", "collectionID 99999999999999999999"},
			{"base/insert_log/1/2/3/99999999999999999999/5", "fieldID 99999999999999999999"},
			{"base/insert_log/1/2/3/4/99999999999999999999", "logID 99999999999999999999"},
		}
		for _, tt := range tests {
			_, err := ParseInsertLogPath(tt.path)
			assert.ErrorContains(t, err, tt.wantErr)
		}
	})
}

func TestParseDeltaLogPath(t *testing.T) {
	t.Run("ValidDeltaLog", func(t *testing.T) {
		tests := []struct {
			path string
			want DeltaLogPath
		}{
			{"base/delta_log/1/2/3/4", DeltaLogPath{Root: "base", CollectionID: 1, PartitionID: 2, SegmentID: 3, LogID: 4}},
			// -1 means all partitions (L0 delta log)
			{"base/delta_log/1/-1/2/3", DeltaLogPath{Root: "base", CollectionID: 1, PartitionID: -1, SegmentID: 2, LogID: 3}},
			{"base/subdir/delta_log/1/2/3/4", DeltaLogPath{Root: "base/subdir", CollectionID: 1, PartitionID: 2, SegmentID: 3, LogID: 4}},
			{"delta_log/1/2/3/4", DeltaLogPath{Root: "", CollectionID: 1, PartitionID: 2, SegmentID: 3, LogID: 4}},
		}
		for _, tt := range tests {
			got, err := ParseDeltaLogPath(tt.path)
			require.NoError(t, err, "path=%q", tt.path)
			assert.Equal(t, tt.want, got)
		}
	})

	t.Run("InvalidDeltaLog", func(t *testing.T) {
		invalidPaths := []string{
			"base/invalid_log/1/2/3/4",
			"base/delta_log/1/2/3",
			"base/delta_log/a/2/3/4",
			"base/delta_log/1/b/3/4",
			"base/delta_log/1/2/c/4",
			"base/delta_log/1/2/3/d",
			"base/insert_log/1/2/3/4",
		}
		for _, p := range invalidPaths {
			_, err := ParseDeltaLogPath(p)
			assert.Error(t, err, "path=%q", p)
		}
	})

	t.Run("IDOverflow", func(t *testing.T) {
		_, err := ParseDeltaLogPath("base/delta_log/1/2/3/99999999999999999999")
		assert.ErrorContains(t, err, "logID 99999999999999999999")
	})
}

func TestBackupDir(t *testing.T) {
	assert.Equal(t, "root/name/", BackupDir("root", "name"))
	assert.Equal(t, "root/subdir/name/", BackupDir("root/subdir", "name"))
}
