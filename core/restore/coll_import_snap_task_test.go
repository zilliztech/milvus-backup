package restore

import (
	"fmt"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

// The mapping keeps the backup's partition layout: without one the import routes
// every row of an ordinary collection into _default.
func TestSnapshotPartitionMapping(t *testing.T) {
	t.Run("IdentityMapping", func(t *testing.T) {
		coll := &backuppb.CollectionBackupInfo{
			PartitionBackups: []*backuppb.PartitionBackupInfo{
				{PartitionName: "_default"}, {PartitionName: "p1"},
			},
		}

		mapping, err := snapshotPartitionMapping(coll)
		require.NoError(t, err)
		assert.JSONEq(t, `{"_default": "_default", "p1": "p1"}`, mapping)
	})

	// A partition-key target hashes its rows across the partitions it has; the
	// server rejects a mapping on one.
	t.Run("PartitionKeyCollectionTakesNoMapping", func(t *testing.T) {
		coll := &backuppb.CollectionBackupInfo{
			Schema: &backuppb.CollectionSchema{
				Fields: []*backuppb.FieldSchema{{Name: "key", IsPartitionKey: true}},
			},
			PartitionBackups: []*backuppb.PartitionBackupInfo{{PartitionName: "p1"}},
		}

		mapping, err := snapshotPartitionMapping(coll)
		require.NoError(t, err)
		assert.Empty(t, mapping)
	})

	// The server bounds the option to 64 KiB; an oversized mapping fails where
	// the input can be named rather than at job submission.
	t.Run("Over64KiBFails", func(t *testing.T) {
		parts := make([]*backuppb.PartitionBackupInfo, 0, 2000)
		for i := range 2000 {
			parts = append(parts, &backuppb.PartitionBackupInfo{
				PartitionName: fmt.Sprintf("partition-%s-%d", strings.Repeat("x", 32), i),
			})
		}
		coll := &backuppb.CollectionBackupInfo{PartitionBackups: parts}

		_, err := snapshotPartitionMapping(coll)
		assert.ErrorContains(t, err, "64 KiB")
	})
}

func newSnapshotImporter(t *testing.T, endpoint milvus.Restful) *snapshotImporter {
	t.Helper()
	target := collref.New("db", "coll")
	restoreTracker, addErr := jobstate.NewStore().AddRestoreTask("task1", false)
	require.NoError(t, addErr)
	collTracker := restoreTracker.NewCollTracker(target, 1)

	return &snapshotImporter{
		target:           target,
		metadataURI:      "s3://backup-bucket/backup/mybackup/bundle/snapshots/1/metadata/2.json",
		externalSpec:     `{"extfs":{"access_key_id":"ak"}}`,
		partitionMapping: `{"_default":"_default"}`,
		ezk:              "key",

		restfulCli: endpoint,
		jobs:       collTracker,
		job:        collTracker.NewJob(1),

		logger: zap.NewNop(),
	}
}

func TestSnapshotImportTaskExecute(t *testing.T) {
	// One job carries the whole bundle: the create request is the snapshot
	// contract — the metadata URI as the single file, source_type=snapshot, the
	// source's spec and the partition mapping — with the binlog-only knobs unset.
	t.Run("SubmitsTheSnapshotContract", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			endpoint := h.cluster("primary",
				string(milvus.ImportStateImporting),
				string(milvus.ImportStateCompleted))

			task := &snapshotImportTask{importer: newSnapshotImporter(t, endpoint)}
			require.NoError(t, task.Execute(t.Context()))

			in := endpoint.gotBulkInsert
			assert.Equal(t, "db", in.DB)
			assert.Equal(t, "coll", in.CollectionName)
			assert.Equal(t, [][]string{{"s3://backup-bucket/backup/mybackup/bundle/snapshots/1/metadata/2.json"}}, in.Paths)
			assert.Equal(t, milvus.SourceTypeSnapshot, in.SourceType)
			assert.Equal(t, `{"extfs":{"access_key_id":"ak"}}`, in.ExternalSpec)
			assert.JSONEq(t, `{"_default":"_default"}`, in.PartitionMapping)
			assert.Equal(t, "key", in.EZK)
			assert.Empty(t, in.PartitionName)
			assert.False(t, in.ManualCommit)
			assert.Zero(t, in.BackupTS)
			assert.False(t, in.IsL0)
			assert.Zero(t, in.StorageVersion)
		})
	})

	// A failed job settles the task's half with its reason.
	t.Run("FailedJobSettlesTheHalf", func(t *testing.T) {
		h := newTwoPCHarness()
		endpoint := h.cluster("primary", string(milvus.ImportStateFailed))
		endpoint.reason = "source bucket not readable"

		task := &snapshotImportTask{importer: newSnapshotImporter(t, endpoint)}
		err := task.Execute(t.Context())
		assert.ErrorContains(t, err, "source bucket not readable")
	})

	t.Run("CommitsPrimaryAfterSecondaryMirrorIsReady", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newTwoPCHarness()
			local := h.cluster("local",
				string(milvus.ImportStateImporting),
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCompleted))
			secondary := h.cluster("secondary",
				string(milvus.ImportStateUncommitted),
				string(milvus.ImportStateCommitting),
				string(milvus.ImportStateCompleted))
			local.recordStates = true
			secondary.recordStates = true

			task := &snapshotImport2PCTask{
				importer:    newSnapshotImporter(t, local),
				secondaries: []importSecondary{{addr: secondary.name, cli: secondary}},
			}
			require.NoError(t, task.Execute(t.Context()))

			in := local.gotBulkInsert
			assert.Equal(t, "db", in.DB)
			assert.Equal(t, "coll", in.CollectionName)
			assert.Equal(t, [][]string{{"s3://backup-bucket/backup/mybackup/bundle/snapshots/1/metadata/2.json"}}, in.Paths)
			assert.Equal(t, milvus.SourceTypeSnapshot, in.SourceType)
			assert.Equal(t, `{"extfs":{"access_key_id":"ak"}}`, in.ExternalSpec)
			assert.JSONEq(t, `{"_default":"_default"}`, in.PartitionMapping)
			assert.Equal(t, "key", in.EZK)
			assert.True(t, in.ManualCommit)
			assert.Empty(t, in.PartitionName)
			assert.Zero(t, in.BackupTS)
			assert.False(t, in.IsL0)
			assert.Zero(t, in.StorageVersion)

			assert.Equal(t, []string{
				"local:create",
				"local:state:Importing",
				"local:state:Uncommitted",
				"secondary:state:Uncommitted",
				"local:commit",
				"secondary:state:Committing",
				"secondary:state:Completed",
				"local:state:Completed",
			}, h.events)
			assert.Zero(t, local.count("abort"))
			assert.Zero(t, secondary.count("create"))
			assert.Zero(t, secondary.count("commit"))
			assert.Zero(t, secondary.count("abort"))
		})
	})
}
