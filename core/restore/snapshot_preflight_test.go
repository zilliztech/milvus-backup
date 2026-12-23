package restore

import (
	"encoding/base64"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/snapshotbundle"
)

func newSnapshotImportTask(t *testing.T, resume bool) (*Task, *milvus.MockGrpc, *twoPCCluster) {
	t.Helper()
	task := newSelectPlanTask(t, meta.FormatSnapshot, StrategyImportSnap, resume)
	task.args.Params.Restore.Concurrency.Collections.Val = 1
	task.snapshotSource.DirURI = "s3://backup-bucket/backup"
	cli := milvus.NewMockGrpc(t)
	cli.EXPECT().HasFeature(milvus.Snapshot).Return(true).Maybe()
	cli.EXPECT().HasFeature(milvus.ImportSnapshot).Return(true).Maybe()
	cli.EXPECT().HasFeature(milvus.Import2PC).Return(true).Maybe()
	cli.EXPECT().GetReplicateConfiguration(mock.Anything).Return(nil, nil).Maybe()
	endpoint := newTwoPCHarness().cluster("primary", string(milvus.ImportStateCompleted))
	task.grpc, task.restful = cli, endpoint
	return task, cli, endpoint
}

// Write the same JSON and Avro objects as a self-contained snapshot backup.
func addImportBundle(t *testing.T, task *Task, name string, encrypted bool, levels ...datapb.SegmentLevel) collTarget {
	t.Helper()
	id := int64(len(task.collTargets) + 1)
	db := &backuppb.DatabaseBackupInfo{DbName: "plain"}
	schema := &backuppb.CollectionSchema{Fields: []*backuppb.FieldSchema{{FieldID: 100, Name: "id", DataType: backuppb.DataType_Int64}}}
	source := &schemapb.CollectionSchema{Name: name}
	if encrypted {
		db.DbName = "encrypted"
		db.Ezk = base64.StdEncoding.EncodeToString([]byte(`{"ez_id":42}`))
		schema.Properties = []*backuppb.KeyValuePair{{Key: "cipher.ezID", Value: "42"}}
		source.Properties = []*commonpb.KeyValuePair{{Key: "cipher.ezID", Value: "42"}}
	}
	snapshot := &snapshotbundle.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 2, CollectionId: id},
		Collection:   &datapb.CollectionDescription{Schema: source},
	}
	for i, level := range levels {
		segmentID := int64(i + 1)
		snapshot.SegmentIDs = append(snapshot.SegmentIDs, segmentID)
		snapshot.Segments = append(snapshot.Segments, &datapb.SegmentDescription{SegmentId: segmentID, SegmentLevel: level, StorageVersion: 3})
	}
	key, _, err := snapshotbundle.SaveBundle(t.Context(), snapshotbundle.NewStorageStore(task.args.BackupStorage), snapshot,
		path.Join(task.args.BackupDir, "bundle"), datapb.SnapshotLayout_SnapshotLayoutSelfContained)
	require.NoError(t, err)
	coll := &backuppb.CollectionBackupInfo{
		DbName: db.DbName, CollectionName: name, CollectionId: id, Schema: schema,
		SnapshotBackup: &backuppb.SnapshotBackupInfo{MetadataPath: strings.TrimPrefix(key, task.args.BackupDir)},
	}
	target := collTarget{dbBackup: db, collBackup: coll, target: collref.New("db", name)}
	task.collTargets = append(task.collTargets, target)
	return target
}

func TestImportSnapMixedCollections(t *testing.T) {
	task, cli, endpoint := newSnapshotImportTask(t, false)
	task.args.Option.RebuildIndex = true
	addImportBundle(t, task, "empty", true)
	addImportBundle(t, task, "plain", false)
	deletes := addImportBundle(t, task, "deletes", true, datapb.SegmentLevel_L0)
	// Delete files give an L0-only bundle a positive size. Conversely the
	// data bundle deliberately has zero file and byte counts in backup meta.
	deletes.collBackup.Size = 1024
	deletes.collBackup.SnapshotBackup.TotalFiles = 1
	deletes.collBackup.SnapshotBackup.TotalBytes = 1024
	data := addImportBundle(t, task, "data", true, datapb.SegmentLevel_L0, datapb.SegmentLevel_L1)
	cli.EXPECT().ListDatabases(mock.Anything).Return([]string{"db"}, nil).Twice()
	for _, tgt := range task.collTargets {
		name := tgt.target.CollName()
		tgt.collBackup.PartitionBackups = []*backuppb.PartitionBackupInfo{{PartitionName: "p1"}}
		tgt.collBackup.IndexInfos = []*backuppb.IndexInfo{{IndexName: "idx", FieldName: "id"}}
		cli.EXPECT().HasCollection(mock.Anything, "db", name).Return(false, nil).Once()
		cli.EXPECT().CreateCollection(mock.Anything, mock.MatchedBy(func(in milvus.CreateCollectionInput) bool {
			return in.Schema.GetName() == name
		})).Return(nil).Once()
		cli.EXPECT().CreateIndex(mock.Anything, milvus.CreateIndexInput{DB: "db", CollectionName: name, IndexName: "idx", FieldName: "id"}).Return(nil).Once()
		cli.EXPECT().HasPartition(mock.Anything, "db", name, "p1").Return(false, nil).Once()
		cli.EXPECT().CreatePartition(mock.Anything, "db", name, "p1").Return(nil).Once()
	}
	cli.EXPECT().DescribeCollection(mock.Anything, "db", "data").Return(&milvuspb.DescribeCollectionResponse{
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id"}}},
	}, nil).Once()

	require.NoError(t, task.prepare(t.Context()))
	for _, tgt := range task.collTargets[:3] {
		require.Empty(t, task.tracker.Snapshot().Colls[tgt.target].Jobs)
	}
	require.NoError(t, task.plan.Execute(t.Context()))
	assert.Equal(t, 1, endpoint.count("create"))
	assert.Equal(t, "data", endpoint.gotBulkInsert.CollectionName)
	assert.Equal(t, data.dbBackup.Ezk, endpoint.gotBulkInsert.EZK)
	for _, coll := range task.tracker.Snapshot().Colls {
		assert.Equal(t, jobstate.RestoreDDLSuccess, coll.DDL.State)
	}
}

func TestImportSnapCannotTreatUnverifiedBundlesAsEmpty(t *testing.T) {
	t.Run("WrongSnapshotID", func(t *testing.T) {
		task, _, _ := newSnapshotImportTask(t, false)
		tgt := addImportBundle(t, task, "empty", false)
		meta := tgt.collBackup.SnapshotBackup
		old := path.Join(task.args.BackupDir, meta.MetadataPath)
		meta.MetadataPath = "bundle/snapshots/1/metadata/9.json"
		require.NoError(t, os.Rename(old, path.Join(task.args.BackupDir, meta.MetadataPath)))
		assert.ErrorContains(t, task.prepare(t.Context()), "invalid snapshot metadata")
	})
	for _, tc := range []struct {
		name   string
		damage func(*testing.T, string)
		want   string
	}{
		{"MissingManifest", func(t *testing.T, file string) {
			require.NoError(t, os.Remove(file))
		}, "failed to read manifest"},
		{"MalformedManifest", func(t *testing.T, file string) {
			require.NoError(t, os.WriteFile(file, []byte("bad"), 0o600))
		}, "invalid snapshot segment manifest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, cli, endpoint := newSnapshotImportTask(t, false)
			task.args.Option.DropExistCollection = true
			tgt := addImportBundle(t, task, "damaged", false, datapb.SegmentLevel_L0, datapb.SegmentLevel_L1)
			dir, _ := snapshotbundle.GetSnapshotPaths(path.Join(task.args.BackupDir, "bundle"), tgt.collBackup.GetCollectionId(), 2)
			tc.damage(t, snapshotbundle.GetSegmentManifestPath(dir, 2))
			assert.ErrorContains(t, task.prepare(t.Context()), tc.want)
			cli.AssertNotCalled(t, "DropCollection", mock.Anything, mock.Anything, mock.Anything)
			assert.Zero(t, endpoint.count("create"))
		})
	}
}

func TestImportSnapEZKPreflightBeforeDrop(t *testing.T) {
	encode := func(raw string) string { return base64.StdEncoding.EncodeToString([]byte(raw)) }
	for _, tc := range []struct {
		name string
		ezk  string
		want string
	}{
		{"Missing", "", "missing ezk"},
		{"MalformedBase64", "secret-not-base64", "invalid ezk"},
		{"MalformedJSON", encode("not-json"), "invalid ezk"},
		{"MissingZone", encode(`{"key":"opaque"}`), "invalid ezk"},
		{"StringZone", encode(`{"ez_id":"42"}`), "invalid ezk"},
		{"ZeroZone", encode(`{"ez_id":0}`), "invalid ezk"},
		{"NegativeZone", encode(`{"ez_id":-1}`), "invalid ezk"},
		{"OverflowZone", encode(`{"ez_id":9223372036854775808}`), "invalid ezk"},
		{"WrongZone", encode(`{"ez_id":43}`), "does not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, cli, endpoint := newSnapshotImportTask(t, false)
			task.args.Option.DropExistCollection = true
			task.args.Option.RestoreRBAC = true
			// Catch a bad source even when an earlier collection is valid.
			addImportBundle(t, task, "valid", true, datapb.SegmentLevel_L1)
			bad := addImportBundle(t, task, "bad", true, datapb.SegmentLevel_L1)
			bad.dbBackup.Ezk = tc.ezk
			err := task.prepare(t.Context())
			require.ErrorContains(t, err, tc.want)
			assert.ErrorContains(t, err, "bad")
			if tc.ezk != "" {
				assert.NotContains(t, err.Error(), tc.ezk)
			}
			cli.AssertNotCalled(t, "BackupRBAC", mock.Anything)
			cli.AssertNotCalled(t, "CreateDatabase", mock.Anything, mock.Anything)
			cli.AssertNotCalled(t, "DropCollection", mock.Anything, mock.Anything, mock.Anything)
			assert.Zero(t, endpoint.count("create"))
		})
	}
}

func TestImportSnapSourceEncryption(t *testing.T) {
	t.Run("MissingDatabaseBackup", func(t *testing.T) {
		task, _, _ := newSnapshotImportTask(t, false)
		addImportBundle(t, task, "bad", true, datapb.SegmentLevel_L1)
		task.collTargets[0].dbBackup = nil
		assert.ErrorContains(t, task.prepare(t.Context()), "missing database backup")
	})
	t.Run("MixedEncryptedAndPlaintextWithMapping", func(t *testing.T) {
		task, cli, _ := newSnapshotImportTask(t, false)
		enc := addImportBundle(t, task, "mapped", true)
		addImportBundle(t, task, "plain", false)
		task.args.Option.EZKMapping = map[string]string{"old": enc.dbBackup.Ezk}
		enc.dbBackup.Ezk = "old"
		cli.EXPECT().ListDatabases(mock.Anything).Return([]string{"db"}, nil).Twice()
		cli.EXPECT().HasCollection(mock.Anything, "db", "mapped").Return(false, nil).Once()
		cli.EXPECT().HasCollection(mock.Anything, "db", "plain").Return(false, nil).Once()
		assert.NoError(t, task.prepare(t.Context()))
	})
	t.Run("BundleEncryptedButBackupPlaintext", func(t *testing.T) {
		task, _, _ := newSnapshotImportTask(t, false)
		tgt := addImportBundle(t, task, "hidden_enc", true)
		tgt.collBackup.Schema.Properties = nil
		tgt.dbBackup.Ezk = ""
		assert.ErrorContains(t, task.prepare(t.Context()), "does not match")
	})
	t.Run("MappedKeyBelongsToAnotherZone", func(t *testing.T) {
		task, _, _ := newSnapshotImportTask(t, false)
		tgt := addImportBundle(t, task, "bad", true)
		task.args.Option.EZKMapping = map[string]string{tgt.dbBackup.Ezk: base64.StdEncoding.EncodeToString([]byte(`{"ez_id":8}`))}
		assert.ErrorContains(t, task.prepare(t.Context()), "does not match")
	})
	t.Run("ValidMapping", func(t *testing.T) {
		task, cli, _ := newSnapshotImportTask(t, false)
		tgt := addImportBundle(t, task, "mapped", true)
		task.args.Option.EZKMapping = map[string]string{"old": tgt.dbBackup.Ezk}
		tgt.dbBackup.Ezk = "old"
		cli.EXPECT().ListDatabases(mock.Anything).Return([]string{"db"}, nil).Twice()
		cli.EXPECT().HasCollection(mock.Anything, "db", "mapped").Return(false, nil).Once()
		assert.NoError(t, task.prepare(t.Context()))
	})
	t.Run("InvalidSourceProperty", func(t *testing.T) {
		task, _, _ := newSnapshotImportTask(t, false)
		tgt := addImportBundle(t, task, "bad", true)
		tgt.collBackup.Schema.Properties[0].Value = "bad"
		assert.ErrorContains(t, task.prepare(t.Context()), "cipher.ezID")
	})
	t.Run("DuplicateSourceProperty", func(t *testing.T) {
		task, _, _ := newSnapshotImportTask(t, false)
		tgt := addImportBundle(t, task, "bad", true)
		schema := tgt.collBackup.Schema
		schema.Properties = append(schema.Properties, schema.Properties[0])
		assert.ErrorContains(t, task.prepare(t.Context()), "duplicate cipher.ezID")
	})
	t.Run("BundleDisagreesWithBackup", func(t *testing.T) {
		task, _, _ := newSnapshotImportTask(t, false)
		tgt := addImportBundle(t, task, "bad", true)
		tgt.collBackup.Schema.Properties[0].Value = "43"
		tgt.dbBackup.Ezk = base64.StdEncoding.EncodeToString([]byte(`{"ez_id":43}`))
		assert.ErrorContains(t, task.prepare(t.Context()), "does not match")
	})
	t.Run("MetaOnlyNeedsNeitherKeyNorBundle", func(t *testing.T) {
		task, cli, endpoint := newSnapshotImportTask(t, false)
		task.args.Option.MetaOnly = true
		task.args.Option.DropExistCollection = true
		tgt := addImportBundle(t, task, "schema", true)
		tgt.dbBackup.Ezk = ""
		tgt.collBackup.SnapshotBackup.MetadataPath = ""
		cli.EXPECT().ListDatabases(mock.Anything).Return([]string{"db"}, nil).Twice()
		cli.EXPECT().HasCollection(mock.Anything, "db", "schema").Return(true, nil).Twice()
		cli.EXPECT().DropCollection(mock.Anything, "db", "schema").Return(nil).Once()
		cli.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(nil).Once()
		require.NoError(t, task.prepare(t.Context()))
		require.NoError(t, task.plan.Execute(t.Context()))
		assert.Empty(t, task.tracker.Snapshot().Colls[tgt.target].Jobs)
		assert.Zero(t, endpoint.count("create"))
	})
}

func TestImportSnapRefusesEncryptedSecondaries(t *testing.T) {
	for _, strategy := range []Strategy{StrategyImportSnap, StrategyAuto} {
		t.Run(strategy.String(), func(t *testing.T) {
			task, cli, endpoint := newSnapshotImportTask(t, false)
			task.args.Option.Strategy = strategy
			task.args.Option.Secondaries = []Secondary{{Address: "http://secondary:19530"}}
			addImportBundle(t, task, "encrypted", true, datapb.SegmentLevel_L1)
			err := task.prepare(t.Context())
			assert.ErrorContains(t, err, "secondaries")
			assert.ErrorContains(t, err, "encrypted snapshot")
			cli.AssertNotCalled(t, "GetReplicateConfiguration", mock.Anything)
			assert.Zero(t, endpoint.count("create"))
		})
	}
}

func TestConflictingCollectionOptionsBeforeRestore(t *testing.T) {
	task, cli, endpoint := newSnapshotImportTask(t, false)
	task.args.Option.SkipCreateCollection = true
	task.args.Option.DropExistCollection = true
	task.args.Option.RestoreRBAC = true
	err := task.prepare(t.Context())
	assert.ErrorContains(t, err, "skip_create_collection")
	assert.ErrorContains(t, err, "drop_exist_collection")
	cli.AssertNotCalled(t, "BackupRBAC", mock.Anything)
	assert.Zero(t, endpoint.count("create"))
}
