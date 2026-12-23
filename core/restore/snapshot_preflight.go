package restore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/pbconv"
	"github.com/zilliztech/milvus-backup/internal/snapshotbundle"
)

// Milvus folds L0 deletes into data segments and rejects a snapshot import
// without any such segments. Only the bundle identifies segment levels.
func (t *Task) checkSnapshotImports(ctx context.Context) error {
	store := snapshotbundle.NewStorageStore(t.args.BackupStorage)
	// A source can be mapped to several targets. Inspect its bundle once.
	empty := make(map[*backuppb.CollectionBackupInfo]bool)
	for i, tgt := range t.collTargets {
		coll := tgt.collBackup
		if verified, ok := empty[coll]; ok {
			t.collTargets[i].emptySnapshot = verified
			continue
		}
		ezID, err := t.checkSnapshotEZK(tgt)
		if err != nil {
			return fmt.Errorf("restore: snapshot of %s: %w", tgt.target, err)
		}
		metadataPath := coll.GetSnapshotBackup().GetMetadataPath()
		_, collectionID, snapshotID, ok := snapshotbundle.DeriveBundleRoot(metadataPath)
		if !ok || !fs.ValidPath(metadataPath) || collectionID != coll.GetCollectionId() {
			return fmt.Errorf("restore: invalid snapshot metadata path for %s", tgt.target)
		}
		key := path.Join(t.args.BackupDir, metadataPath)
		snapshot, err := snapshotbundle.LoadSnapshotData(ctx, store, key, true)
		if err != nil {
			return fmt.Errorf("restore: read snapshot of %s at %s: %w", tgt.target, key, err)
		}
		if snapshot.SnapshotInfo.GetCollectionId() != collectionID || snapshot.SnapshotInfo.GetId() != snapshotID || snapshot.Collection.GetSchema() == nil {
			return fmt.Errorf("restore: invalid snapshot metadata for %s at %s", tgt.target, key)
		}
		// Import reads the schema inside the bundle, which may differ from
		// the DescribeCollection projection captured in the backup metadata.
		bundleEZID, err := snapshotEZID(snapshot.Collection.GetSchema().GetProperties())
		if err != nil {
			return fmt.Errorf("restore: snapshot of %s: %w", tgt.target, err)
		}
		if bundleEZID != ezID {
			return fmt.Errorf("restore: ezk for %s does not match snapshot %s", tgt.target, common.EncryptionEzIDKey)
		}
		empty[coll] = !slices.ContainsFunc(snapshot.Segments, func(seg *datapb.SegmentDescription) bool {
			return seg.GetSegmentLevel() != datapb.SegmentLevel_L0
		})
		t.collTargets[i].emptySnapshot = empty[coll]
	}
	return nil
}

// checkSnapshotEZK mirrors Milvus's import EZK envelope check. The opaque
// key and decoding errors must never reach the restore status or logs.
func (t *Task) checkSnapshotEZK(tgt collTarget) (int64, error) {
	sourceID, err := snapshotEZID(pbconv.BakKVToMilvusKV(tgt.collBackup.GetSchema().GetProperties()))
	if err != nil {
		return 0, err
	}
	if sourceID == 0 && tgt.dbBackup.GetEzk() == "" {
		return 0, nil
	}
	if len(t.args.Option.Secondaries) != 0 {
		return 0, errors.New("import_snap does not support secondaries for encrypted snapshots")
	}
	if tgt.dbBackup == nil {
		return 0, errors.New("missing database backup for encrypted source")
	}
	ezk := t.mappedEZK(tgt.dbBackup)
	if ezk == "" {
		return 0, errors.New("missing ezk for encrypted source")
	}
	raw, err := base64.StdEncoding.DecodeString(ezk)
	if err != nil {
		return 0, errors.New("invalid ezk: expected base64")
	}
	var envelope struct {
		EZID int64 `json:"ez_id"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil || envelope.EZID <= 0 {
		return 0, errors.New("invalid ezk: expected JSON with a positive integer ez_id")
	}
	if sourceID != 0 && sourceID != envelope.EZID {
		return 0, fmt.Errorf("ezk does not match source %s", common.EncryptionEzIDKey)
	}
	return envelope.EZID, nil
}

func snapshotEZID(properties []*commonpb.KeyValuePair) (int64, error) {
	var id int64
	for _, prop := range properties {
		if prop.GetKey() != common.EncryptionEzIDKey {
			continue
		}
		if id != 0 {
			return 0, fmt.Errorf("duplicate %s in source schema", common.EncryptionEzIDKey)
		}
		value, err := strconv.ParseInt(prop.GetValue(), 10, 64)
		if err != nil || value <= 0 {
			return 0, fmt.Errorf("invalid %s in source schema", common.EncryptionEzIDKey)
		}
		id = value
	}
	return id, nil
}
