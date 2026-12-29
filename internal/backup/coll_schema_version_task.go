package backup

import (
	"bytes"
	"context"
	"fmt"

	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/internal/log"
)

// _etcdTombstone is the legacy SuffixSnapshot tombstone value Milvus wrote to
// plain keys on logical deletion (see milvus rootcoord SuffixSnapshotTombstone).
var _etcdTombstone = []byte{0xE2, 0x9B, 0xBC}

// collSchemaVersionTask reads each collection's CollectionInfo from etcd to
// backfill Schema.Version when DescribeCollection did not return a nonzero
// value. Only collections whose Schema.Version is still 0 are queried.
type collSchemaVersionTask struct {
	taskID string

	etcd *etcdMeta

	etcdRootPath string

	metaBuilder *metaBuilder

	logger *zap.Logger
}

func newCollSchemaVersionTask(taskID string, etcd *etcdMeta, etcdRootPath string, metaBuilder *metaBuilder) *collSchemaVersionTask {
	return &collSchemaVersionTask{
		taskID:       taskID,
		etcd:         etcd,
		etcdRootPath: etcdRootPath,
		metaBuilder:  metaBuilder,
		logger:       log.With(zap.String("task_id", taskID)),
	}
}

func (csvt *collSchemaVersionTask) Execute(ctx context.Context) error {
	colls := csvt.metaBuilder.collectionsWithoutSchemaVersion()
	if len(colls) == 0 {
		csvt.logger.Info("skip get schema versions from etcd, all collections already have schema version")
		return nil
	}

	versions := make(map[int64]int32, len(colls))
	for _, coll := range colls {
		version, found, err := csvt.getSchemaVersion(ctx, coll)
		if err != nil {
			return err
		}
		if !found {
			csvt.logger.Warn("collection info not found in etcd, keeping schema version 0",
				zap.Int64("db_id", coll.dbID),
				zap.Int64("collection_id", coll.collID),
				zap.String("db_name", coll.dbName),
				zap.String("collection_name", coll.name))
			continue
		}
		csvt.logger.Info("got collection schema version from etcd",
			zap.Int64("db_id", coll.dbID),
			zap.Int64("collection_id", coll.collID),
			zap.String("collection_name", coll.name),
			zap.Int32("schema_version", version))
		versions[coll.collID] = version
	}

	if err := csvt.metaBuilder.addSchemaVersions(versions); err != nil {
		return err
	}

	csvt.logger.Info("backup collection schema version done", zap.Int("collection_count", len(versions)))
	return nil
}

func (csvt *collSchemaVersionTask) getSchemaVersion(ctx context.Context, coll collEtcdRef) (int32, bool, error) {
	for _, key := range collectionInfoKeys(csvt.etcdRootPath, coll.dbID, coll.collID) {
		csvt.logger.Info("start to get collection info from etcd", zap.String("key", key))
		resp, err := csvt.etcd.get(ctx, key)
		if err != nil {
			return 0, false, fmt.Errorf("backup: get collection info: %w", err)
		}
		if len(resp.Kvs) == 0 {
			continue
		}

		val := resp.Kvs[0].Value
		if bytes.Equal(val, _etcdTombstone) {
			csvt.logger.Info("skip tombstone collection info in etcd", zap.String("key", key))
			continue
		}

		info := &etcdpb.CollectionInfo{}
		if err := proto.Unmarshal(val, info); err != nil {
			return 0, false, fmt.Errorf("backup: unmarshal collection info %s: %w", key, err)
		}
		return info.GetSchema().GetVersion(), true, nil
	}

	return 0, false, nil
}

// collectionInfoKeys returns the candidate etcd keys where Milvus stores a
// collection's CollectionInfo. Default-database collections live under
// database/collection-info/1/{collID} in Milvus 2.3+ and under the legacy
// root-coord/collection/{collID} key in pre-2.3 or upgraded clusters; both are
// checked in the same order Milvus's Catalog.loadCollectionFromDefaultDb uses.
func collectionInfoKeys(rootPath string, dbID, collID int64) []string {
	if dbID == util.NonDBID || dbID == util.DefaultDBID {
		return []string{
			fmt.Sprintf("%s/meta/root-coord/database/collection-info/%d/%d", rootPath, util.DefaultDBID, collID),
			fmt.Sprintf("%s/meta/root-coord/collection/%d", rootPath, collID),
		}
	}
	return []string{
		fmt.Sprintf("%s/meta/root-coord/database/collection-info/%d/%d", rootPath, dbID, collID),
	}
}
