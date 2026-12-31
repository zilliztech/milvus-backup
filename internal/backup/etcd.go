package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// _etcdRequestTimeout bounds every etcd request the backup makes. Milvus bounds
// its own etcd calls with etcd.requestTimeout, whose default is 10000ms, and
// there is no reason for this tool to wait longer than the server it reads from.
const _etcdRequestTimeout = 10 * time.Second

// _etcdTombstone is the legacy SuffixSnapshot tombstone value Milvus wrote to
// plain keys on logical deletion (see milvus rootcoord SuffixSnapshotTombstone).
var _etcdTombstone = []byte{0xE2, 0x9B, 0xBC}

// etcdReader is the part of *clientv3.Client the backup uses: exact and prefix
// reads for the Milvus metadata, and Status for the reachability probe.
type etcdReader interface {
	Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error)
	Status(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error)
}

// etcdMeta reads Milvus metadata that the gRPC API does not expose. It carries
// the endpoints it was built from because clientv3 never reports which address a
// call was talking to, and an operator handed a bare "context deadline exceeded"
// has nothing to act on.
type etcdMeta struct {
	cli       etcdReader
	endpoints []string

	// timeout applies to a whole call, probe included, and is a field only so
	// that tests do not have to wait out the production default.
	timeout time.Duration
}

func newEtcdMeta(cli etcdReader, endpoints []string) *etcdMeta {
	return &etcdMeta{cli: cli, endpoints: endpoints, timeout: _etcdRequestTimeout}
}

// probe establishes that etcd answers before the backup starts copying data.
// clientv3.New does not dial unless the config carries grpc.WithBlock(), so
// construction succeeds against endpoints that do not exist and the failure
// surfaces at the first read -- which happens only after every collection has
// been copied. A blocking dial would not be enough either: it proves the TCP
// connection, not that the peer speaks etcd, and an address that accepts the
// connection and then never answers is exactly the reported failure. Status is
// the cheapest RPC that settles both.
//
// One reachable member is enough. The client fails over between endpoints, so a
// single down member of an otherwise healthy cluster must not fail a backup.
func (e *etcdMeta) probe(ctx context.Context) error {
	if len(e.endpoints) == 0 {
		return errors.New("backup: no etcd endpoint configured")
	}

	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	errs := make([]error, 0, len(e.endpoints))
	for _, endpoint := range e.endpoints {
		_, err := e.cli.Status(ctx, endpoint)
		if err == nil {
			return nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", endpoint, err))
	}

	return fmt.Errorf("backup: etcd is unreachable at %v: %w", e.endpoints, errors.Join(errs...))
}

// get reads a single exact key. The deadline mirrors getPrefix so an
// unresponsive endpoint cannot block the backup indefinitely.
func (e *etcdMeta) get(ctx context.Context, key string) (*clientv3.GetResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	resp, err := e.cli.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("etcd get %s from %v: %w", key, e.endpoints, err)
	}

	return resp, nil
}

// getPrefix reads every key under prefix. The deadline is the point of the
// wrapper: the task context has none, so an endpoint that accepts the connection
// but never answers blocks the read until the process is killed.
func (e *etcdMeta) getPrefix(ctx context.Context, prefix string) (*clientv3.GetResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	resp, err := e.cli.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("etcd get %s from %v: %w", prefix, e.endpoints, err)
	}

	return resp, nil
}

var (
	_ task.Executor  = (*collIndexExtraTask)(nil)
	_ task.Describer = (*collIndexExtraTask)(nil)
	_ task.Executor  = (*collDynFieldTask)(nil)
	_ task.Describer = (*collDynFieldTask)(nil)
	_ task.Executor  = (*collSchemaVersionTask)(nil)
	_ task.Describer = (*collSchemaVersionTask)(nil)
)

func getEtcd(clients task.SlotReader[*runtimeClients]) (*etcdMeta, error) {
	c, err := clients.Get()
	if err != nil {
		return nil, fmt.Errorf("backup: %w", err)
	}
	if c.etcd == nil {
		return nil, errors.New("backup: need backup etcd info but etcd client is nil")
	}
	return c.etcd, nil
}

type collIndexExtraTask struct {
	clients      task.SlotReader[*runtimeClients]
	etcdRootPath string
	metaBuilder  *metaBuilder

	logger *zap.Logger
}

func newCollIndexExtraTask(taskID string, clients task.SlotReader[*runtimeClients], etcdRootPath string, metaBuilder *metaBuilder) *collIndexExtraTask {
	return &collIndexExtraTask{
		clients:      clients,
		etcdRootPath: etcdRootPath,
		metaBuilder:  metaBuilder,
		logger:       log.With(zap.String("task_id", taskID)),
	}
}

func (ciet *collIndexExtraTask) Describe() string {
	return fmt.Sprintf("root=%s", ciet.etcdRootPath)
}

func (ciet *collIndexExtraTask) Execute(ctx context.Context) error {
	etcd, err := getEtcd(ciet.clients)
	if err != nil {
		return err
	}

	ciet.logger.Info("start backup index extra info")

	// The etcd field-index key is "field-index/{collectionID}/{indexID}", so we
	// scope the scan to the backed-up collections instead of reading the whole
	// instance. A cluster-wide scan would return indexes of collections that are
	// not part of this backup, which have no matching IndexInfo to merge into.
	collIDs := ciet.metaBuilder.backupCollectionIDs()

	indexes := make([]*indexpb.FieldIndex, 0)
	for _, collID := range collIDs {
		prefix := fmt.Sprintf("%s/meta/field-index/%d/", ciet.etcdRootPath, collID)
		ciet.logger.Info("start to get index info from etcd", zap.String("prefix", prefix))
		resp, err := etcd.getPrefix(ctx, prefix)
		if err != nil {
			return fmt.Errorf("backup: get indexes: %w", err)
		}
		ciet.logger.Info("get indexes from etcd done", zap.Int64("coll_id", collID), zap.Int("count", len(resp.Kvs)))

		for _, kv := range resp.Kvs {
			index := &indexpb.FieldIndex{}
			if err := proto.Unmarshal(kv.Value, index); err != nil {
				return fmt.Errorf("backup: unmarshal index %w", err)
			}
			if index.GetDeleted() {
				ciet.logger.Info("skip deleted index", zap.Int64("index_id", index.GetIndexInfo().GetIndexID()))
				continue
			}
			indexes = append(indexes, index)
		}
	}

	if err := ciet.metaBuilder.addIndexExtraInfo(indexes); err != nil {
		return fmt.Errorf("backup: add index extra info %w", err)
	}

	ciet.logger.Info("backup index extra info done")
	return nil
}

// collDynFieldTask reads the dynamic field ($meta) schema for each collection
// directly from etcd. The Milvus DescribeCollection API filters out fields
// with IsDynamic == true (see milvus internal/proxy/task.go), so the backup
// metadata gathered via gRPC never contains the actual $meta field attributes
// (Nullable, DefaultValue, ...). This causes secondary restore to misalign
// the $meta field schema. See zilliztech/milvus-backup#1013.
type collDynFieldTask struct {
	clients      task.SlotReader[*runtimeClients]
	etcdRootPath string
	metaBuilder  *metaBuilder

	logger *zap.Logger
}

func newCollDynFieldTask(taskID string, clients task.SlotReader[*runtimeClients], etcdRootPath string, metaBuilder *metaBuilder) *collDynFieldTask {
	return &collDynFieldTask{
		clients:      clients,
		etcdRootPath: etcdRootPath,
		metaBuilder:  metaBuilder,
		logger:       log.With(zap.String("task_id", taskID)),
	}
}

func (cdft *collDynFieldTask) Describe() string {
	return fmt.Sprintf("root=%s", cdft.etcdRootPath)
}

func (cdft *collDynFieldTask) Execute(ctx context.Context) error {
	etcd, err := getEtcd(cdft.clients)
	if err != nil {
		return err
	}

	cdft.logger.Info("start backup collection dynamic field")

	// Milvus stores collection field schemas under
	//   {MetaRootPath}/root-coord/fields/{collectionID}/{fieldID}
	// where MetaRootPath is "{etcdRootPath}/meta" in milvus-backup config terms.
	// The collection id is the first segment, so the scan is scoped to the
	// backed-up collections rather than read whole. The task only runs for the
	// binlog format — a snapshot-format backup records $meta from its bundles
	// and never consults etcd for it. A cluster-wide read grows with the
	// instance instead of with the backup, and nearly all of it is waste: every
	// field of every collection comes back so that at most one dynamic field
	// per backed-up collection can be picked out.
	collIDs := cdft.metaBuilder.backupCollectionIDs()

	dynFields := make(map[int64]*schemapb.FieldSchema)
	for _, collID := range collIDs {
		prefix := fmt.Sprintf("%s/meta/root-coord/fields/%d/", cdft.etcdRootPath, collID)
		cdft.logger.Info("start to get field schemas from etcd", zap.String("prefix", prefix))
		resp, err := etcd.getPrefix(ctx, prefix)
		if err != nil {
			return fmt.Errorf("backup: get field schemas: %w", err)
		}
		cdft.logger.Info("get field schemas from etcd done",
			zap.Int64("coll_id", collID), zap.Int("count", len(resp.Kvs)))

		for _, kv := range resp.Kvs {
			field := &schemapb.FieldSchema{}
			if err := proto.Unmarshal(kv.Value, field); err != nil {
				// The key may be a tombstone or a non-FieldSchema payload, skip
				// rather than fail the whole backup.
				cdft.logger.Warn("skip field that cannot be unmarshalled",
					zap.String("key", string(kv.Key)), zap.Error(err))
				continue
			}
			if !field.GetIsDynamic() {
				continue
			}
			if existing, ok := dynFields[collID]; ok {
				cdft.logger.Warn("multiple dynamic fields found for one collection, keeping the first",
					zap.Int64("collection_id", collID),
					zap.Int64("existing_field_id", existing.GetFieldID()),
					zap.Int64("duplicate_field_id", field.GetFieldID()))
				continue
			}
			cdft.logger.Info("found dynamic field",
				zap.String("key", string(kv.Key)),
				zap.Int64("collection_id", collID),
				zap.Int64("field_id", field.GetFieldID()),
				zap.String("name", field.GetName()),
				zap.Bool("nullable", field.GetNullable()))
			dynFields[collID] = field
		}
	}

	if err := cdft.metaBuilder.addDynamicFields(dynFields); err != nil {
		return err
	}

	cdft.logger.Info("backup dynamic field info done", zap.Int("dynamic_field_count", len(dynFields)))
	return nil
}

// collSchemaVersionTask reads each collection's CollectionInfo from etcd to
// backfill Schema.Version when DescribeCollection did not return a nonzero
// value. Only collections whose Schema.Version is still 0 are queried.
type collSchemaVersionTask struct {
	clients      task.SlotReader[*runtimeClients]
	etcdRootPath string
	metaBuilder  *metaBuilder

	logger *zap.Logger
}

func newCollSchemaVersionTask(taskID string, clients task.SlotReader[*runtimeClients], etcdRootPath string, metaBuilder *metaBuilder) *collSchemaVersionTask {
	return &collSchemaVersionTask{
		clients:      clients,
		etcdRootPath: etcdRootPath,
		metaBuilder:  metaBuilder,
		logger:       log.With(zap.String("task_id", taskID)),
	}
}

func (csvt *collSchemaVersionTask) Describe() string {
	return fmt.Sprintf("root=%s", csvt.etcdRootPath)
}

func (csvt *collSchemaVersionTask) Execute(ctx context.Context) error {
	etcd, err := getEtcd(csvt.clients)
	if err != nil {
		return err
	}

	csvt.logger.Info("start backup collection schema version")

	colls := csvt.metaBuilder.collectionsWithoutSchemaVersion()
	if len(colls) == 0 {
		csvt.logger.Info("skip get schema versions from etcd, all collections already have schema version")
		return nil
	}

	versions := make(map[int64]int32, len(colls))
	for _, coll := range colls {
		version, found, err := csvt.getSchemaVersion(ctx, etcd, coll)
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

func (csvt *collSchemaVersionTask) getSchemaVersion(ctx context.Context, etcd *etcdMeta, coll collEtcdRef) (int32, bool, error) {
	for _, key := range collectionInfoKeys(csvt.etcdRootPath, coll.dbID, coll.collID) {
		csvt.logger.Info("start to get collection info from etcd", zap.String("key", key))
		resp, err := etcd.get(ctx, key)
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
