package backup

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/core/tasklet"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/filter"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

const (
	_rpcChWarnMessage = "Failed to back up RPC channel position. This won't cause the backup to fail, " +
		"but may lead to inconsistency when reconnecting to CDC for incremental data replication."

	// Task tree label keys and phase values consumed by apiv1 projections.
	LabelBackupName = "backup_name"
	LabelPhase      = "phase"
	LabelColl       = "coll"

	PhaseDatabase   = "database"
	PhaseCollection = "collection"
	PhaseDDL        = "ddl"
	PhaseFlush      = "flush"
	PhaseDML        = "dml"
)

type Option struct {
	BackupName string

	PauseGC    bool
	ManageAddr string

	Strategy Strategy
	Format   Format

	BackupRBAC bool

	BackupIndexExtra bool

	// DropSnapshotIfExists drops a same-name snapshot before the backup's own
	// snapshot is created, clearing a leftover from an earlier run that died
	// mid-flight; without it that leftover refuses the create. Snapshot format
	// only.
	DropSnapshotIfExists bool

	Filter filter.Spec
}

// Discovery holds the read-only cluster metadata resolved before constructing a
// static backup task tree. It carries no open network connections.
type Discovery struct {
	MilvusVersion       string
	Format              string
	Strategy            Strategy
	DBNames             []string
	Collections         []collref.Name
	HasReplicateMessage bool
}

// Discover connects to Milvus with a short-lived gRPC client, resolves the
// cluster version, backup format, concrete strategy, databases, and collections
// (excluding external collections), and closes the connection before returning.
func Discover(ctx context.Context, params *cfg.Config, opt Option) (Discovery, error) {
	grpcCli, err := milvus.NewGrpc(&params.Milvus)
	if err != nil {
		return Discovery{}, fmt.Errorf("backup: create grpc client: %w", err)
	}
	defer func() {
		if closeErr := grpcCli.Close(); closeErr != nil {
			log.L().Warn("close discovery grpc client", zap.Error(closeErr))
		}
	}()

	return discoverWithGrpc(ctx, grpcCli, opt, log.L())
}

func discoverWithGrpc(ctx context.Context, grpcCli milvus.Grpc, opt Option, logger *zap.Logger) (Discovery, error) {
	version, err := grpcCli.GetVersion(ctx)
	if err != nil {
		return Discovery{}, fmt.Errorf("backup: get milvus version: %w", err)
	}

	format, err := resolveFormat(grpcCli, opt.Format)
	if err != nil {
		return Discovery{}, err
	}

	strategy, err := resolveStrategy(grpcCli, opt.Strategy, logger)
	if err != nil {
		return Discovery{}, err
	}

	dbNames, collections, err := listDBAndNames(ctx, grpcCli, opt.Filter, logger)
	if err != nil {
		return Discovery{}, fmt.Errorf("backup: list db and collection: %w", err)
	}

	collections, err = excludeExternalColl(ctx, grpcCli, collections, logger)
	if err != nil {
		return Discovery{}, fmt.Errorf("backup: exclude external collection: %w", err)
	}

	return Discovery{
		MilvusVersion:       version,
		Format:              format,
		Strategy:            strategy,
		DBNames:             dbNames,
		Collections:         collections,
		HasReplicateMessage: grpcCli.HasFeature(milvus.ReplicateMessage),
	}, nil
}

// resolveFormat maps the requested format to the artifact the backup is written
// in. Auto follows the version fork: a 3.0 or newer server gets the snapshot
// format, anything older falls back to binlogs. --format=snapshot needs a 3.0+
// server. --format=binlog is accepted on any server.
func resolveFormat(grpcCli milvus.Grpc, format Format) (string, error) {
	if format == FormatBinlog {
		return meta.FormatBinlog, nil
	}

	if !grpcCli.HasFeature(milvus.Snapshot) {
		if format == FormatAuto {
			return meta.FormatBinlog, nil
		}
		return "", fmt.Errorf("backup: the snapshot format needs a milvus 3.0 or newer server")
	}

	return meta.FormatSnapshot, nil
}

func resolveStrategy(grpcCli milvus.Grpc, strategy Strategy, logger *zap.Logger) (Strategy, error) {
	switch strategy {
	case StrategyAuto:
		if grpcCli.HasFeature(milvus.FlushAll) {
			logger.Info("use bulk flush plan")
			return StrategyBulkFlush, nil
		}
		logger.Info("use serial flush plan")
		return StrategySerialFlush, nil
	case StrategyMetaOnly, StrategySkipFlush, StrategyBulkFlush, StrategySerialFlush:
		return strategy, nil
	default:
		return StrategyAuto, fmt.Errorf("backup: unsupported strategy: %s", strategy)
	}
}

func formatName(format string) string {
	if format == meta.FormatSnapshot {
		return "snapshot"
	}
	return "binlog"
}

type runtimeClients struct {
	grpc    milvus.Grpc
	restful milvus.Restful
	manage  milvus.Manage
	etcdCli *clientv3.Client
	etcd    *etcdMeta
	gcCtrl  gcCtrl
}

func (c *runtimeClients) close(logger *zap.Logger) {
	if c == nil {
		return
	}
	if c.grpc != nil {
		if err := c.grpc.Close(); err != nil {
			logger.Warn("close grpc client", zap.Error(err))
		}
	}
	if c.etcdCli != nil {
		if err := c.etcdCli.Close(); err != nil {
			logger.Warn("close etcd client", zap.Error(err))
		}
	}
}

type clientFactory func(ctx context.Context) (*runtimeClients, error)

func newGCCtrl(taskID string, pauseGC bool, grpc milvus.Grpc, manage milvus.Manage) gcCtrl {
	if !pauseGC {
		return &emptyGCCtrl{}
	}

	if grpc.HasFeature(milvus.CollectionLevelGCControl) {
		return newCollGCCtrl(taskID, manage)
	}

	return newClusterGCCtrl(taskID, manage)
}

func defaultClientFactory(taskID string, params *cfg.Config, opt Option) clientFactory {
	return func(ctx context.Context) (*runtimeClients, error) {
		grpcCli, err := milvus.NewGrpc(&params.Milvus)
		if err != nil {
			return nil, fmt.Errorf("backup: create grpc client: %w", err)
		}

		restfulCli, err := milvus.NewRestful(&params.Milvus)
		if err != nil {
			_ = grpcCli.Close()
			return nil, fmt.Errorf("backup: create restful client: %w", err)
		}

		manageAddr := params.Milvus.Management.Endpoint.Val
		if opt.ManageAddr != "" {
			manageAddr = opt.ManageAddr
		}
		manageCli := milvus.NewManage(manageAddr)

		// etcd is read only by the index extra, dynamic field, and schema version
		// steps, all of which run after every collection has been copied. Probe it
		// here instead, so a cluster whose etcd this tool cannot reach fails in the
		// first seconds of the backup rather than at the end of it.
		var etcdCli *clientv3.Client
		var etcd *etcdMeta
		if opt.BackupIndexExtra {
			endpoints := params.Milvus.Etcd.Endpoints.Val
			etcdCli, err = clientv3.New(clientv3.Config{
				Endpoints:   endpoints,
				DialTimeout: 5 * time.Second,
			})
			if err != nil {
				_ = grpcCli.Close()
				return nil, fmt.Errorf("backup: create etcd client: %w", err)
			}
			etcd = newEtcdMeta(etcdCli, endpoints)

			if err := etcd.probe(ctx); err != nil {
				_ = etcdCli.Close()
				_ = grpcCli.Close()
				return nil, err
			}
		}

		return &runtimeClients{
			grpc:    grpcCli,
			restful: restfulCli,
			manage:  manageCli,
			etcdCli: etcdCli,
			etcd:    etcd,
			gcCtrl:  newGCCtrl(taskID, opt.PauseGC, grpcCli, manageCli),
		}, nil
	}
}

// PlanArgs carries everything needed to construct a static backup task tree
// without performing network I/O or holding open long-lived connections.
type PlanArgs struct {
	TaskID        string
	Option        Option
	Discovery     Discovery
	MilvusStorage storage.Client
	BackupStorage storage.Client
	BackupDir     string
	Copier        storage.Copier
	Params        *cfg.Config

	// newClients overrides execution client construction in tests.
	newClients clientFactory
}

// Plan builds the static series-parallel backup task tree rooted at "backup".
// It performs no network I/O: stateful clients (gRPC, etcd) and GC leases are
// opened in SerialNode setup leaves and released in teardown leaves.
func Plan(args PlanArgs) (task.Node, error) {
	if args.Params == nil {
		return nil, errors.New("backup: nil config params")
	}

	logger := log.L().With(zap.String("task_id", args.TaskID))
	mb := newMetaBuilder(args.TaskID, args.Option.BackupName)
	mb.setVersion(args.Discovery.MilvusVersion)
	mb.setFormat(args.Discovery.Format)

	var snapTarget snapshotTarget
	if args.Discovery.Format == meta.FormatSnapshot && args.Discovery.Strategy != StrategyMetaOnly {
		var err error
		snapTarget, err = newSnapshotTarget(args.MilvusStorage.Config(), args.BackupStorage.Config(), args.BackupDir)
		if err != nil {
			return nil, fmt.Errorf("backup: build snapshot target: %w", err)
		}
	}

	clientsSlot := task.NewSlot[*runtimeClients]("milvus-clients")
	factory := args.newClients
	if factory == nil {
		factory = defaultClientFactory(args.TaskID, args.Params, args.Option)
	}

	collConc := args.Params.Backup.Concurrency.Collections.Val
	throttling := concurrencyThrottling{
		CollConcurrency: collConc,
		DDLSem:          task.NewSem("ddl", int64(collConc), 1),
		DMLSem:          task.NewSem("dml", int64(collConc), 1),
		SegSem:          semaphore.NewWeighted(int64(max(args.Params.Backup.Concurrency.Segments.Val, 1))),
		HeadSem:         semaphore.NewWeighted(int64(max(args.Params.Transfer.Concurrency.Val, 1))),
	}

	collArgs := collTaskArgs{
		TaskID:         args.TaskID,
		Clients:        clientsSlot.Reader(),
		MilvusStorage:  args.MilvusStorage,
		MilvusRootPath: args.Params.Milvus.Storage.RootPath.Val,
		BackupStorage:  args.BackupStorage,
		BackupDir:      args.BackupDir,
		Copier:         args.Copier,
		Throttling:     throttling,
		MetaBuilder:    mb,
	}

	snapName := snapshotName(args.Option.BackupName)
	newData := func(collRef collref.Name, ca collTaskArgs) task.Executor {
		if args.Discovery.Format == meta.FormatSnapshot {
			return newCollSnapshotTask(collRef, snapName, snapTarget, ca, args.Option.DropSnapshotIfExists)
		}
		return newCollDMLTask(collRef, ca)
	}

	var children []task.Node
	if len(args.Discovery.DBNames) > 0 {
		dbLeaves := make([]task.Node, 0, len(args.Discovery.DBNames))
		for _, dbName := range args.Discovery.DBNames {
			dbLeaves = append(dbLeaves, task.Leaf("db:"+dbName, &clientsLeaf{
				clients: clientsSlot.Reader(),
				run: func(ctx context.Context, c *runtimeClients) error {
					return newDatabaseTask(args.TaskID, dbName, c.grpc, c.manage, mb).Execute(ctx)
				},
			}))
		}
		children = append(children, task.Serial("databases", dbLeaves...).
			WithLabels(task.Labels{LabelPhase: PhaseDatabase}))
	}

	dataStep := "copy"
	if args.Discovery.Format == meta.FormatSnapshot {
		dataStep = "snapshot"
	}
	collNode, err := buildCollectionNode(args.Discovery.Strategy, dataStep, args.Discovery.Collections, collArgs, newData)
	if err != nil {
		return nil, err
	}
	if collNode != nil {
		children = append(children, collNode)
	}

	if args.Option.BackupRBAC {
		children = append(children, task.Leaf("rbac", &clientsLeaf{
			clients: clientsSlot.Reader(),
			run: func(ctx context.Context, c *runtimeClients) error {
				return NewRBACTask(args.TaskID, mb, c.grpc).Execute(ctx)
			},
		}))
	}

	if args.Discovery.HasReplicateMessage {
		rpcChannelName := args.Params.Milvus.Replicate.RPCChannelName.Val
		children = append(children, task.Leaf("rpc-channel-pos", &clientsLeaf{
			desc:    fmt.Sprintf("channel=%s", rpcChannelName),
			clients: clientsSlot.Reader(),
			run: func(ctx context.Context, c *runtimeClients) error {
				logger.Info("start backup rpc channel pos")
				if err := newRPCChannelPOSTask(args.TaskID, rpcChannelName, c.grpc, mb).Execute(ctx); err != nil {
					logger.Warn(_rpcChWarnMessage, zap.Error(err))
					return nil
				}
				logger.Info("backup rpc channel pos done")
				return nil
			},
		}))
	}

	etcdRootPath := args.Params.Milvus.Etcd.RootPath.Val
	if args.Option.BackupIndexExtra {
		etcdDesc := fmt.Sprintf("root=%s", etcdRootPath)
		children = append(children, task.Leaf("index-extra", &clientsLeaf{
			desc:    etcdDesc,
			clients: clientsSlot.Reader(),
			run: func(ctx context.Context, c *runtimeClients) error {
				if c.etcd == nil {
					return errors.New("backup: need backup etcd info but etcd client is nil")
				}
				logger.Info("start backup index extra info")
				return newCollIndexExtraTask(args.TaskID, c.etcd, etcdRootPath, mb).Execute(ctx)
			},
		}))

		// Snapshot bundles carry $meta in their internal schema; etcd is only
		// needed to recover $meta for binlog backups.
		if args.Discovery.Format != meta.FormatSnapshot {
			children = append(children, task.Leaf("dynamic-fields", &clientsLeaf{
				desc:    etcdDesc,
				clients: clientsSlot.Reader(),
				run: func(ctx context.Context, c *runtimeClients) error {
					if c.etcd == nil {
						return errors.New("backup: need backup etcd info but etcd client is nil")
					}
					logger.Info("start backup collection dynamic field")
					return newCollDynFieldTask(args.TaskID, c.etcd, etcdRootPath, mb).Execute(ctx)
				},
			}))
		}

		children = append(children, task.Leaf("schema-versions", &clientsLeaf{
			desc:    etcdDesc,
			clients: clientsSlot.Reader(),
			run: func(ctx context.Context, c *runtimeClients) error {
				if c.etcd == nil {
					return errors.New("backup: need backup etcd info but etcd client is nil")
				}
				logger.Info("start backup collection schema version")
				return newCollSchemaVersionTask(args.TaskID, c.etcd, etcdRootPath, mb).Execute(ctx)
			},
		}))
	}

	children = append(children, task.Leaf("write-meta", &writeMetaTask{
		backupStorage:    args.BackupStorage,
		backupDir:        args.BackupDir,
		format:           args.Discovery.Format,
		backupIndexExtra: args.Option.BackupIndexExtra,
		metaBuilder:      mb,
		logger:           logger,
	}))

	setup := []*task.LeafNode{
		task.Leaf("init-clients", &initClientsTask{
			factory: factory,
			out:     clientsSlot.Writer(),
		}),
	}
	var teardown []*task.LeafNode

	// Pausing GC is the binlog path's way of holding files still while copied
	// one by one. Snapshots pin their own files server-side.
	if args.Option.PauseGC && args.Discovery.Format != meta.FormatSnapshot {
		var gcPaused atomic.Bool
		setup = append(setup, task.Leaf("pause-gc", &pauseGCTask{
			clients: clientsSlot.Reader(),
			paused:  &gcPaused,
		}))
		teardown = append(teardown, task.Leaf("resume-gc", &resumeGCTask{
			clients: clientsSlot.Reader(),
			paused:  &gcPaused,
		}))
	}
	teardown = append(teardown, task.Leaf("close-clients", &closeClientsTask{
		clients: clientsSlot.Reader(),
		logger:  logger,
	}))

	desc := fmt.Sprintf("name=%s, format=%s, strategy=%s",
		args.Option.BackupName, formatName(args.Discovery.Format), strategyName(args.Discovery.Strategy))

	return task.Serial("backup", children...).
		WithSetup(setup...).
		WithTeardown(teardown...).
		WithLabels(task.Labels{LabelBackupName: args.Option.BackupName}).
		WithDesc(desc), nil
}

// snapshotName is what the collection is frozen under while it is exported. Backup
// names allow a leading digit and snapshot names do not, hence the prefix; the backup
// name itself is already restricted to letters, digits and underscores.
func snapshotName(backupName string) string { return "mbk_" + backupName }

var (
	_ task.Executor  = (*clientsLeaf)(nil)
	_ task.Describer = (*clientsLeaf)(nil)
	_ task.Executor  = (*initClientsTask)(nil)
	_ task.Executor  = (*pauseGCTask)(nil)
	_ task.Executor  = (*resumeGCTask)(nil)
	_ task.Executor  = (*closeClientsTask)(nil)
	_ task.Executor  = (*writeMetaTask)(nil)
	_ task.Describer = (*writeMetaTask)(nil)
)

type clientsLeaf struct {
	desc    string
	clients task.SlotReader[*runtimeClients]
	run     func(ctx context.Context, c *runtimeClients) error
}

func (l *clientsLeaf) Describe() string { return l.desc }

func (l *clientsLeaf) Execute(ctx context.Context) error {
	c, err := l.clients.Get()
	if err != nil {
		return fmt.Errorf("backup: %w", err)
	}
	return l.run(ctx, c)
}

type initClientsTask struct {
	factory clientFactory
	out     task.SlotWriter[*runtimeClients]
}

func (t *initClientsTask) Execute(ctx context.Context) error {
	clients, err := t.factory(ctx)
	if err != nil {
		return err
	}
	t.out.Set(clients)
	return nil
}

type pauseGCTask struct {
	clients task.SlotReader[*runtimeClients]
	paused  *atomic.Bool
}

func (t *pauseGCTask) Execute(ctx context.Context) error {
	c, err := t.clients.Get()
	if err != nil {
		return fmt.Errorf("backup: %w", err)
	}
	t.paused.Store(true)
	c.gcCtrl.PauseGC(ctx)
	return nil
}

type resumeGCTask struct {
	clients task.SlotReader[*runtimeClients]
	paused  *atomic.Bool
}

func (t *resumeGCTask) Execute(ctx context.Context) error {
	if !t.paused.Load() {
		return nil
	}
	c, err := t.clients.Get()
	if err != nil {
		if errors.Is(err, task.ErrSlotUnset) {
			return nil
		}
		return fmt.Errorf("backup: %w", err)
	}
	c.gcCtrl.ResumeGC(ctx)
	return nil
}

type closeClientsTask struct {
	clients task.SlotReader[*runtimeClients]
	logger  *zap.Logger
}

func (t *closeClientsTask) Execute(context.Context) error {
	c, err := t.clients.Get()
	if err != nil {
		if errors.Is(err, task.ErrSlotUnset) {
			return nil
		}
		return fmt.Errorf("backup: %w", err)
	}
	c.close(t.logger)
	return nil
}

type writeMetaTask struct {
	backupStorage    storage.Client
	backupDir        string
	format           string
	backupIndexExtra bool
	metaBuilder      *metaBuilder
	logger           *zap.Logger
}

func (t *writeMetaTask) Describe() string {
	loc := storage.Location(t.backupStorage, t.backupDir)
	if loc == "" {
		return ""
	}
	return fmt.Sprintf("dest=%s", loc)
}

func (t *writeMetaTask) Execute(ctx context.Context) error {
	if !t.backupIndexExtra && t.format != meta.FormatSnapshot {
		if affected := t.metaBuilder.dynamicSchemaCollections(); len(affected) > 0 {
			t.logger.Warn("dynamic field not recorded, this backup cannot serve a secondary restore",
				zap.Strings("collections_with_dynamic_schema", affected),
				zap.String("reason", "index extra info is off, so there is no etcd client to read $meta with"),
				zap.String("enable_with", "--backup_index_extra, or with_index_extra in the REST create request"))
		}
	}

	t.logger.Info("start write meta")

	type metaEntry struct {
		Type mpath.MetaType
		Fn   func() ([]byte, error)
	}

	entries := []metaEntry{
		{Type: mpath.BackupMeta, Fn: t.metaBuilder.buildBackupMeta},
		{Type: mpath.CollectionMeta, Fn: t.metaBuilder.buildCollectionMeta},
	}
	// The snapshot format has no segments, so the partition and segment files have
	// nothing to hold. meta.Write makes the same call for the same reason: writing them
	// empty would add a read path through levelToTree, which derives a collection's
	// size by summing segments.
	if t.format != meta.FormatSnapshot {
		entries = append(entries,
			metaEntry{Type: mpath.PartitionMeta, Fn: t.metaBuilder.buildPartitionMeta},
			metaEntry{Type: mpath.SegmentMeta, Fn: t.metaBuilder.buildSegmentMeta})
	}
	entries = append(entries, metaEntry{Type: mpath.FullMeta, Fn: t.metaBuilder.buildFullMeta})

	for _, entry := range entries {
		data, err := entry.Fn()
		if err != nil {
			return fmt.Errorf("backup: build %s meta: %w", entry.Type, err)
		}
		err = storage.Write(ctx, t.backupStorage, mpath.MetaKey(t.backupDir, entry.Type), data)
		if err != nil {
			return fmt.Errorf("backup: write %s meta: %w", entry.Type, err)
		}
	}

	t.logger.Info("finish write meta")
	return nil
}

type milvusLister struct {
	grpc milvus.Grpc
}

func (l milvusLister) ListDatabases(ctx context.Context) ([]string, error) {
	if !l.grpc.HasFeature(milvus.MultiDatabase) {
		return []string{collref.DefaultDBName}, nil
	}
	return l.grpc.ListDatabases(ctx)
}

func (l milvusLister) ListCollections(ctx context.Context, db string) ([]string, error) {
	resp, err := l.grpc.ListCollections(ctx, db)
	if err != nil {
		return nil, err
	}
	return resp.CollectionNames, nil
}

func listDBAndNames(ctx context.Context, grpcCli milvus.Grpc, f filter.Spec, logger *zap.Logger) ([]string, []collref.Name, error) {
	dbNames, collRefs, err := f.Resolve(ctx, milvusLister{grpc: grpcCli})
	if err != nil {
		return nil, nil, fmt.Errorf("backup: resolve filter: %w", err)
	}

	logger.Info("listed collections",
		zap.Strings("db", dbNames),
		zap.Strings("colls", nameStrings(collRefs)))

	return dbNames, collRefs, nil
}

// excludeExternalColl drops external collections from collRefs. An external
// collection only maps data owned by an external source, so Milvus has no
// binlog to copy and a restore cannot rebuild it.
func excludeExternalColl(ctx context.Context, grpcCli milvus.Grpc, collRefs []collref.Name, logger *zap.Logger) ([]collref.Name, error) {
	remain := make([]collref.Name, 0, len(collRefs))
	var external []collref.Name

	for _, collRef := range collRefs {
		resp, err := grpcCli.DescribeCollection(ctx, collRef.DBName(), collRef.CollName())
		if err != nil {
			return nil, fmt.Errorf("backup: describe collection %s: %w", collRef, err)
		}

		if typeutil.IsExternalCollection(resp.GetSchema()) {
			external = append(external, collRef)
			continue
		}
		remain = append(remain, collRef)
	}

	if len(external) != 0 {
		logger.Info("skip external collections, their data is not stored in milvus",
			zap.Strings("colls", nameStrings(external)))
	}

	return remain, nil
}

func nameStrings(collRefs []collref.Name) []string {
	out := make([]string, 0, len(collRefs))
	for _, collRef := range collRefs {
		out = append(out, collRef.String())
	}
	return out
}

// TaskArgs, Task, and NewTask remain as a temporary compatibility wrapper while
// app/server/cli transition from jobstate.BackupTracker to task.Manager.
type TaskArgs struct {
	TaskID        string
	Option        Option
	MilvusStorage storage.Client
	BackupStorage storage.Client
	BackupDir     string
	Copier        storage.Copier
	Params        *cfg.Config
	Tracker       *jobstate.BackupTracker
}

type Task struct {
	args   TaskArgs
	logger *zap.Logger
}

func NewTask(args TaskArgs) *Task {
	return &Task{
		args:   args,
		logger: log.L().With(zap.String("task_id", args.TaskID)),
	}
}

var _ tasklet.Tasklet = (*Task)(nil)

// Execute runs the backup task tree and mirrors live tree snapshots into the
// legacy BackupTracker until callers migrate to task.Manager.
func (t *Task) Execute(ctx context.Context) error {
	discovery, err := Discover(ctx, t.args.Params, t.args.Option)
	if err != nil {
		return err
	}

	root, err := Plan(PlanArgs{
		TaskID:        t.args.TaskID,
		Option:        t.args.Option,
		Discovery:     discovery,
		MilvusStorage: t.args.MilvusStorage,
		BackupStorage: t.args.BackupStorage,
		BackupDir:     t.args.BackupDir,
		Copier:        t.args.Copier,
		Params:        t.args.Params,
	})
	if err != nil {
		return err
	}

	tree, err := task.NewTree(root)
	if err != nil {
		return fmt.Errorf("backup: build task tree: %w", err)
	}

	stopMirror := startTrackerMirror(tree, t.args.Tracker)
	runErr := tree.Run(ctx)
	stopMirror()

	if runErr != nil {
		return runErr
	}

	t.logger.Info("backup successfully")
	return nil
}

func startTrackerMirror(tree *task.Tree, tracker *jobstate.BackupTracker) func() {
	if tracker == nil {
		return func() {}
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				applySnapshotToTracker(tree.Snapshot(), tracker)
				return
			case <-ticker.C:
				applySnapshotToTracker(tree.Snapshot(), tracker)
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

type collSnapshotLeaves struct {
	ddl   *task.NodeSnapshot
	flush *task.NodeSnapshot
	dml   *task.NodeSnapshot
}

type backupSnapshotIndex struct {
	flushAllRunning bool
	flushAllFailed  error
	dbState         task.State
	collState       task.State
	hasCollPhase    bool
	colls           map[collref.Name]*collSnapshotLeaves
}

func (idx *backupSnapshotIndex) collEntry(collStr string) *collSnapshotLeaves {
	ref, err := collref.Parse(collStr)
	if err != nil {
		return nil
	}
	cl := idx.colls[ref]
	if cl == nil {
		cl = &collSnapshotLeaves{}
		idx.colls[ref] = cl
	}
	return cl
}

func indexBackupSnapshot(root task.NodeSnapshot) backupSnapshotIndex {
	idx := backupSnapshotIndex{colls: make(map[collref.Name]*collSnapshotLeaves)}
	var walk func(n task.NodeSnapshot)
	walk = func(n task.NodeSnapshot) {
		switch n.Labels[LabelPhase] {
		case PhaseDatabase:
			idx.dbState = n.State
		case PhaseCollection:
			idx.hasCollPhase = true
			idx.collState = n.State
		case PhaseFlush:
			if collStr := n.Labels[LabelColl]; collStr != "" {
				if cl := idx.collEntry(collStr); cl != nil {
					cp := n
					cl.flush = &cp
				}
			} else {
				if n.State == task.StateRunning {
					idx.flushAllRunning = true
				}
				if n.State == task.StateFailed {
					idx.flushAllFailed = n.Error
				}
			}
		case PhaseDDL:
			if cl := idx.collEntry(n.Labels[LabelColl]); cl != nil {
				cp := n
				cl.ddl = &cp
			}
		case PhaseDML:
			if cl := idx.collEntry(n.Labels[LabelColl]); cl != nil {
				cp := n
				cl.dml = &cp
			}
		}
		for _, child := range n.Children {
			walk(child)
		}
	}
	walk(root)
	return idx
}

func applySnapshotToTracker(root task.NodeSnapshot, tracker *jobstate.BackupTracker) {
	idx := indexBackupSnapshot(root)
	if idx.hasCollPhase && idx.collState != task.StatePending {
		tracker.SetCollectionExecuting(jobstate.BackupUnitBytes)
	} else if idx.dbState != task.StatePending {
		tracker.SetDatabaseExecuting()
	}

	for ref, cl := range idx.colls {
		applyCollToTracker(ref, cl, idx.flushAllRunning, idx.flushAllFailed, tracker)
	}
}

func applyCollToTracker(ref collref.Name, cl *collSnapshotLeaves, flushAllRunning bool, flushAllFailed error, tracker *jobstate.BackupTracker) {
	if cl.ddl != nil {
		ddlTr := tracker.NewCollDDLTracker(ref)
		switch cl.ddl.State {
		case task.StateRunning:
			ddlTr.SetExecuting()
		case task.StateSucceeded:
			ddlTr.SetSuccess()
		case task.StateFailed, task.StateCanceled:
			if cl.ddl.Error != nil {
				ddlTr.SetFail(cl.ddl.Error)
			}
		}
	}
	if cl.dml == nil {
		return
	}

	dmlTr := tracker.NewCollDMLTracker(ref)
	switch cl.dml.State {
	case task.StatePending:
		switch {
		case flushAllFailed != nil:
			dmlTr.SetFail(flushAllFailed)
		case cl.flush != nil && cl.flush.State == task.StateFailed && cl.flush.Error != nil:
			dmlTr.SetFail(cl.flush.Error)
		case flushAllRunning || (cl.flush != nil && cl.flush.State == task.StateRunning):
			dmlTr.SetFlushing()
		}
	case task.StateRunning:
		if cl.dml.Meter != nil && cl.dml.Meter.TotalExact {
			done := cl.dml.Meter.Done
			dmlTr.SetCopiedSource(func() int64 { return done })
			dmlTr.SetExecuting(cl.dml.Meter.Total)
		} else {
			dmlTr.SetPrepare()
		}
	case task.StateSucceeded:
		if cl.dml.Meter != nil {
			done := cl.dml.Meter.Done
			dmlTr.SetCopiedSource(func() int64 { return done })
			dmlTr.SetExecuting(cl.dml.Meter.Total)
		}
		dmlTr.SetSuccess()
	case task.StateFailed, task.StateCanceled:
		if cl.dml.Error != nil {
			dmlTr.SetFail(cl.dml.Error)
		}
	}
}
