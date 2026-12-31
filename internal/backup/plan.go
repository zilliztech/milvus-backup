package backup

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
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

// concurrencyThrottling:
// DMLSem (tree-level rank 1) and SegSem (leaf-internal) form a two-level
// semaphore hierarchy (collection data -> segment), with storage.Copier's
// internal concurrency sitting strictly beneath SegSem.
// Always acquire strictly top-down: DMLSem -> SegSem -> Copier.
// Always release strictly bottom-up: Copier -> SegSem -> DMLSem.
// HeadSem bounds snapshot-format HeadObject size probes beneath DMLSem and
// never nests with SegSem or Copier.
// DDLSem stands on a sibling branch orthogonal to DMLSem: a DDL leaf runs a
// handful of metadata RPCs and holds no lower semaphore.
type concurrencyThrottling struct {
	CollConcurrency int
	DDLSem          *task.Sem
	DMLSem          *task.Sem
	SegSem          *semaphore.Weighted
	HeadSem         *semaphore.Weighted
}

type collTaskArgs struct {
	TaskID string

	Clients task.SlotReader[*runtimeClients]

	MilvusStorage  storage.Client
	MilvusRootPath string
	BackupStorage  storage.Client
	BackupDir      string
	Copier         storage.Copier

	Throttling concurrencyThrottling

	MetaBuilder *metaBuilder
}

// dataTaskFactory builds the per-collection data executor for the resolved
// format. The tree builders call it instead of constructing a DML task
// themselves, so one flush topology runs whichever artifact the format selects.
type dataTaskFactory func(collRef collref.Name, args collTaskArgs) task.Executor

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
				return newRBACTask(args.TaskID, mb, c.grpc).Execute(ctx)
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

// buildCollectionNode builds the static collection-phase subtree for strategy.
// Returns (nil, nil) when there are no collections and the strategy performs no
// cluster-wide work (MetaOnly, SkipFlush, SerialFlush). BulkFlush still mounts
// flush-all even with zero collections so cluster channel checkpoints are recorded.
func buildCollectionNode(strategy Strategy, dataStep string, collRefs []collref.Name, args collTaskArgs, newData dataTaskFactory) (task.Node, error) {
	switch strategy {
	case StrategyMetaOnly:
		ddl := buildDDLBranch(collRefs, args)
		if ddl == nil {
			return nil, nil
		}
		return task.Parallel("collections", ddl).WithLabels(task.Labels{LabelPhase: PhaseCollection}), nil

	case StrategySkipFlush:
		if len(collRefs) == 0 {
			return nil, nil
		}
		ddl := buildDDLBranch(collRefs, args)
		dml := buildDMLBranch("dml", collRefs, args, newData)
		return task.Parallel("collections", ddl, dml).WithLabels(task.Labels{LabelPhase: PhaseCollection}), nil

	case StrategyBulkFlush:
		flushLeaf := task.Leaf("flush-all", newFlushAllTask(args)).
			WithSlow().
			WithLabels(task.Labels{LabelPhase: PhaseFlush})
		dmlChildren := []task.Node{flushLeaf}
		if copyNode := buildDMLBranch(dataStep, collRefs, args, newData); copyNode != nil {
			dmlChildren = append(dmlChildren, copyNode)
		}
		dmlBranch := task.Serial("dml", dmlChildren...)

		var branches []task.Node
		if ddl := buildDDLBranch(collRefs, args); ddl != nil {
			branches = append(branches, ddl)
		}
		branches = append(branches, dmlBranch)
		return task.Parallel("collections", branches...).WithLabels(task.Labels{LabelPhase: PhaseCollection}), nil

	case StrategySerialFlush:
		if len(collRefs) == 0 {
			return nil, nil
		}
		ddl := buildDDLBranch(collRefs, args)
		chains := make([]task.Node, 0, len(collRefs))
		for _, collRef := range collRefs {
			collName := collRef.String()
			chain := task.Serial("coll:"+collName,
				task.Leaf("flush", newFlushCollTask(collRef, args)).
					WithSlow().
					WithLabels(task.Labels{LabelColl: collName, LabelPhase: PhaseFlush}),
				task.Leaf(dataStep, newData(collRef, args)).
					WithLabels(task.Labels{LabelColl: collName, LabelPhase: PhaseDML}),
			).WithLabels(task.Labels{LabelColl: collName})
			chains = append(chains, chain)
		}
		dml := task.Parallel("dml", chains...).WithSem(args.Throttling.DMLSem)
		if args.Throttling.CollConcurrency > 0 {
			dml.WithDesc(fmt.Sprintf("concurrency=%d", args.Throttling.CollConcurrency))
		}
		return task.Parallel("collections", ddl, dml).WithLabels(task.Labels{LabelPhase: PhaseCollection}), nil

	default:
		return nil, fmt.Errorf("backup: unsupported strategy: %s", strategy)
	}
}

func buildDDLBranch(collRefs []collref.Name, args collTaskArgs) task.Node {
	if len(collRefs) == 0 {
		return nil
	}
	leaves := make([]task.Node, 0, len(collRefs))
	for _, collRef := range collRefs {
		collName := collRef.String()
		leaves = append(leaves, task.Leaf("coll:"+collName, newCollDDLTask(collRef, args)).
			WithLabels(task.Labels{LabelColl: collName, LabelPhase: PhaseDDL}))
	}
	node := task.Parallel("ddl", leaves...).WithSem(args.Throttling.DDLSem)
	if args.Throttling.CollConcurrency > 0 {
		node.WithDesc(fmt.Sprintf("concurrency=%d", args.Throttling.CollConcurrency))
	}
	return node
}

func buildDMLBranch(name string, collRefs []collref.Name, args collTaskArgs, newData dataTaskFactory) task.Node {
	if len(collRefs) == 0 {
		return nil
	}
	leaves := make([]task.Node, 0, len(collRefs))
	for _, collRef := range collRefs {
		collName := collRef.String()
		leaves = append(leaves, task.Leaf("coll:"+collName, newData(collRef, args)).
			WithLabels(task.Labels{LabelColl: collName, LabelPhase: PhaseDML}))
	}
	node := task.Parallel(name, leaves...).WithSem(args.Throttling.DMLSem)
	if args.Throttling.CollConcurrency > 0 {
		node.WithDesc(fmt.Sprintf("concurrency=%d", args.Throttling.CollConcurrency))
	}
	return node
}
