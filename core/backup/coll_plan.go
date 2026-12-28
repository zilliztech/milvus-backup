package backup

import (
	"context"
	"encoding/base64"
	"fmt"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/pbconv"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// Strategy decides when the backup's point-in-time boundary is established: when,
// if at all, data is flushed before it is captured. What carries the captured
// data is the format, a separate axis the task resolves at start.
//
//go:generate stringer -type=Strategy
type Strategy int

const (
	StrategyAuto Strategy = iota
	StrategyMetaOnly
	StrategySkipFlush
	StrategyBulkFlush
	StrategySerialFlush
)

func strategyName(s Strategy) string {
	switch s {
	case StrategyMetaOnly:
		return "meta_only"
	case StrategySkipFlush:
		return "skip_flush"
	case StrategyBulkFlush:
		return "bulk_flush"
	case StrategySerialFlush:
		return "serial_flush"
	default:
		return "auto"
	}
}

// Format is what artifact carries the backup's data: binlog files copied by
// milvus-backup, or a bundle Milvus exports from a snapshot. Both default to auto
// and resolve against the server at task start.
//
//go:generate stringer -type=Format
type Format int

const (
	FormatAuto Format = iota
	FormatBinlog
	FormatSnapshot
)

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

var (
	_ task.Executor = (*flushCollTask)(nil)
	_ task.Executor = (*flushAllTask)(nil)
)

// flushCollTask flushes one collection and records its channel checkpoints
// before the collection's data leaf runs in SerialFlush mode.
type flushCollTask struct {
	collRef     collref.Name
	clients     task.SlotReader[*runtimeClients]
	metaBuilder *metaBuilder
	logger      *zap.Logger
}

func newFlushCollTask(collRef collref.Name, args collTaskArgs) *flushCollTask {
	return &flushCollTask{
		collRef:     collRef,
		clients:     args.Clients,
		metaBuilder: args.MetaBuilder,
		logger:      log.With(zap.String("task_id", args.TaskID), zap.String("coll", collRef.String())),
	}
}

func (t *flushCollTask) Execute(ctx context.Context) error {
	c, err := t.clients.Get()
	if err != nil {
		return fmt.Errorf("backup: %w", err)
	}

	t.logger.Info("start flush collection")
	start := time.Now()
	resp, err := c.grpc.Flush(ctx, t.collRef.DBName(), t.collRef.CollName())
	if err != nil {
		return fmt.Errorf("backup: flush collection %w", err)
	}
	t.logger.Info("flush collection done", zap.Any("resp", resp), zap.Duration("cost", time.Since(start)))

	channelCP := make(map[string]string, len(resp.GetChannelCps()))
	var maxChannelTS uint64
	for vch, checkpoint := range resp.GetChannelCps() {
		cp, err := pbconv.Base64MsgPosition(checkpoint)
		if err != nil {
			return fmt.Errorf("backup: encode msg position %w", err)
		}
		channelCP[vch] = cp
		maxChannelTS = max(maxChannelTS, checkpoint.GetTimestamp())
	}

	t.metaBuilder.addPOS(t.collRef, channelCP, maxChannelTS, uint64(resp.GetCollSealTimes()[t.collRef.CollName()]))
	return nil
}

// flushAllTask seals every collection in the cluster in one RPC and records
// cluster channels and flush messages before BulkFlush DML leaves launch.
type flushAllTask struct {
	clients     task.SlotReader[*runtimeClients]
	metaBuilder *metaBuilder
	logger      *zap.Logger
}

func newFlushAllTask(args collTaskArgs) *flushAllTask {
	return &flushAllTask{
		clients:     args.Clients,
		metaBuilder: args.MetaBuilder,
		logger:      log.With(zap.String("task_id", args.TaskID)),
	}
}

func (t *flushAllTask) Execute(ctx context.Context) error {
	c, err := t.clients.Get()
	if err != nil {
		return fmt.Errorf("backup: %w", err)
	}

	t.logger.Info("start flush all")
	start := time.Now()
	resp, err := c.grpc.FlushAll(ctx)
	if err != nil {
		return fmt.Errorf("backup: flush all %w", err)
	}
	t.logger.Info("flush all done", zap.Any("resp", resp), zap.Duration("cost", time.Since(start)))

	pchs := resp.GetClusterInfo().GetPchannels()
	cch := resp.GetClusterInfo().GetCchannel()

	flushAllMsg := make(map[string]string, len(resp.GetFlushAllMsgs()))
	for pch, msg := range resp.GetFlushAllMsgs() {
		byts, err := proto.Marshal(msg)
		if err != nil {
			return fmt.Errorf("backup: marshal flush all msg %w", err)
		}
		flushAllMsg[pch] = base64.StdEncoding.EncodeToString(byts)
	}

	t.metaBuilder.setClusterInfoAndTSS(cch, pchs, flushAllMsg)
	return nil
}
