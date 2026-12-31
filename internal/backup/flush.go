package backup

import (
	"context"
	"encoding/base64"
	"fmt"
	"time"

	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/pbconv"
	"github.com/zilliztech/milvus-backup/internal/task"
)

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
