package backup

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/task"
)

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

var (
	_ task.Executor  = (*clientsLeaf)(nil)
	_ task.Describer = (*clientsLeaf)(nil)
	_ task.Executor  = (*initClientsTask)(nil)
	_ task.Executor  = (*pauseGCTask)(nil)
	_ task.Executor  = (*resumeGCTask)(nil)
	_ task.Executor  = (*closeClientsTask)(nil)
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
