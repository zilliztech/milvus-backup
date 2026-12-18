package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// DeletePrefixOpt configures a prefix deletion task and plan.
type DeletePrefixOpt struct {
	Cli    Client
	Prefix string

	// Sem bounds in-flight delete requests (per-key DeleteObject fan-out and
	// batch DeleteObjects RPCs). When nil, a private semaphore of capacity
	// _deleteConcurrent (10) is used.
	Sem *semaphore.Weighted
}

var (
	_ task.Executor = (*DeletePrefixTask)(nil)
	_ task.Metered  = (*DeletePrefixTask)(nil)
	_ task.Executor = (*cleanEmptyDirsTask)(nil)
)

// DeletePrefixTask discovers and deletes all objects under a storage prefix
// while exposing live object counts through task.Metered.
type DeletePrefixTask struct {
	cli    Client
	prefix string
	sem    *semaphore.Weighted

	discovered  atomic.Int64
	deleted     atomic.Int64
	listingDone atomic.Bool

	logger *zap.Logger
}

// NewDeletePrefixTask constructs a DeletePrefixTask from opt.
func NewDeletePrefixTask(opt DeletePrefixOpt) *DeletePrefixTask {
	sem := opt.Sem
	if sem == nil {
		sem = semaphore.NewWeighted(_deleteConcurrent)
	}
	return &DeletePrefixTask{
		cli:    opt.Cli,
		prefix: opt.Prefix,
		sem:    sem,
		logger: log.L().With(zap.String("prefix", opt.Prefix)),
	}
}

// DeletePrefixPlan returns a task Node rooted at name that removes every
// object under opt.Prefix. Flat object stores produce a single Metered leaf;
// LocalClient chains a fast empty-directory cleanup leaf behind the object
// deletion barrier.
func DeletePrefixPlan(name string, opt DeletePrefixOpt) task.Node {
	delTask := NewDeletePrefixTask(opt)
	if lc, ok := opt.Cli.(*LocalClient); ok && lc != nil {
		return task.Serial(name,
			task.Leaf("delete-objects", delTask),
			task.Leaf("clean-empty-dirs", newCleanEmptyDirsTask(lc, opt.Prefix)),
		)
	}
	return task.Leaf(name, delTask)
}

type cleanEmptyDirsTask struct {
	cli    *LocalClient
	prefix string
	logger *zap.Logger
}

func newCleanEmptyDirsTask(cli *LocalClient, prefix string) *cleanEmptyDirsTask {
	return &cleanEmptyDirsTask{
		cli:    cli,
		prefix: prefix,
		logger: log.L().With(zap.String("prefix", prefix)),
	}
}

func (t *cleanEmptyDirsTask) Execute(ctx context.Context) error {
	if t.prefix == "" {
		return errors.New("storage: delete prefix: prefix is empty")
	}
	t.logger.Debug("clean empty directories")
	if err := t.cli.cleanEmptyPrefix(ctx, t.prefix); err != nil {
		return fmt.Errorf("storage: delete prefix clean empty dirs: %w", err)
	}
	return nil
}

// Meter reports live object discovery, deletion counts, and current sub-stage.
func (t *DeletePrefixTask) Meter() task.Meter {
	done := t.deleted.Load()
	exact := t.listingDone.Load()
	total := max(t.discovered.Load(), done)
	phase := "listing objects"
	if exact {
		phase = "deleting objects"
	}
	return task.Meter{
		Unit:       task.UnitObjects,
		Done:       done,
		Total:      total,
		TotalExact: exact,
		Phase:      phase,
	}
}

// Execute runs an unthrottled counting listing alongside the deletion stream so
// the progress denominator locks in early without waiting on delete backpressure.
func (t *DeletePrefixTask) Execute(ctx context.Context) error {
	if t.cli == nil {
		return errors.New("storage: delete prefix: nil client")
	}
	if t.prefix == "" {
		return errors.New("storage: delete prefix: prefix is empty")
	}

	t.reset()

	g, subCtx := errgroup.WithContext(ctx)
	g.Go(func() error { return t.countObjects(subCtx) })
	g.Go(func() error { return t.deleteObjects(subCtx) })

	return g.Wait()
}

func (t *DeletePrefixTask) reset() {
	t.discovered.Store(0)
	t.deleted.Store(0)
	t.listingDone.Store(false)
}

func (t *DeletePrefixTask) countObjects(ctx context.Context) error {
	for _, err := range t.cli.NewObjectIter(ctx, t.prefix, true) {
		if err != nil {
			return fmt.Errorf("storage: count prefix objects: %w", err)
		}
		t.discovered.Add(1)
	}
	t.listingDone.Store(true)
	return nil
}

func (t *DeletePrefixTask) deleteObjects(ctx context.Context) error {
	if bd, ok := t.cli.(batchDeleter); ok {
		switch err := t.deleteInBatches(ctx, bd); {
		case err == nil:
			return nil
		case errors.Is(err, errBatchDeleteUnsupported):
			t.logger.Warn("multi-object delete unsupported, degrade to per-key deletion", zap.Error(err))
		default:
			return err
		}
	}

	return t.deletePerKey(ctx)
}

// deleteInBatches streams the prefix into DeleteObjects requests sequentially:
// one batched request deletes up to 1000 keys on S3 (256 on Azure), so keeping
// one batch per prefix in flight avoids single-prefix rate-limit spikes while
// still respecting Sem across concurrent tasks.
func (t *DeletePrefixTask) deleteInBatches(ctx context.Context, bd batchDeleter) error {
	batchSize := bd.DeleteObjectsBatchSize()
	batch := make([]string, 0, batchSize)
	for attr, err := range t.cli.NewObjectIter(ctx, t.prefix, true) {
		if err != nil {
			return fmt.Errorf("storage: delete prefix iter object: %w", err)
		}
		if !strings.HasPrefix(attr.Key, t.prefix) {
			return fmt.Errorf("storage: delete prefix key %s not under prefix %s", attr.Key, t.prefix)
		}

		batch = append(batch, attr.Key)
		if len(batch) == batchSize {
			if err := t.deleteBatch(ctx, bd, batch); err != nil {
				return err
			}
			batch = make([]string, 0, batchSize)
		}
	}
	if len(batch) == 0 {
		return nil
	}

	return t.deleteBatch(ctx, bd, batch)
}

func (t *DeletePrefixTask) deleteBatch(ctx context.Context, bd batchDeleter, keys []string) error {
	if err := t.sem.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("storage: delete prefix acquire semaphore: %w", err)
	}
	defer t.sem.Release(1)

	t.logger.Debug("delete objects", zap.Int("count", len(keys)))
	if err := bd.DeleteObjects(ctx, keys); err != nil {
		return fmt.Errorf("storage: delete prefix: %w", err)
	}
	t.deleted.Add(int64(len(keys)))

	return nil
}

func (t *DeletePrefixTask) deletePerKey(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, subCtx := errgroup.WithContext(ctx)

	var loopErr error
	for attr, err := range t.cli.NewObjectIter(ctx, t.prefix, true) {
		if err != nil {
			loopErr = fmt.Errorf("storage: delete prefix iter object: %w", err)
			break
		}
		if !strings.HasPrefix(attr.Key, t.prefix) {
			loopErr = fmt.Errorf("storage: delete prefix key %s not under prefix %s", attr.Key, t.prefix)
			break
		}

		if err := t.sem.Acquire(ctx, 1); err != nil {
			loopErr = fmt.Errorf("storage: delete prefix acquire semaphore: %w", err)
			break
		}
		g.Go(func() error {
			defer t.sem.Release(1)

			t.logger.Debug("delete object", zap.String("key", attr.Key))
			if err := t.cli.DeleteObject(subCtx, attr.Key); err != nil {
				return err
			}
			t.deleted.Add(1)
			return nil
		})
	}

	if loopErr != nil {
		cancel()
	}

	waitErr := g.Wait()
	if loopErr != nil {
		return loopErr
	}
	if waitErr != nil {
		return fmt.Errorf("storage: delete prefix: %w", waitErr)
	}

	return nil
}
