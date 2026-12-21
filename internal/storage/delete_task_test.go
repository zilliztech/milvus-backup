package storage

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/task"
)

type stubDeleteClient struct {
	Client

	objs     []ObjectAttr
	iterFn   func(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error]
	deleteFn func(ctx context.Context, key string) error

	iterCalls   atomic.Int64
	mu          sync.Mutex
	deletedKeys []string
}

func (s *stubDeleteClient) NewObjectIter(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
	s.iterCalls.Add(1)
	if s.iterFn != nil {
		return s.iterFn(ctx, prefix, recursive)
	}
	return func(yield func(ObjectAttr, error) bool) {
		for _, obj := range s.objs {
			if !yield(obj, nil) {
				return
			}
		}
	}
}

func (s *stubDeleteClient) DeleteObject(ctx context.Context, key string) error {
	s.mu.Lock()
	s.deletedKeys = append(s.deletedKeys, key)
	s.mu.Unlock()
	if s.deleteFn != nil {
		return s.deleteFn(ctx, key)
	}
	return nil
}

func (s *stubDeleteClient) recordedDeletedKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.deletedKeys...)
}

type stubBatchClient struct {
	*stubDeleteClient

	batchSize       int
	deleteObjectsFn func(ctx context.Context, keys []string) error

	mu      sync.Mutex
	batches [][]string
}

var _ batchDeleter = (*stubBatchClient)(nil)

func newStubBatchClient(objs []ObjectAttr, batchSize int) *stubBatchClient {
	return &stubBatchClient{
		stubDeleteClient: &stubDeleteClient{objs: objs},
		batchSize:        batchSize,
	}
}

func (m *stubBatchClient) DeleteObjects(ctx context.Context, keys []string) error {
	m.mu.Lock()
	m.batches = append(m.batches, append([]string(nil), keys...))
	m.mu.Unlock()
	if m.deleteObjectsFn != nil {
		return m.deleteObjectsFn(ctx, keys)
	}
	return nil
}

func (m *stubBatchClient) DeleteObjectsBatchSize() int { return m.batchSize }

func (m *stubBatchClient) recordedBatches() [][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]string(nil), m.batches...)
}

func TestDeletePrefixTaskValidation(t *testing.T) {
	var typedNilLocal *localClient

	nilCliTree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Prefix: "a/b/"}))
	require.NoError(t, err)
	assert.ErrorContains(t, nilCliTree.Run(context.Background()), "nil client")

	typedNilTree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: typedNilLocal, Prefix: "a/b/"}))
	require.NoError(t, err)
	assert.Empty(t, typedNilTree.Snapshot().Children)

	dt := newDeletePrefixTask(DeletePrefixOpt{Prefix: "a/b/"})
	dt.deleted.Store(10)
	dt.discovered.Store(4)
	assert.Equal(t, task.Meter{
		Unit:       task.UnitObjects,
		Done:       10,
		Total:      10,
		TotalExact: false,
		Phase:      "listing objects",
	}, dt.Meter())
	dt.listingDone.Store(true)
	assert.Equal(t, "deleting objects", dt.Meter().Phase)

	cli := &stubDeleteClient{}
	emptyPrefixTree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli}))
	require.NoError(t, err)
	assert.ErrorContains(t, emptyPrefixTree.Run(context.Background()), "prefix is empty")
}

func TestDeletePrefixPlanPerKeyAndConcurrencyBound(t *testing.T) {
	objs := []ObjectAttr{
		{Key: "a/b/1", Length: 1},
		{Key: "a/b/2", Length: 1},
		{Key: "a/b/3", Length: 1},
		{Key: "a/b/4", Length: 1},
	}

	var inFlight, peak atomic.Int64
	cli := &stubDeleteClient{
		objs: objs,
		deleteFn: func(context.Context, string) error {
			cur := inFlight.Add(1)
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			inFlight.Add(-1)
			return nil
		},
	}

	tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{
		Cli:    cli,
		Prefix: "a/b/",
		Sem:    semaphore.NewWeighted(2),
	}))
	require.NoError(t, err)

	// Flat storage produces a 1-node tree.
	assert.Empty(t, tree.Snapshot().Children)

	require.NoError(t, tree.Run(context.Background()))
	assert.EqualValues(t, 2, cli.iterCalls.Load())
	assert.ElementsMatch(t, []string{"a/b/1", "a/b/2", "a/b/3", "a/b/4"}, cli.recordedDeletedKeys())
	assert.LessOrEqual(t, peak.Load(), int64(2))

	snap := tree.Snapshot()
	assert.Equal(t, task.StateSucceeded, snap.State)
	require.NotNil(t, snap.Meter)
	assert.Equal(t, task.Meter{
		Unit:       task.UnitObjects,
		Done:       4,
		Total:      4,
		TotalExact: true,
	}, *snap.Meter)
}

func TestDeletePrefixPlanBatchAndDegrade(t *testing.T) {
	objs := []ObjectAttr{
		{Key: "a/b/c", Length: 1},
		{Key: "a/b/d", Length: 2},
		{Key: "a/b/e", Length: 3},
	}

	t.Run("BatchPathDeletesWithoutPerKeyCalls", func(t *testing.T) {
		cli := newStubBatchClient(objs, 2)

		tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli, Prefix: "a/b/"}))
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))

		assert.EqualValues(t, 2, cli.iterCalls.Load())
		assert.Empty(t, cli.recordedDeletedKeys())
		assert.ElementsMatch(t, [][]string{{"a/b/c", "a/b/d"}, {"a/b/e"}}, cli.recordedBatches())
		snap := tree.Snapshot()
		require.NotNil(t, snap.Meter)
		assert.EqualValues(t, 3, snap.Meter.Done)
		assert.EqualValues(t, 3, snap.Meter.Total)
		assert.True(t, snap.Meter.TotalExact)
	})

	t.Run("NotImplementedDegradesToPerKey", func(t *testing.T) {
		cli := newStubBatchClient(objs, 1000)
		cli.deleteObjectsFn = func(context.Context, []string) error {
			return fmt.Errorf("%w: %w", errBatchDeleteUnsupported, assert.AnError)
		}

		tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli, Prefix: "a/b/"}))
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))

		assert.EqualValues(t, 3, cli.iterCalls.Load())
		assert.ElementsMatch(t, []string{"a/b/c", "a/b/d", "a/b/e"}, cli.recordedDeletedKeys())
		snap := tree.Snapshot()
		require.NotNil(t, snap.Meter)
		assert.EqualValues(t, 3, snap.Meter.Done)
	})

	t.Run("BatchFailureDoesNotDegrade", func(t *testing.T) {
		cli := newStubBatchClient(objs, 1000)
		boom := errors.New("access denied")
		cli.deleteObjectsFn = func(context.Context, []string) error {
			return boom
		}

		tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli, Prefix: "a/b/"}))
		require.NoError(t, err)
		assert.ErrorIs(t, tree.Run(context.Background()), boom)
		assert.EqualValues(t, 2, cli.iterCalls.Load())
		assert.Empty(t, cli.recordedDeletedKeys())
	})
}

func TestDeletePrefixPlanLocalStorageAppendsCleanNode(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cli := &localClient{}

	targetDir := filepath.Join(root, "backup_local")
	siblingDir := filepath.Join(root, "backup_keep")
	for _, key := range []string{
		filepath.Join(targetDir, "meta", "full_meta.json"),
		filepath.Join(targetDir, "binlogs", "1", "2", "seg1"),
		filepath.Join(siblingDir, "meta", "full_meta.json"),
	} {
		require.NoError(t, os.MkdirAll(filepath.Dir(key), 0o755))
		require.NoError(t, os.WriteFile(key, []byte("payload"), 0o644))
	}

	tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{
		Cli:    cli,
		Prefix: targetDir + string(os.PathSeparator),
	}))
	require.NoError(t, err)

	// Local storage produces a 2-node Serial subtree.
	before := tree.Snapshot()
	require.Len(t, before.Children, 2)
	assert.Equal(t, "delete-objects", before.Children[0].Name)
	assert.Equal(t, "clean-empty-dirs", before.Children[1].Name)

	require.NoError(t, tree.Run(ctx))
	assert.NoDirExists(t, targetDir)
	assert.DirExists(t, siblingDir)

	after := tree.Snapshot()
	assert.Equal(t, task.StateSucceeded, after.State)
	require.NotNil(t, after.Meter)
	assert.EqualValues(t, 2, after.Meter.Done)
	assert.EqualValues(t, 2, after.Meter.Total)
	assert.True(t, after.Meter.TotalExact)
}

func TestDeletePrefixTaskStopsInFlightDeletesOnListingError(t *testing.T) {
	deleteStarted := make(chan struct{})
	inFlightCanceled := make(chan struct{})

	seq := func(yield func(ObjectAttr, error) bool) {
		if !yield(ObjectAttr{Key: "a/b/first", Length: 1}, nil) {
			return
		}
		<-deleteStarted
		yield(ObjectAttr{}, errors.New("connection reset"))
	}

	cli := &stubDeleteClient{
		iterFn: func(context.Context, string, bool) iter.Seq2[ObjectAttr, error] {
			return seq
		},
		deleteFn: func(ctx context.Context, _ string) error {
			close(deleteStarted)
			<-ctx.Done()
			close(inFlightCanceled)
			return ctx.Err()
		},
	}

	tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli, Prefix: "a/b/"}))
	require.NoError(t, err)
	assert.ErrorContains(t, tree.Run(context.Background()), "connection reset")
	assert.EqualValues(t, 2, cli.iterCalls.Load())
	assert.Equal(t, []string{"a/b/first"}, cli.recordedDeletedKeys())

	select {
	case <-inFlightCanceled:
	default:
		assert.Fail(t, "returned without canceling in-flight DeleteObject")
	}
}

func TestDeletePrefix(t *testing.T) {
	t.Run("StopsInflightDeletesOnIterError", func(t *testing.T) {
		released := make(chan struct{})
		var once sync.Once
		cli := &stubDeleteClient{
			iterFn: func(context.Context, string, bool) iter.Seq2[ObjectAttr, error] {
				return func(yield func(ObjectAttr, error) bool) {
					if !yield(ObjectAttr{Key: "a/b/c", Length: 1}, nil) {
						return
					}
					yield(ObjectAttr{}, assert.AnError)
				}
			},
			deleteFn: func(ctx context.Context, key string) error {
				assert.Equal(t, "a/b/c", key)
				<-ctx.Done()
				once.Do(func() { close(released) })
				return ctx.Err()
			},
		}

		err := DeletePrefix(context.Background(), cli, "a/b")
		assert.Error(t, err)

		select {
		case <-released:
		default:
			assert.Fail(t, "DeletePrefix returned without stopping the in-flight delete")
		}
	})

	t.Run("EmptyPrefix", func(t *testing.T) {
		cli := &stubDeleteClient{}
		assert.Error(t, DeletePrefix(context.Background(), cli, ""))
		assert.Error(t, DeletePrefix(context.Background(), nil, "a/b"))
	})
}
