package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/task"
)

type mockBatchClient struct {
	*MockClient

	batchSize       int
	deleteObjectsFn func(ctx context.Context, keys []string) error

	mu      sync.Mutex
	batches [][]string
}

var _ batchDeleter = (*mockBatchClient)(nil)

func newMockBatchClient(t *testing.T, batchSize int) *mockBatchClient {
	return &mockBatchClient{MockClient: NewMockClient(t), batchSize: batchSize}
}

func (m *mockBatchClient) DeleteObjects(ctx context.Context, keys []string) error {
	m.mu.Lock()
	m.batches = append(m.batches, append([]string(nil), keys...))
	m.mu.Unlock()
	if m.deleteObjectsFn != nil {
		return m.deleteObjectsFn(ctx, keys)
	}
	return nil
}

func (m *mockBatchClient) DeleteObjectsBatchSize() int { return m.batchSize }

func (m *mockBatchClient) recordedBatches() [][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]string(nil), m.batches...)
}

func TestDeletePrefixTaskValidation(t *testing.T) {
	var typedNilLocal *LocalClient

	nilCliTree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Prefix: "a/b/"}))
	require.NoError(t, err)
	assert.ErrorContains(t, nilCliTree.Run(context.Background()), "nil client")

	typedNilTree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: typedNilLocal, Prefix: "a/b/"}))
	require.NoError(t, err)
	assert.Empty(t, typedNilTree.Snapshot().Children)

	dt := NewDeletePrefixTask(DeletePrefixOpt{Prefix: "a/b/"})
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

	cli := NewMockClient(t)
	emptyPrefixTree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli}))
	require.NoError(t, err)
	assert.ErrorContains(t, emptyPrefixTree.Run(context.Background()), "prefix is empty")
}

func TestDeletePrefixPlanPerKeyAndConcurrencyBound(t *testing.T) {
	cli := NewMockClient(t)
	objs := []ObjectAttr{
		{Key: "a/b/1", Length: 1},
		{Key: "a/b/2", Length: 1},
		{Key: "a/b/3", Length: 1},
		{Key: "a/b/4", Length: 1},
	}

	cli.EXPECT().
		NewObjectIter(mock.Anything, "a/b/", true).
		Return(NewMockObjectIterator(objs)).
		Times(2)

	var inFlight, peak atomic.Int64
	for _, obj := range objs {
		cli.EXPECT().
			DeleteObject(mock.Anything, obj.Key).
			RunAndReturn(func(context.Context, string) error {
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
			})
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
		cli := newMockBatchClient(t, 2)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b/", true).
			Return(NewMockObjectIterator(objs)).
			Times(2)

		tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli, Prefix: "a/b/"}))
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))

		assert.ElementsMatch(t, [][]string{{"a/b/c", "a/b/d"}, {"a/b/e"}}, cli.recordedBatches())
		snap := tree.Snapshot()
		require.NotNil(t, snap.Meter)
		assert.EqualValues(t, 3, snap.Meter.Done)
		assert.EqualValues(t, 3, snap.Meter.Total)
		assert.True(t, snap.Meter.TotalExact)
	})

	t.Run("NotImplementedDegradesToPerKey", func(t *testing.T) {
		cli := newMockBatchClient(t, 1000)
		cli.deleteObjectsFn = func(context.Context, []string) error {
			return fmt.Errorf("%w: %w", errBatchDeleteUnsupported, assert.AnError)
		}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b/", true).
			Return(NewMockObjectIterator(objs)).
			Times(3)
		for _, obj := range objs {
			cli.EXPECT().DeleteObject(mock.Anything, obj.Key).Return(nil).Once()
		}

		tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli, Prefix: "a/b/"}))
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))

		snap := tree.Snapshot()
		require.NotNil(t, snap.Meter)
		assert.EqualValues(t, 3, snap.Meter.Done)
	})

	t.Run("BatchFailureDoesNotDegrade", func(t *testing.T) {
		cli := newMockBatchClient(t, 1000)
		boom := errors.New("access denied")
		cli.deleteObjectsFn = func(context.Context, []string) error {
			return boom
		}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b/", true).
			Return(NewMockObjectIterator(objs)).
			Times(2)

		tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli, Prefix: "a/b/"}))
		require.NoError(t, err)
		assert.ErrorIs(t, tree.Run(context.Background()), boom)
	})
}

func TestDeletePrefixPlanLocalStorageAppendsCleanNode(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cli := &LocalClient{}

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
	cli := NewMockClient(t)

	deleteStarted := make(chan struct{})
	inFlightCanceled := make(chan struct{})
	cli.EXPECT().
		DeleteObject(mock.Anything, "a/b/first").
		RunAndReturn(func(ctx context.Context, _ string) error {
			close(deleteStarted)
			<-ctx.Done()
			close(inFlightCanceled)
			return ctx.Err()
		}).
		Once()

	seq := func(yield func(ObjectAttr, error) bool) {
		if !yield(ObjectAttr{Key: "a/b/first", Length: 1}, nil) {
			return
		}
		<-deleteStarted
		yield(ObjectAttr{}, errors.New("connection reset"))
	}
	cli.EXPECT().
		NewObjectIter(mock.Anything, "a/b/", true).
		Return(seq).
		Times(2)

	tree, err := task.NewTree(DeletePrefixPlan("delete", DeletePrefixOpt{Cli: cli, Prefix: "a/b/"}))
	require.NoError(t, err)
	assert.ErrorContains(t, tree.Run(context.Background()), "connection reset")

	select {
	case <-inFlightCanceled:
	default:
		assert.Fail(t, "returned without canceling in-flight DeleteObject")
	}
}
