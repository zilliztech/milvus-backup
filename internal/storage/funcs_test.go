package storage

import (
	"context"
	"fmt"
	"iter"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

// seqCountingYielded wraps a sequence, recording how many objects it yielded
// before the consumer stopped ranging: the count locks that a consumer which
// returns early really stops the listing.
func seqCountingYielded(objs []ObjectAttr, yielded *int) iter.Seq2[ObjectAttr, error] {
	return func(yield func(ObjectAttr, error) bool) {
		for _, obj := range objs {
			*yielded++
			if !yield(obj, nil) {
				return
			}
		}
	}
}

// seqFailing fails the listing on its first iteration.
func seqFailing(err error) iter.Seq2[ObjectAttr, error] {
	return func(yield func(ObjectAttr, error) bool) {
		yield(ObjectAttr{}, err)
	}
}

// seqFailingAfter yields objs, then a listing error, so the consumer returns
// before the listing is drained.
func seqFailingAfter(objs []ObjectAttr, err error) iter.Seq2[ObjectAttr, error] {
	return func(yield func(ObjectAttr, error) bool) {
		for _, obj := range objs {
			if !yield(obj, nil) {
				return
			}
		}
		yield(ObjectAttr{}, err)
	}
}

func TestDeletePrefix(t *testing.T) {
	t.Run("StopsInflightDeletesOnIterError", func(t *testing.T) {
		// A raw mock, not NewMockClient, so a leaked goroutine holding the mock
		// lock on a never-released delete cannot deadlock the test cleanup;
		// without the errgroup fix the assertion below fails instead.
		cli := &MockClient{}

		released := make(chan struct{})
		var once sync.Once
		// A delete that blocks until its context is canceled. If DeletePrefix
		// fails to stop the errgroup on early return, the deferred Wait blocks
		// forever and the test hangs.
		cli.EXPECT().
			DeleteObject(mock.MatchedBy(func(ctx context.Context) bool {
				<-ctx.Done()
				once.Do(func() { close(released) })
				return true
			}), "a/b/c").
			Return(nil)

		// The sequence yields one object, then a listing error, so DeletePrefix
		// returns before the listing is drained.
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(seqFailingAfter([]ObjectAttr{{Key: "a/b/c", Length: 1}}, assert.AnError))

		err := DeletePrefix(context.Background(), cli, "a/b")
		assert.Error(t, err)

		// The in-flight delete was canceled and joined before returning.
		select {
		case <-released:
		default:
			assert.Fail(t, "DeletePrefix returned without stopping the in-flight delete")
		}
	})

	t.Run("EmptyPrefix", func(t *testing.T) {
		cli := NewMockClient(t)
		err := DeletePrefix(context.Background(), cli, "")
		assert.Error(t, err)
	})
}

func TestDeleteWithCallback(t *testing.T) {
	t.Run("CallbackFiresPerDeletedObject", func(t *testing.T) {
		cli := NewMockClient(t)

		objs := []ObjectAttr{
			{Key: "a/b/c", Length: 1},
			{Key: "a/b/d", Length: 2},
			{Key: "a/b/e", Length: 3},
		}

		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator(objs))
		for _, obj := range objs {
			cli.EXPECT().
				DeleteObject(mock.Anything, obj.Key).
				Return(nil)
		}

		var deleted atomic.Int64
		err := DeleteWithCallback(context.Background(), cli, "a/b", func(n int) { deleted.Add(int64(n)) })
		assert.NoError(t, err)
		assert.Equal(t, int64(len(objs)), deleted.Load())
	})

	t.Run("CallbackDoesNotFireForFailedDelete", func(t *testing.T) {
		cli := NewMockClient(t)

		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator([]ObjectAttr{{Key: "a/b/c", Length: 1}}))
		cli.EXPECT().
			DeleteObject(mock.Anything, "a/b/c").
			Return(assert.AnError)

		var deleted atomic.Int64
		err := DeleteWithCallback(context.Background(), cli, "a/b", func(n int) { deleted.Add(int64(n)) })
		assert.Error(t, err)
		assert.Equal(t, int64(0), deleted.Load())
	})
}

// mockBatchClient is a MockClient with a batchDeleter implementation bolted
// on, standing in for *S3Client: DeleteObjects records every batch it receives
// and answers with deleteObjectsFn when set.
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

func TestDeleteWithCallbackBatch(t *testing.T) {
	objs := []ObjectAttr{
		{Key: "a/b/c", Length: 1},
		{Key: "a/b/d", Length: 2},
		{Key: "a/b/e", Length: 3},
	}

	t.Run("BatchPathDeletesWithoutPerKeyCalls", func(t *testing.T) {
		cli := newMockBatchClient(t, 2)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator(objs))
		// No DeleteObject expectation: a per-key call fails the mock.

		var deleted atomic.Int64
		err := DeleteWithCallback(context.Background(), cli, "a/b", func(n int) { deleted.Add(int64(n)) })
		assert.NoError(t, err)
		assert.Equal(t, int64(len(objs)), deleted.Load())
		// Batch size 2 over 3 keys: one full batch and one remainder.
		assert.ElementsMatch(t, [][]string{{"a/b/c", "a/b/d"}, {"a/b/e"}}, cli.recordedBatches())
	})

	t.Run("NotImplementedDegradesToPerKey", func(t *testing.T) {
		cli := newMockBatchClient(t, 1000)
		cli.deleteObjectsFn = func(context.Context, []string) error {
			return fmt.Errorf("%w: %w", errBatchDeleteUnsupported, assert.AnError)
		}
		// The fallback re-lists the prefix, so the sequence must be
		// rangeable twice.
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator(objs)).Twice()
		for _, obj := range objs {
			cli.EXPECT().
				DeleteObject(mock.Anything, obj.Key).
				Return(nil)
		}

		var deleted atomic.Int64
		err := DeleteWithCallback(context.Background(), cli, "a/b", func(n int) { deleted.Add(int64(n)) })
		assert.NoError(t, err)
		assert.Equal(t, int64(len(objs)), deleted.Load())
	})

	t.Run("BatchErrorDoesNotDegrade", func(t *testing.T) {
		cli := newMockBatchClient(t, 1000)
		cli.deleteObjectsFn = func(context.Context, []string) error {
			return assert.AnError
		}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator(objs))
		// No DeleteObject expectation: a genuine batch failure must not
		// silently retry per-key.

		err := DeleteWithCallback(context.Background(), cli, "a/b", nil)
		assert.Error(t, err)
	})
}

type mockPrefixCleanerClient struct {
	*MockClient

	cleanCalled bool
	cleanPrefix string
	cleanErr    error
}

var _ prefixCleaner = (*mockPrefixCleanerClient)(nil)

func (m *mockPrefixCleanerClient) CleanEmptyPrefix(_ context.Context, prefix string) error {
	m.cleanCalled = true
	m.cleanPrefix = prefix
	return m.cleanErr
}

func TestDeleteWithCallbackPrefixCleaner(t *testing.T) {
	t.Run("SkipsCleanupWhenDeleteFails", func(t *testing.T) {
		cli := &mockPrefixCleanerClient{MockClient: NewMockClient(t)}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator([]ObjectAttr{{Key: "a/b/c", Length: 1}}))
		cli.EXPECT().
			DeleteObject(mock.Anything, "a/b/c").
			Return(assert.AnError)

		err := DeleteWithCallback(context.Background(), cli, "a/b", nil)
		assert.Error(t, err)
		assert.False(t, cli.cleanCalled)
	})

	t.Run("SurfacesCleanupError", func(t *testing.T) {
		cli := &mockPrefixCleanerClient{MockClient: NewMockClient(t), cleanErr: assert.AnError}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator([]ObjectAttr{{Key: "a/b/c", Length: 1}}))
		cli.EXPECT().
			DeleteObject(mock.Anything, "a/b/c").
			Return(nil)

		err := DeleteWithCallback(context.Background(), cli, "a/b", nil)
		assert.ErrorIs(t, err, assert.AnError)
		assert.True(t, cli.cleanCalled)
		assert.Equal(t, "a/b", cli.cleanPrefix)
	})
}

func TestExist(t *testing.T) {
	t.Run("Exist", func(t *testing.T) {
		cli := NewMockClient(t)

		objs := []ObjectAttr{
			{Key: "a/b/c", Length: 1},
			{Key: "a/b/d", Length: 2},
			{Key: "a/b/e", Length: 3},
			{Key: "a/b/f", Length: 4},
		}

		var yielded int
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", false).
			Return(seqCountingYielded(objs, &yielded))

		exist, err := Exist(context.Background(), cli, "a/b")
		assert.NoError(t, err)
		assert.True(t, exist)
		assert.Equal(t, 1, yielded, "Exist must stop the listing after the first object")
	})

	t.Run("NotExist", func(t *testing.T) {
		cli := NewMockClient(t)

		iter := NewMockObjectIterator(nil)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", false).
			Return(iter)

		exist, err := Exist(context.Background(), cli, "a/b")
		assert.NoError(t, err)
		assert.False(t, exist)
	})
}

func TestSize(t *testing.T) {
	t.Run("SumsObjectLengths", func(t *testing.T) {
		cli := NewMockClient(t)
		objs := []ObjectAttr{
			{Key: "a/b/c", Length: 10},
			{Key: "a/b/d", Length: 20},
			{Key: "a/b/e", Length: 30},
		}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator(objs))

		size, err := Size(context.Background(), cli, "a/b")
		assert.NoError(t, err)
		assert.Equal(t, int64(60), size)
	})

	t.Run("EmptyPrefix", func(t *testing.T) {
		cli := NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(NewMockObjectIterator(nil))

		size, err := Size(context.Background(), cli, "a/b")
		assert.NoError(t, err)
		assert.Equal(t, int64(0), size)
	})

	t.Run("IterError", func(t *testing.T) {
		cli := NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(seqFailingAfter([]ObjectAttr{{Key: "a/b/c", Length: 10}}, assert.AnError))

		size, err := Size(context.Background(), cli, "a/b")
		assert.ErrorIs(t, err, assert.AnError)
		assert.Equal(t, int64(0), size)
	})
}
