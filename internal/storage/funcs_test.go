package storage

import (
	"context"
	"iter"
	"sync"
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
		cli.EXPECT().
			DeleteObject(mock.MatchedBy(func(ctx context.Context) bool {
				<-ctx.Done()
				once.Do(func() { close(released) })
				return true
			}), "a/b/c").
			Return(nil)

		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(seqFailingAfter([]ObjectAttr{{Key: "a/b/c", Length: 1}}, assert.AnError))

		err := DeletePrefix(context.Background(), cli, "a/b")
		assert.Error(t, err)

		select {
		case <-released:
		default:
			assert.Fail(t, "DeletePrefix returned without stopping the in-flight delete")
		}
	})

	t.Run("EmptyPrefix", func(t *testing.T) {
		cli := NewMockClient(t)
		assert.Error(t, DeletePrefix(context.Background(), cli, ""))
		assert.Error(t, DeletePrefix(context.Background(), nil, "a/b"))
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

		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", false).
			Return(NewMockObjectIterator(nil))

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
