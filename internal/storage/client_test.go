package storage_test

import (
	"context"
	"iter"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
)

// seqCountingYielded wraps a sequence, recording how many objects it yielded
// before the consumer stopped ranging: the count locks that a consumer which
// returns early really stops the listing.
func seqCountingYielded(objs []storage.ObjectAttr, yielded *int) iter.Seq2[storage.ObjectAttr, error] {
	return func(yield func(storage.ObjectAttr, error) bool) {
		for _, obj := range objs {
			*yielded++
			if !yield(obj, nil) {
				return
			}
		}
	}
}

// seqFailing fails the listing on its first iteration.
func seqFailing(err error) iter.Seq2[storage.ObjectAttr, error] {
	return func(yield func(storage.ObjectAttr, error) bool) {
		yield(storage.ObjectAttr{}, err)
	}
}

// seqFailingAfter yields objs, then a listing error, so the consumer returns
// before the listing is drained.
func seqFailingAfter(objs []storage.ObjectAttr, err error) iter.Seq2[storage.ObjectAttr, error] {
	return func(yield func(storage.ObjectAttr, error) bool) {
		for _, obj := range objs {
			if !yield(obj, nil) {
				return
			}
		}
		yield(storage.ObjectAttr{}, err)
	}
}

func TestObjectAttr_IsDirPlaceholder(t *testing.T) {
	dir := storage.ObjectAttr{Key: "a/b/", Length: 0}
	assert.True(t, dir.IsDirPlaceholder())

	nonEmptySlash := storage.ObjectAttr{Key: "a/b/", Length: 1}
	assert.False(t, nonEmptySlash.IsDirPlaceholder())

	emptyFile := storage.ObjectAttr{Key: "a/b", Length: 0}
	assert.False(t, emptyFile.IsDirPlaceholder())
}

func TestExist(t *testing.T) {
	t.Run("Exist", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)

		objs := []storage.ObjectAttr{
			{Key: "a/b/c", Length: 1},
			{Key: "a/b/d", Length: 2},
			{Key: "a/b/e", Length: 3},
			{Key: "a/b/f", Length: 4},
		}

		var yielded int
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", false).
			Return(seqCountingYielded(objs, &yielded))

		exist, err := storage.Exist(context.Background(), cli, "a/b")
		assert.NoError(t, err)
		assert.True(t, exist)
		assert.Equal(t, 1, yielded, "Exist must stop the listing after the first object")
	})

	t.Run("NotExist", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)

		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", false).
			Return(storagetest.NewMockObjectIterator(nil))

		exist, err := storage.Exist(context.Background(), cli, "a/b")
		assert.NoError(t, err)
		assert.False(t, exist)
	})
}

func TestSize(t *testing.T) {
	t.Run("SumsObjectLengths", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		objs := []storage.ObjectAttr{
			{Key: "a/b/c", Length: 10},
			{Key: "a/b/d", Length: 20},
			{Key: "a/b/e", Length: 30},
		}
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(storagetest.NewMockObjectIterator(objs))

		size, err := storage.Size(context.Background(), cli, "a/b")
		assert.NoError(t, err)
		assert.Equal(t, int64(60), size)
	})

	t.Run("EmptyPrefix", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(storagetest.NewMockObjectIterator(nil))

		size, err := storage.Size(context.Background(), cli, "a/b")
		assert.NoError(t, err)
		assert.Equal(t, int64(0), size)
	})

	t.Run("IterError", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "a/b", true).
			Return(seqFailingAfter([]storage.ObjectAttr{{Key: "a/b/c", Length: 10}}, assert.AnError))

		size, err := storage.Size(context.Background(), cli, "a/b")
		assert.ErrorIs(t, err, assert.AnError)
		assert.Equal(t, int64(0), size)
	})
}

func TestCreateBucketIfNotExist(t *testing.T) {
	t.Run("BucketAlreadyExists", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().BucketExist(mock.Anything, "backup/").Return(true, nil).Once()

		err := storage.CreateBucketIfNotExist(context.Background(), cli, "backup/")
		assert.NoError(t, err)
	})

	t.Run("CreatesMissingBucket", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().BucketExist(mock.Anything, "backup/").Return(false, nil).Once()
		cli.EXPECT().CreateBucket(mock.Anything).Return(nil).Once()

		err := storage.CreateBucketIfNotExist(context.Background(), cli, "backup/")
		assert.NoError(t, err)
	})
}
