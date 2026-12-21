package storage_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
)

func newMockCopyClients(t *testing.T) (*storagetest.MockClient, *storagetest.MockClient) {
	t.Helper()
	src := storagetest.NewMockClient(t)
	dest := storagetest.NewMockClient(t)
	src.EXPECT().Config().Return(storage.Config{Bucket: "src"}).Maybe()
	dest.EXPECT().Config().Return(storage.Config{Bucket: "dest"}).Maybe()
	return src, dest
}

func TestCopyPrefixTask_Execute(t *testing.T) {
	t.Run("CopiesAllAndRemapsKeys", func(t *testing.T) {
		src, dest := newMockCopyClients(t)

		objs := []storage.ObjectAttr{
			{Key: "src/a", Length: 1},
			{Key: "src/b/c", Length: 2},
			{Key: "src/dir/", Length: 0}, // directory marker, must be skipped
		}
		src.EXPECT().NewObjectIter(mock.Anything, "src/", true).
			Return(storagetest.NewMockObjectIterator(objs)).Once()
		dest.EXPECT().CopyObject(mock.Anything, storage.CopyObjectInput{SrcCli: src, SrcAttr: storage.ObjectAttr{Key: "src/a", Length: 1}, DestKey: "dest/a"}).Return(nil).Once()
		dest.EXPECT().CopyObject(mock.Anything, storage.CopyObjectInput{SrcCli: src, SrcAttr: storage.ObjectAttr{Key: "src/b/c", Length: 2}, DestKey: "dest/b/c"}).Return(nil).Once()

		task := storage.NewCopyPrefixTask(storage.CopyPrefixOpt{Src: src, Dest: dest, SrcPrefix: "src/", DestPrefix: "dest/", Sem: semaphore.NewWeighted(2)})
		assert.NoError(t, task.Execute(context.Background()))
		assert.EqualValues(t, 3, task.Copied())
	})

	t.Run("StopsInflightCopiesOnIterError", func(t *testing.T) {
		// Raw mocks, not NewMockClient, so a leaked goroutine holding a mock
		// lock on a never-released copy cannot deadlock the test cleanup;
		// without the errgroup fix the assertion below fails instead.
		src := &storagetest.MockClient{}
		dest := &storagetest.MockClient{}
		src.EXPECT().Config().Return(storage.Config{Bucket: "src"}).Maybe()
		dest.EXPECT().Config().Return(storage.Config{Bucket: "dest"}).Maybe()

		started := make(chan struct{})
		released := make(chan struct{})
		var startOnce, releaseOnce sync.Once
		// A copy that signals entry and then blocks until its context is canceled.
		// The release can only happen through Execute's own deferred cancel, so
		// this test verifies in-flight copies are stopped on early return.
		dest.EXPECT().CopyObject(mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, _ storage.CopyObjectInput) error {
				startOnce.Do(func() { close(started) })
				<-ctx.Done()
				releaseOnce.Do(func() { close(released) })
				return ctx.Err()
			}).Once()

		// The sequence yields one object, waits until its copy is genuinely in
		// flight, and then yields a listing error so Execute aborts early.
		src.EXPECT().NewObjectIter(mock.Anything, "src/", true).
			Return(func(yield func(storage.ObjectAttr, error) bool) {
				if !yield(storage.ObjectAttr{Key: "src/a", Length: 1}, nil) {
					return
				}
				<-started
				yield(storage.ObjectAttr{}, assert.AnError)
			}).Once()

		task := storage.NewCopyPrefixTask(storage.CopyPrefixOpt{Src: src, Dest: dest, SrcPrefix: "src/", DestPrefix: "dest/", Sem: semaphore.NewWeighted(2)})
		err := task.Execute(context.Background())
		assert.ErrorContains(t, err, "iter object")

		select {
		case <-released:
		default:
			assert.Fail(t, "CopyPrefixTask returned without stopping the in-flight copy")
		}
	})
}

func TestCopyObjectsTask_Execute(t *testing.T) {
	src, dest := newMockCopyClients(t)

	attrs := []storage.CopyAttr{
		{Src: storage.ObjectAttr{Key: "a", Length: 1}, DestKey: "x"},
		{Src: storage.ObjectAttr{Key: "b", Length: 2}, DestKey: "y"},
	}
	dest.EXPECT().CopyObject(mock.Anything, storage.CopyObjectInput{SrcCli: src, SrcAttr: storage.ObjectAttr{Key: "a", Length: 1}, DestKey: "x"}).Return(nil).Once()
	dest.EXPECT().CopyObject(mock.Anything, storage.CopyObjectInput{SrcCli: src, SrcAttr: storage.ObjectAttr{Key: "b", Length: 2}, DestKey: "y"}).Return(nil).Once()

	task := storage.NewCopyObjectsTask(storage.CopyObjectsOpt{Src: src, Dest: dest, Attrs: attrs, Sem: semaphore.NewWeighted(2)})
	assert.NoError(t, task.Execute(context.Background()))
	assert.EqualValues(t, 3, task.Copied())
}
