package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"
)

type trackingReadCloser struct {
	io.Reader
	closed *atomic.Int32
}

func (r *trackingReadCloser) Close() error {
	r.closed.Add(1)
	return nil
}

type stubStreamClient struct {
	Client

	getFn    func(key string) (*Object, error)
	uploadFn func(i UploadObjectInput) error
}

func (s *stubStreamClient) GetObject(_ context.Context, key string) (*Object, error) {
	return s.getFn(key)
}

func (s *stubStreamClient) UploadObject(_ context.Context, i UploadObjectInput) error {
	return s.uploadFn(i)
}

func TestTrackReader_Read(t *testing.T) {
	t.Run("ReadGTZero", func(t *testing.T) {
		var total atomic.Int64
		tr := newTrackReader(bytes.NewReader([]byte("hello")), &total)

		n, err := tr.Read(make([]byte, 10))
		require.NoError(t, err)
		assert.Equal(t, 5, n)
		assert.EqualValues(t, 5, total.Load())
		assert.EqualValues(t, 5, tr.attempt)
	})

	t.Run("ReadZero", func(t *testing.T) {
		var total atomic.Int64
		tr := newTrackReader(bytes.NewReader([]byte("hello")), &total)

		n, err := tr.Read(make([]byte, 0))
		require.NoError(t, err)
		assert.Zero(t, n)
		assert.Zero(t, total.Load())
		assert.Zero(t, tr.attempt)
	})
}

func TestStreamingCopier_Copy(t *testing.T) {
	t.Run("RetriesAndRollsBackPartialAttemptBytes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			payload := []byte("hello streaming")
			var closed atomic.Int32
			var uploadAttempts atomic.Int32
			var uploaded []byte
			var uploadedSize int64

			src := &stubStreamClient{
				getFn: func(key string) (*Object, error) {
					assert.Equal(t, "src/obj", key)
					return &Object{
						Length: int64(len(payload)),
						Body:   &trackingReadCloser{Reader: bytes.NewReader(payload), closed: &closed},
					}, nil
				},
			}

			sc := &streamingCopier{src: src, logger: zap.NewNop()}
			sc.dest = &stubStreamClient{
				uploadFn: func(i UploadObjectInput) error {
					assert.Equal(t, "dest/obj", i.Key)
					uploadedSize = i.Size
					if uploadAttempts.Add(1) == 1 {
						_, err := io.ReadFull(i.Body, make([]byte, 5))
						require.NoError(t, err)
						assert.EqualValues(t, 5, sc.copied())
						return errors.New("transient upload failure")
					}
					var err error
					uploaded, err = io.ReadAll(i.Body)
					return err
				},
			}

			err := sc.copy(t.Context(), sliceCopyAttrs([]CopyAttr{{
				Src:     ObjectAttr{Key: "src/obj", Length: int64(len(payload))},
				DestKey: "dest/obj",
			}}))
			require.NoError(t, err)
			assert.EqualValues(t, 2, uploadAttempts.Load())
			assert.EqualValues(t, 2, closed.Load(), "every GetObject body must be closed across retries")
			assert.Equal(t, payload, uploaded)
			assert.Equal(t, int64(len(payload)), uploadedSize)
			assert.Equal(t, int64(len(payload)), sc.copied())

			sc.reset()
			assert.Zero(t, sc.copied())
		})
	})

	t.Run("RollsBackBytesWhenCanceledAfterPartialUpload", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		payload := []byte("hello streaming")

		src := &stubStreamClient{
			getFn: func(string) (*Object, error) {
				return &Object{
					Length: int64(len(payload)),
					Body:   io.NopCloser(bytes.NewReader(payload)),
				}, nil
			},
		}
		dest := &stubStreamClient{
			uploadFn: func(i UploadObjectInput) error {
				_, err := io.ReadFull(i.Body, make([]byte, 6))
				require.NoError(t, err)
				cancel()
				return ctx.Err()
			},
		}
		sc := &streamingCopier{src: src, dest: dest, logger: zap.NewNop()}

		err := sc.copy(ctx, sliceCopyAttrs([]CopyAttr{{
			Src:     ObjectAttr{Key: "src/obj", Length: int64(len(payload))},
			DestKey: "dest/obj",
		}}))
		assert.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, sc.copied())
	})
}

func TestRunObjectCopies(t *testing.T) {
	t.Run("BoundsConcurrencyToSemaphoreWeight", func(t *testing.T) {
		attrs := make([]CopyAttr, 6)
		for i := range attrs {
			attrs[i] = CopyAttr{Src: ObjectAttr{Key: "k", Length: 1}, DestKey: "d"}
		}

		var inFlight, maxInFlight, completed atomic.Int32
		twoRunning := make(chan struct{})
		releaseFirstWave := make(chan struct{})
		go func() {
			<-twoRunning
			close(releaseFirstWave)
		}()

		err := runObjectCopies(t.Context(), semaphore.NewWeighted(2), sliceCopyAttrs(attrs), func(_ context.Context, _ CopyAttr) error {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur == 2 {
				select {
				case twoRunning <- struct{}{}:
				default:
				}
			}
			<-releaseFirstWave
			inFlight.Add(-1)
			completed.Add(1)
			return nil
		})
		require.NoError(t, err)
		assert.EqualValues(t, 2, maxInFlight.Load())
		assert.EqualValues(t, len(attrs), completed.Load())
	})

	t.Run("PropagatesRootCauseCopyErrorWhenSemaphoreFull", func(t *testing.T) {
		attrs := make([]CopyAttr, 5)
		for i := range attrs {
			attrs[i] = CopyAttr{Src: ObjectAttr{Key: "k", Length: 1}, DestKey: "d"}
		}

		rootErr := errors.New("copy boom")
		var calls atomic.Int32
		err := runObjectCopies(t.Context(), semaphore.NewWeighted(1), sliceCopyAttrs(attrs), func(_ context.Context, _ CopyAttr) error {
			calls.Add(1)
			return rootErr
		})
		assert.ErrorIs(t, err, rootErr)
		assert.LessOrEqual(t, calls.Load(), int32(2))
	})
}
