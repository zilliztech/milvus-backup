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

			err := sc.copy(t.Context(), CopyAttr{
				Src:     ObjectAttr{Key: "src/obj", Length: int64(len(payload))},
				DestKey: "dest/obj",
			})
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

		err := sc.copy(ctx, CopyAttr{
			Src:     ObjectAttr{Key: "src/obj", Length: int64(len(payload))},
			DestKey: "dest/obj",
		})
		assert.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, sc.copied())
	})
}

type stubMultipartCopy struct {
	copyPartFn func(ctx context.Context, p part) error
	completeFn func(ctx context.Context) error
	aborted    *atomic.Int32
}

func (s *stubMultipartCopy) copyPart(ctx context.Context, p part) error {
	return s.copyPartFn(ctx, p)
}

func (s *stubMultipartCopy) complete(ctx context.Context) error {
	if s.completeFn != nil {
		return s.completeFn(ctx)
	}
	return nil
}

func (s *stubMultipartCopy) abort(context.Context) {
	if s.aborted != nil {
		s.aborted.Add(1)
	}
}

type stubMultipartClient struct {
	Client
	cfg       Config
	threshold int64
	newFn     func(numParts int) (copyPartUpload, error)
}

func (s *stubMultipartClient) Config() Config                      { return s.cfg }
func (s *stubMultipartClient) multipartCopyThreshold(Client) int64 { return s.threshold }
func (s *stubMultipartClient) newMultipartCopy(_ context.Context, _ Client, _, _ string, numParts int) (copyPartUpload, error) {
	return s.newFn(numParts)
}

func TestDirectCopier_CopyMultipart(t *testing.T) {
	t.Run("BoundsPartConcurrencyToSemAndSucceedsWithSinglePermit", func(t *testing.T) {
		for _, semCap := range []int64{1, 2} {
			sem := semaphore.NewWeighted(semCap)

			var inflight atomic.Int64
			var maxInflight atomic.Int64
			gate := make(chan struct{})
			var arrived atomic.Int64

			dest := &stubMultipartClient{
				threshold: 10 * _MiB,
				newFn: func(numParts int) (copyPartUpload, error) {
					assert.Equal(t, 4, numParts)
					return &stubMultipartCopy{
						copyPartFn: func(_ context.Context, _ part) error {
							cur := inflight.Add(1)
							for {
								prev := maxInflight.Load()
								if cur <= prev || maxInflight.CompareAndSwap(prev, cur) {
									break
								}
							}
							if arrived.Add(1) == semCap {
								close(gate)
							}
							<-gate
							inflight.Add(-1)
							return nil
						},
					}, nil
				},
			}

			dc := &directCopier{src: &stubMultipartClient{}, dest: dest, sem: sem, logger: zap.NewNop()}
			err := dc.copy(t.Context(), CopyAttr{
				Src:     ObjectAttr{Key: "src/big", Length: 35 * _MiB},
				DestKey: "dest/big",
			})

			require.NoError(t, err)
			assert.Equal(t, semCap, maxInflight.Load())
			assert.EqualValues(t, 35*_MiB, dc.copied())
		}
	})

	t.Run("WakesQueuedPartsWhenSiblingReleasesPermit", func(t *testing.T) {
		sem := semaphore.NewWeighted(2)
		// A sibling small-file copy holds 1 of the 2 permits when multipart starts.
		require.NoError(t, sem.Acquire(t.Context(), 1))

		part1Entered := make(chan struct{})
		bothRunning := make(chan struct{})
		var active atomic.Int32

		dest := &stubMultipartClient{
			threshold: 10 * _MiB,
			newFn: func(int) (copyPartUpload, error) {
				return &stubMultipartCopy{
					copyPartFn: func(_ context.Context, p part) error {
						if active.Add(1) == 2 {
							close(bothRunning)
						}
						if p.Index == 1 {
							close(part1Entered)
						}
						<-bothRunning
						active.Add(-1)
						return nil
					},
				}, nil
			},
		}

		// Once part 1 is running on the sole free permit, release the sibling's
		// permit; blocking Sem.Acquire must wake part 2 to run alongside part 1.
		go func() {
			<-part1Entered
			sem.Release(1)
		}()

		dc := &directCopier{src: &stubMultipartClient{}, dest: dest, sem: sem, logger: zap.NewNop()}
		err := dc.copy(t.Context(), CopyAttr{
			Src:     ObjectAttr{Key: "src/tail", Length: 20 * _MiB},
			DestKey: "dest/tail",
		})
		require.NoError(t, err)
		assert.EqualValues(t, 20*_MiB, dc.copied())
	})

	t.Run("AbortsAndRollsBackBytesOnPartError", func(t *testing.T) {
		var aborted atomic.Int32
		var dc *directCopier

		dest := &stubMultipartClient{
			threshold: 10 * _MiB,
			newFn: func(int) (copyPartUpload, error) {
				return &stubMultipartCopy{
					aborted: &aborted,
					copyPartFn: func(_ context.Context, p part) error {
						if p.Index == 1 {
							return nil
						}
						assert.EqualValues(t, 10*_MiB, dc.copied())
						return errors.New("part 2 failed")
					},
				}, nil
			},
		}

		// Capacity 1 serializes parts 1 and 2 deterministically so part 1's
		// progress is recorded before part 2 fails.
		sem := semaphore.NewWeighted(1)

		dc = &directCopier{src: &stubMultipartClient{}, dest: dest, sem: sem, logger: zap.NewNop()}
		err := dc.copy(t.Context(), CopyAttr{
			Src:     ObjectAttr{Key: "src/big", Length: 15 * _MiB},
			DestKey: "dest/big",
		})

		require.ErrorContains(t, err, "part 2 failed")
		assert.EqualValues(t, 1, aborted.Load())
		assert.Zero(t, dc.copied())
	})
}
