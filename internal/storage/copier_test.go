package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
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

	cfg      Config
	iterFn   func(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error]
	getFn    func(ctx context.Context, key string) (*Object, error)
	uploadFn func(ctx context.Context, i UploadObjectInput) error
}

func (s *stubStreamClient) Config() Config { return s.cfg }

func (s *stubStreamClient) NewObjectIter(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
	return s.iterFn(ctx, prefix, recursive)
}

func (s *stubStreamClient) GetObject(ctx context.Context, key string) (*Object, error) {
	return s.getFn(ctx, key)
}

func (s *stubStreamClient) UploadObject(ctx context.Context, i UploadObjectInput) error {
	return s.uploadFn(ctx, i)
}

func TestCopyMode_String(t *testing.T) {
	var zero CopyOpt
	assert.Nil(t, zero)
	assert.Equal(t, CopyModeAuto, CopierOpt{}.Mode)
	assert.Equal(t, "auto", CopyModeAuto.String())
	assert.Equal(t, "direct", CopyModeDirect.String())
	assert.Equal(t, "streaming", CopyModeStreaming.String())
}

func TestWithCopied(t *testing.T) {
	var counter atomic.Int64
	var opts CopyOptions
	WithCopied(&counter)(&opts)
	assert.Same(t, &counter, opts.Copied)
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
				getFn: func(_ context.Context, key string) (*Object, error) {
					assert.Equal(t, "src/obj", key)
					return &Object{
						Length: int64(len(payload)),
						Body:   &trackingReadCloser{Reader: bytes.NewReader(payload), closed: &closed},
					}, nil
				},
			}

			sc := &streamingCopier{src: src, logger: zap.NewNop()}
			sc.dest = &stubStreamClient{
				uploadFn: func(_ context.Context, i UploadObjectInput) error {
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
			getFn: func(context.Context, string) (*Object, error) {
				return &Object{
					Length: int64(len(payload)),
					Body:   io.NopCloser(bytes.NewReader(payload)),
				}, nil
			},
		}
		dest := &stubStreamClient{
			uploadFn: func(_ context.Context, i UploadObjectInput) error {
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

func TestStreamCopier(t *testing.T) {
	t.Run("CopyObjectsRespectsConcurrencyPreservesInputAndTracksBytes", func(t *testing.T) {
		var inFlight, maxInFlight atomic.Int32
		gate := make(chan struct{})
		twoEntered := make(chan struct{})
		var enteredOnce sync.Once

		src := &stubStreamClient{
			cfg: Config{Bucket: "src-bkt"},
			getFn: func(_ context.Context, key string) (*Object, error) {
				data := []byte(key)
				return &Object{Length: int64(len(data)), Body: io.NopCloser(bytes.NewReader(data))}, nil
			},
		}
		dest := &stubStreamClient{
			cfg: Config{Bucket: "dest-bkt"},
			uploadFn: func(_ context.Context, i UploadObjectInput) error {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur == 2 {
					enteredOnce.Do(func() { close(twoEntered) })
				}
				<-gate
				defer inFlight.Add(-1)
				_, err := io.Copy(io.Discard, i.Body)
				return err
			},
		}

		attrs := []CopyAttr{
			{Src: ObjectAttr{Key: "k1", Length: 2}, DestKey: "d1"},
			{Src: ObjectAttr{Key: "k22", Length: 3}, DestKey: "d2"},
			{Src: ObjectAttr{Key: "k333", Length: 4}, DestKey: "d3"},
			{Src: ObjectAttr{Key: "dir/", Length: 0}, DestKey: "ddir/"},
		}
		origKeys := []string{attrs[0].Src.Key, attrs[1].Src.Key, attrs[2].Src.Key, attrs[3].Src.Key}

		cp := newStreamCopier(src, dest, 2)
		var copied atomic.Int64
		done := make(chan error, 1)
		go func() {
			done <- cp.CopyObjects(t.Context(), attrs, nil, WithCopied(&copied))
		}()

		<-twoEntered
		close(gate)
		require.NoError(t, <-done)

		assert.LessOrEqual(t, maxInFlight.Load(), int32(2))
		assert.EqualValues(t, 9, copied.Load())
		assert.Equal(t, origKeys, []string{attrs[0].Src.Key, attrs[1].Src.Key, attrs[2].Src.Key, attrs[3].Src.Key})
	})

	t.Run("CopyPrefixRemapsKeysAndSkipsDirPlaceholders", func(t *testing.T) {
		var mu sync.Mutex
		got := make(map[string][]byte)

		src := &stubStreamClient{
			cfg: Config{Bucket: "src-bkt"},
			iterFn: func(_ context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
				assert.Equal(t, "src/", prefix)
				assert.True(t, recursive)
				return func(yield func(ObjectAttr, error) bool) {
					items := []ObjectAttr{
						{Key: "src/dir/", Length: 0},
						{Key: "src/a.txt", Length: 3},
						{Key: "src/sub/b.txt", Length: 4},
					}
					for _, item := range items {
						if !yield(item, nil) {
							return
						}
					}
				}
			},
			getFn: func(_ context.Context, key string) (*Object, error) {
				payload := []byte(key)
				return &Object{Length: int64(len(payload)), Body: io.NopCloser(bytes.NewReader(payload))}, nil
			},
		}
		dest := &stubStreamClient{
			cfg: Config{Bucket: "dest-bkt"},
			uploadFn: func(_ context.Context, i UploadObjectInput) error {
				data, err := io.ReadAll(i.Body)
				if err != nil {
					return err
				}
				mu.Lock()
				got[i.Key] = data
				mu.Unlock()
				return nil
			},
		}

		// concurrency <= 0 uses _defaultCopyConcurrency, and omitting WithCopied works cleanly.
		cp := newStreamCopier(src, dest, 0)
		require.NoError(t, cp.CopyPrefix(t.Context(), "src/", "dest/"))
		assert.Equal(t, map[string][]byte{
			"dest/a.txt":     []byte("src/a.txt"),
			"dest/sub/b.txt": []byte("src/sub/b.txt"),
		}, got)
	})

	t.Run("CopyPrefixStopsInflightCopiesOnIterError", func(t *testing.T) {
		started := make(chan struct{})
		released := make(chan struct{})

		src := &stubStreamClient{
			cfg: Config{Bucket: "src-bkt"},
			iterFn: func(context.Context, string, bool) iter.Seq2[ObjectAttr, error] {
				return func(yield func(ObjectAttr, error) bool) {
					if !yield(ObjectAttr{Key: "src/a", Length: 5}, nil) {
						return
					}
					<-started
					yield(ObjectAttr{}, errors.New("list failed"))
				}
			},
			getFn: func(context.Context, string) (*Object, error) {
				return &Object{Length: 5, Body: io.NopCloser(bytes.NewReader([]byte("hello")))}, nil
			},
		}
		dest := &stubStreamClient{
			cfg: Config{Bucket: "dest-bkt"},
			uploadFn: func(ctx context.Context, i UploadObjectInput) error {
				_, err := io.ReadFull(i.Body, make([]byte, 3))
				require.NoError(t, err)
				close(started)
				<-ctx.Done()
				close(released)
				return ctx.Err()
			},
		}

		var copied atomic.Int64
		err := newStreamCopier(src, dest, 2).CopyPrefix(t.Context(), "src/", "dest/", WithCopied(&copied))
		require.ErrorContains(t, err, "list failed")
		<-released
		assert.Zero(t, copied.Load())
	})

	t.Run("RetriesAndRollsBackPartialAttemptBytes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			payload := []byte("hello streaming")
			var closed atomic.Int32
			var uploadAttempts atomic.Int32
			var uploaded []byte
			var copied atomic.Int64

			src := &stubStreamClient{
				cfg: Config{Bucket: "src"},
				getFn: func(_ context.Context, key string) (*Object, error) {
					assert.Equal(t, "src/obj", key)
					return &Object{
						Length: int64(len(payload)),
						Body:   &trackingReadCloser{Reader: bytes.NewReader(payload), closed: &closed},
					}, nil
				},
			}
			dest := &stubStreamClient{
				cfg: Config{Bucket: "dest"},
				uploadFn: func(_ context.Context, i UploadObjectInput) error {
					if uploadAttempts.Add(1) == 1 {
						_, err := io.ReadFull(i.Body, make([]byte, 5))
						require.NoError(t, err)
						assert.EqualValues(t, 5, copied.Load())
						return errors.New("transient upload failure")
					}
					var err error
					uploaded, err = io.ReadAll(i.Body)
					return err
				},
			}

			err := newStreamCopier(src, dest, 2).CopyObjects(t.Context(), []CopyAttr{{
				Src:     ObjectAttr{Key: "src/obj", Length: int64(len(payload))},
				DestKey: "dest/obj",
			}}, WithCopied(&copied))
			require.NoError(t, err)
			assert.EqualValues(t, 2, uploadAttempts.Load())
			assert.EqualValues(t, 2, closed.Load())
			assert.Equal(t, payload, uploaded)
			assert.EqualValues(t, len(payload), copied.Load())
		})
	})

	t.Run("MissingSourceFailsFastWithErrObjectNotFound", func(t *testing.T) {
		var attempts atomic.Int32
		src := &stubStreamClient{
			cfg: Config{Bucket: "src"},
			getFn: func(_ context.Context, key string) (*Object, error) {
				attempts.Add(1)
				return nil, fmt.Errorf("%w: %s", ErrObjectNotFound, key)
			},
		}
		dest := &stubStreamClient{cfg: Config{Bucket: "dest"}}

		var copied atomic.Int64
		err := newStreamCopier(src, dest, 2).CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "missing", Length: 10},
			DestKey: "dest/obj",
		}}, WithCopied(&copied))
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.EqualValues(t, 1, attempts.Load())
		assert.Zero(t, copied.Load())
	})

	t.Run("WorkerFailureWinsOverCanceledAcquireAndRollsBackBytes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src := &stubStreamClient{
				cfg: Config{Bucket: "src"},
				getFn: func(context.Context, string) (*Object, error) {
					return &Object{Length: 10, Body: io.NopCloser(bytes.NewReader([]byte("0123456789")))}, nil
				},
			}
			dest := &stubStreamClient{
				cfg: Config{Bucket: "dest"},
				uploadFn: func(_ context.Context, i UploadObjectInput) error {
					_, err := io.ReadFull(i.Body, make([]byte, 4))
					require.NoError(t, err)
					return errors.New("upload Boom")
				},
			}

			var copied atomic.Int64
			err := newStreamCopier(src, dest, 1).CopyObjects(t.Context(), []CopyAttr{
				{Src: ObjectAttr{Key: "a", Length: 10}, DestKey: "da"},
				{Src: ObjectAttr{Key: "b", Length: 10}, DestKey: "db"},
				{Src: ObjectAttr{Key: "c", Length: 10}, DestKey: "dc"},
			}, WithCopied(&copied))
			require.ErrorContains(t, err, "upload Boom")
			assert.Zero(t, copied.Load())
		})
	})

	t.Run("RollsBackBytesWhenCanceledMidAcquire", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		entered := make(chan struct{})

		src := &stubStreamClient{
			cfg: Config{Bucket: "src"},
			getFn: func(context.Context, string) (*Object, error) {
				return &Object{Length: 8, Body: io.NopCloser(bytes.NewReader([]byte("12345678")))}, nil
			},
		}
		dest := &stubStreamClient{
			cfg: Config{Bucket: "dest"},
			uploadFn: func(uCtx context.Context, i UploadObjectInput) error {
				_, err := io.ReadFull(i.Body, make([]byte, 5))
				require.NoError(t, err)
				close(entered)
				<-uCtx.Done()
				return uCtx.Err()
			},
		}

		var copied atomic.Int64
		done := make(chan error, 1)
		go func() {
			done <- newStreamCopier(src, dest, 1).CopyObjects(ctx, []CopyAttr{
				{Src: ObjectAttr{Key: "a", Length: 8}, DestKey: "da"},
				{Src: ObjectAttr{Key: "b", Length: 8}, DestKey: "db"},
			}, WithCopied(&copied))
		}()

		<-entered
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled)
		assert.Zero(t, copied.Load())
	})
}
