package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/samber/lo"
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

func TestSplitIntoParts(t *testing.T) {
	t.Run("TotalSizeLEMinPartSize", func(t *testing.T) {
		_, err := splitIntoParts(1024)
		assert.Error(t, err)

		_, err = splitIntoParts(_minPartSize)
		assert.Error(t, err)
	})

	t.Run("TotalSizeGTMinPartSize", func(t *testing.T) {
		tests := []struct {
			name string
			size int64
		}{
			{"MinPlusOne", _minPartSize + 1},
			{"OneGiB", 1 * _GiB},
			{"TenGiB", 10 * _GiB},
			{"HundredGiB", 100 * _GiB},
			{"OneTiB", 1 * _TiB},
			{"MaxMinusOne", _maxMultiCopySize - 1},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				parts, err := splitIntoParts(tt.size)
				require.NoError(t, err)
				assert.LessOrEqual(t, int64(len(parts)), _maxParts)
				assert.Equal(t, tt.size, lo.SumBy(parts, func(p part) int64 { return p.Size }))
			})
		}
	})

	t.Run("TotalSizeGTMaxPartSize", func(t *testing.T) {
		_, err := splitIntoParts(_maxMultiCopySize + 1)
		assert.Error(t, err)
	})
}
