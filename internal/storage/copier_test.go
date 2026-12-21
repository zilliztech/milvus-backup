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
		var traced []int64
		tr := newTrackReader(bytes.NewReader([]byte("hello")), func(size int64) {
			traced = append(traced, size)
		})

		n, err := tr.Read(make([]byte, 10))
		require.NoError(t, err)
		assert.Equal(t, 5, n)
		assert.Equal(t, []int64{5}, traced)
	})

	t.Run("ReadZero", func(t *testing.T) {
		var called bool
		tr := newTrackReader(bytes.NewReader([]byte("hello")), func(int64) {
			called = true
		})

		n, err := tr.Read(make([]byte, 0))
		require.NoError(t, err)
		assert.Zero(t, n)
		assert.False(t, called)
	})
}

func TestStreamingCopier_Copy(t *testing.T) {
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
		dest := &stubStreamClient{
			uploadFn: func(i UploadObjectInput) error {
				assert.Equal(t, "dest/obj", i.Key)
				uploadedSize = i.Size
				if uploadAttempts.Add(1) == 1 {
					return errors.New("transient upload failure")
				}
				var err error
				uploaded, err = io.ReadAll(i.Body)
				return err
			},
		}

		var traced int64
		sc := &streamingCopier{
			src:    src,
			dest:   dest,
			logger: zap.NewNop(),
			opt:    copierOpt{traceFn: func(size int64) { traced += size }},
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
		assert.Equal(t, int64(len(payload)), traced)
	})
}
