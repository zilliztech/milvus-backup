package storage

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type stubCopyClient struct {
	Client

	calls []CopyObjectInput
	err   error
}

func (s *stubCopyClient) CopyObject(_ context.Context, i CopyObjectInput) error {
	s.calls = append(s.calls, i)
	return s.err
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

func TestDirectCopier_Copy(t *testing.T) {
	attr := CopyAttr{Src: ObjectAttr{Key: "a/b", Length: 5}, DestKey: "c/d"}

	t.Run("TracesOnSuccess", func(t *testing.T) {
		src := &stubCopyClient{}
		dest := &stubCopyClient{}

		var traced []int64
		dc := &directCopier{src: src, dest: dest, logger: zap.NewNop(), opt: copierOpt{
			traceFn: func(size int64) { traced = append(traced, size) },
		}}

		in := CopyObjectInput{SrcCli: src, SrcAttr: attr.Src, DestKey: attr.DestKey}
		require.NoError(t, dc.copy(context.Background(), attr))
		assert.Equal(t, []CopyObjectInput{in}, dest.calls)
		assert.Equal(t, []int64{5}, traced)
	})

	t.Run("ErrorDoesNotRetryOrTrace", func(t *testing.T) {
		src := &stubCopyClient{}
		dest := &stubCopyClient{err: assert.AnError}

		var called bool
		dc := &directCopier{src: src, dest: dest, logger: zap.NewNop(), opt: copierOpt{
			traceFn: func(int64) { called = true },
		}}

		in := CopyObjectInput{SrcCli: src, SrcAttr: attr.Src, DestKey: attr.DestKey}
		// Transient retries live in the SDK retryer, not in the copier.
		err := dc.copy(context.Background(), attr)
		assert.ErrorContains(t, err, "copy object")
		assert.Equal(t, []CopyObjectInput{in}, dest.calls)
		assert.False(t, called)
	})
}
