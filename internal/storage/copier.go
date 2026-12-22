package storage

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"

	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/retry"
)

const (
	_MiB = 1 << 20
	_GiB = 1 << 30
	_TiB = 1 << 40
)

const (
	// s3 doc say min part size is 5MB, but we use 10MB to avoid too many parts
	_minPartSize      int64 = 10 * _MiB
	_maxMultiCopySize int64 = 5 * _TiB
	_maxParts         int64 = 10000

	_maxCopyPartParallelism = 10
)

type CopyAttr struct {
	Src     ObjectAttr
	DestKey string
}

type trackReader struct {
	inner   io.Reader
	total   *atomic.Int64
	attempt int64
}

func newTrackReader(inner io.Reader, total *atomic.Int64) *trackReader {
	return &trackReader{inner: inner, total: total}
}

func (t *trackReader) Read(p []byte) (int, error) {
	n, err := t.inner.Read(p)
	if n > 0 {
		t.attempt += int64(n)
		t.total.Add(int64(n))
	}
	return n, err
}

type copier interface {
	copy(ctx context.Context, copyAttr CopyAttr) error
	copied() int64
	reset()
}

// directCopier copies data with the destination storage's native COPY API,
// so the object never passes through this process.
type directCopier struct {
	src  Client
	dest Client

	bytes atomic.Int64

	logger *zap.Logger
}

func (dc *directCopier) copy(ctx context.Context, copyAttr CopyAttr) error {
	dc.logger.Debug("copy object", zap.String("src", copyAttr.Src.Key), zap.String("dest", copyAttr.DestKey))

	i := CopyObjectInput{SrcCli: dc.src, SrcAttr: copyAttr.Src, DestKey: copyAttr.DestKey}
	if err := dc.dest.CopyObject(ctx, i); err != nil {
		return fmt.Errorf("storage: direct copier copy object: %w", err)
	}

	dc.bytes.Add(copyAttr.Src.Length)

	return nil
}

func (dc *directCopier) copied() int64 { return dc.bytes.Load() }

func (dc *directCopier) reset() { dc.bytes.Store(0) }

// streamingCopier downloads from src and uploads to dest, so the object is
// streamed through this process.
type streamingCopier struct {
	src  Client
	dest Client

	bytes atomic.Int64

	logger *zap.Logger
}

func (sc *streamingCopier) copy(ctx context.Context, copyAttr CopyAttr) error {
	sc.logger.Debug("copy object", zap.String("src_key", copyAttr.Src.Key), zap.String("dest_key", copyAttr.DestKey))

	return retry.Do(ctx, func() error {
		obj, err := sc.src.GetObject(ctx, copyAttr.Src.Key)
		if err != nil {
			return fmt.Errorf("storage: streaming copier get object: %w", err)
		}
		defer obj.Body.Close()

		tr := newTrackReader(obj.Body, &sc.bytes)
		i := UploadObjectInput{Body: tr, Key: copyAttr.DestKey, Size: copyAttr.Src.Length}
		if err := sc.dest.UploadObject(ctx, i); err != nil {
			if tr.attempt > 0 {
				sc.bytes.Add(-tr.attempt)
			}
			return fmt.Errorf("storage: streaming copier upload object: %w", err)
		}

		return nil
	})
}

func (sc *streamingCopier) copied() int64 { return sc.bytes.Load() }

func (sc *streamingCopier) reset() { sc.bytes.Store(0) }

func newCopier(src, dest Client, streaming bool) copier {
	logger := log.L().With(
		zap.String("src", src.Config().Bucket),
		zap.String("dest", dest.Config().Bucket),
	)

	if streaming {
		return &streamingCopier{src: src, dest: dest, logger: logger.With(zap.String("copier", "streaming"))}
	}

	return &directCopier{src: src, dest: dest, logger: logger.With(zap.String("copier", "direct"))}
}

type part struct {
	Index  int
	Offset int64
	Size   int64
}

func splitIntoParts(totalSize int64) ([]part, error) {
	if totalSize <= _minPartSize {
		return nil, fmt.Errorf("storage: total size %d is not greater than min part size %d", totalSize, _minPartSize)
	}

	if totalSize > _maxMultiCopySize {
		return nil, fmt.Errorf("storage: total size %d is greater than max copy size %d", totalSize, _maxMultiCopySize)
	}

	ceilDiv := func(a, b int64) int64 { return (a + b - 1) / b }
	partSize := max(_minPartSize, ceilDiv(totalSize, _maxParts))

	var parts []part
	var offset int64
	index := 1
	for offset < totalSize {
		remaining := totalSize - offset
		size := min(remaining, partSize)
		parts = append(parts, part{Index: index, Offset: offset, Size: size})
		offset += size
		index++
	}

	return parts, nil
}
