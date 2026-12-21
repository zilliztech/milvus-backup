package storage

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/retry"
)

const (
	// S3 requires at least 5 MiB per part; 10 MiB keeps part counts reasonable.
	_minPartSize      int64 = 10 * _MiB
	_maxMultiCopySize int64 = 5 * _TiB
	_maxParts         int64 = 10000

	_maxCopyPartParallelism = 10
)

type CopyAttr struct {
	Src     ObjectAttr
	DestKey string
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

	parts := make([]part, 0, ceilDiv(totalSize, partSize))
	var offset int64
	for index := 1; offset < totalSize; index++ {
		size := min(totalSize-offset, partSize)
		parts = append(parts, part{Index: index, Offset: offset, Size: size})
		offset += size
	}

	return parts, nil
}

// copyPartUpload represents one in-flight server-side multipart copy on the
// destination backend. Implementations write completed part metadata at index
// part.Index-1, so concurrent copyPart calls need no mutex or post-sort.
type copyPartUpload interface {
	copyPart(ctx context.Context, p part) error
	complete(ctx context.Context) error
	abort(ctx context.Context)
}

// multipartCopyDest is an optional Client capability for ranged server-side
// multipart copies (S3 UploadPartCopy, Azure StageBlockFromURL).
type multipartCopyDest interface {
	// multipartCopyThreshold returns the object size at or above which copies
	// from src should be split into parts, or <= 0 when multipart copy is
	// unsupported for the (src, dest) pair.
	multipartCopyThreshold(src Client) int64
	newMultipartCopy(ctx context.Context, src Client, srcKey, destKey string, numParts int) (copyPartUpload, error)
}

// withSem acquires one permit from sem for the duration of fn. Only leaf RPC
// operations call withSem — no parent coordinator holds a permit while waiting
// on child goroutines, making nested semaphore deadlocks structurally impossible.
func withSem(ctx context.Context, sem *semaphore.Weighted, fn func() error) error {
	if sem != nil {
		if err := sem.Acquire(ctx, 1); err != nil {
			return err
		}
		defer sem.Release(1)
	}
	return fn()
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
	sem  *semaphore.Weighted

	bytes atomic.Int64

	logger *zap.Logger
}

func (dc *directCopier) copy(ctx context.Context, copyAttr CopyAttr) error {
	dc.logger.Debug("copy object", zap.String("src", copyAttr.Src.Key), zap.String("dest", copyAttr.DestKey))

	if md, ok := dc.dest.(multipartCopyDest); ok {
		threshold := md.multipartCopyThreshold(dc.src)
		if threshold > 0 && copyAttr.Src.Length >= threshold && copyAttr.Src.Length > _minPartSize {
			return dc.copyMultipart(ctx, md, copyAttr)
		}
	}

	i := CopyObjectInput{SrcCli: dc.src, SrcAttr: copyAttr.Src, DestKey: copyAttr.DestKey}
	err := withSem(ctx, dc.sem, func() error {
		return dc.dest.CopyObject(ctx, i)
	})
	if err != nil {
		return fmt.Errorf("storage: direct copier copy object: %w", err)
	}

	dc.bytes.Add(copyAttr.Src.Length)

	return nil
}

func (dc *directCopier) copyMultipart(ctx context.Context, md multipartCopyDest, copyAttr CopyAttr) (err error) {
	parts, err := splitIntoParts(copyAttr.Src.Length)
	if err != nil {
		return fmt.Errorf("storage: direct copier split parts: %w", err)
	}

	var mp copyPartUpload
	err = withSem(ctx, dc.sem, func() error {
		var createErr error
		mp, createErr = md.newMultipartCopy(ctx, dc.src, copyAttr.Src.Key, copyAttr.DestKey, len(parts))
		return createErr
	})
	if err != nil {
		return fmt.Errorf("storage: direct copier start multipart copy: %w", err)
	}

	var copied atomic.Int64
	defer func() {
		if err != nil {
			mp.abort(ctx)
			if n := copied.Load(); n > 0 {
				dc.bytes.Add(-n)
			}
		}
	}()

	g, subCtx := errgroup.WithContext(ctx)
	g.SetLimit(_maxCopyPartParallelism)
	for _, p := range parts {
		g.Go(func() error {
			return withSem(subCtx, dc.sem, func() error {
				if err := mp.copyPart(subCtx, p); err != nil {
					return err
				}
				copied.Add(p.Size)
				dc.bytes.Add(p.Size)
				return nil
			})
		})
	}
	if err = g.Wait(); err != nil {
		return fmt.Errorf("storage: direct copier copy part: %w", err)
	}

	err = withSem(ctx, dc.sem, func() error {
		return mp.complete(ctx)
	})
	if err != nil {
		return fmt.Errorf("storage: direct copier complete multipart copy: %w", err)
	}

	return nil
}

func (dc *directCopier) copied() int64 { return dc.bytes.Load() }

func (dc *directCopier) reset() { dc.bytes.Store(0) }

// streamingCopier downloads from src and uploads to dest, so the object is
// streamed through this process.
type streamingCopier struct {
	src  Client
	dest Client
	sem  *semaphore.Weighted

	bytes atomic.Int64

	logger *zap.Logger
}

func (sc *streamingCopier) copy(ctx context.Context, copyAttr CopyAttr) error {
	sc.logger.Debug("copy object", zap.String("src_key", copyAttr.Src.Key), zap.String("dest_key", copyAttr.DestKey))

	return withSem(ctx, sc.sem, func() error {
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
	})
}

func (sc *streamingCopier) copied() int64 { return sc.bytes.Load() }

func (sc *streamingCopier) reset() { sc.bytes.Store(0) }

func newCopier(src, dest Client, streaming bool, sem *semaphore.Weighted) copier {
	logger := log.L().With(
		zap.String("src", src.Config().Bucket),
		zap.String("dest", dest.Config().Bucket),
	)

	if streaming {
		return &streamingCopier{src: src, dest: dest, sem: sem, logger: logger.With(zap.String("copier", "streaming"))}
	}

	return &directCopier{src: src, dest: dest, sem: sem, logger: logger.With(zap.String("copier", "direct"))}
}
