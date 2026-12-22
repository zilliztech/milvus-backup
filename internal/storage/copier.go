package storage

import (
	"context"
	"fmt"
	"io"
	"iter"
	"sync/atomic"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/retry"
)

type CopyAttr struct {
	Src     ObjectAttr
	DestKey string
}

func sliceCopyAttrs(attrs []CopyAttr) iter.Seq2[CopyAttr, error] {
	return func(yield func(CopyAttr, error) bool) {
		for _, attr := range attrs {
			if !yield(attr, nil) {
				return
			}
		}
	}
}

func acquireSem(ctx context.Context, sem *semaphore.Weighted) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sem == nil {
		return func() {}, nil
	}
	if err := sem.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	return func() { sem.Release(1) }, nil
}

// runObjectCopies drives per-object copies where one object consumes one permit
// from sem, canceling in-flight copies promptly on iteration error or caller
// cancellation.
func runObjectCopies(
	ctx context.Context,
	sem *semaphore.Weighted,
	attrs iter.Seq2[CopyAttr, error],
	copyOne func(context.Context, CopyAttr) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, subCtx := errgroup.WithContext(ctx)

	var loopErr error
	for attr, err := range attrs {
		if err != nil {
			loopErr = err
			break
		}

		release, acqErr := acquireSem(subCtx, sem)
		if acqErr != nil {
			// If subCtx was canceled while parent ctx is still live, an
			// in-flight copyOne failed inside g; let g.Wait() report that
			// root cause instead of masking it with subCtx.Err().
			if ctx.Err() != nil {
				loopErr = fmt.Errorf("storage: acquire semaphore: %w", acqErr)
			}
			break
		}
		g.Go(func() error {
			defer release()
			return copyOne(subCtx, attr)
		})
	}

	if loopErr != nil {
		cancel()
	}

	waitErr := g.Wait()
	if loopErr != nil {
		return loopErr
	}
	return waitErr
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
	copy(ctx context.Context, attrs iter.Seq2[CopyAttr, error]) error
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

func (dc *directCopier) copy(ctx context.Context, attrs iter.Seq2[CopyAttr, error]) error {
	return runObjectCopies(ctx, dc.sem, attrs, dc.copyObject)
}

func (dc *directCopier) copyObject(ctx context.Context, copyAttr CopyAttr) error {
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
	sem  *semaphore.Weighted

	bytes atomic.Int64

	logger *zap.Logger
}

func (sc *streamingCopier) copy(ctx context.Context, attrs iter.Seq2[CopyAttr, error]) error {
	return runObjectCopies(ctx, sc.sem, attrs, sc.copyObject)
}

func (sc *streamingCopier) copyObject(ctx context.Context, copyAttr CopyAttr) error {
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

func newCopier(src, dest Client, sem *semaphore.Weighted, streaming bool) copier {
	logger := log.L().With(
		zap.String("src", src.Config().Bucket),
		zap.String("dest", dest.Config().Bucket),
	)

	if streaming {
		return &streamingCopier{src: src, dest: dest, sem: sem, logger: logger.With(zap.String("copier", "streaming"))}
	}

	return &directCopier{src: src, dest: dest, sem: sem, logger: logger.With(zap.String("copier", "direct"))}
}
