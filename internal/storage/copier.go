package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/samber/lo/mutable"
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

// CopyMode selects how bytes move between a Copier's source and destination.
//
//go:generate stringer -type=CopyMode -linecomment
type CopyMode uint8

const (
	// CopyModeAuto uses a backend-native copy when both endpoints sit on the
	// same backend, and streams through this process otherwise.
	CopyModeAuto CopyMode = iota // auto
	// CopyModeDirect requires a backend-native copy without streaming bytes
	// through this process.
	CopyModeDirect // direct
	// CopyModeStreaming downloads from the source and uploads to the
	// destination through this process.
	CopyModeStreaming // streaming
)

// CopierOpt configures a Copier between a source and destination Client.
type CopierOpt struct {
	// Mode selects how bytes move between Src and Dest. The zero value is
	// CopyModeAuto.
	Mode CopyMode

	// Concurrency bounds in-flight leaf I/O operations across all CopyObjects
	// and CopyPrefix calls sharing this Copier. Non-positive values use the
	// default concurrency.
	Concurrency int

	// MultipartThreshold is the object size in bytes above which backends with
	// server-side multipart copy split an object into parts. Non-positive
	// values use the backend default.
	MultipartThreshold int64
}

// CopyOptions holds per-call options for Copier.CopyObjects and Copier.CopyPrefix.
type CopyOptions struct {
	// Copied accumulates the net effective bytes copied by the call. Partial
	// bytes from failed attempts or failed objects are subtracted before the
	// error surfaces. Nil disables byte tracking for the call.
	Copied *atomic.Int64
}

// CopyOpt configures a single CopyObjects or CopyPrefix call.
type CopyOpt func(*CopyOptions)

// WithCopied records a call's net copied bytes into dst.
func WithCopied(dst *atomic.Int64) CopyOpt {
	return func(o *CopyOptions) {
		o.Copied = dst
	}
}

// Copier transfers objects from a fixed source Client to a fixed destination
// Client under a shared concurrency budget. Implementations must be safe for
// concurrent use by multiple goroutines.
type Copier interface {
	CopyObjects(ctx context.Context, attrs []CopyAttr, opts ...CopyOpt) error
	CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...CopyOpt) error
}

const _defaultCopyConcurrency = 128

var _ Copier = (*streamCopier)(nil)

// streamCopier downloads objects from src and uploads them to dest through this
// process, serving cross-provider, cross-endpoint, and explicit streaming copies.
type streamCopier struct {
	src    Client
	dest   Client
	sem    *semaphore.Weighted
	logger *zap.Logger
}

func newStreamCopier(src, dest Client, concurrency int) *streamCopier {
	if concurrency <= 0 {
		concurrency = _defaultCopyConcurrency
	}
	return &streamCopier{
		src:  src,
		dest: dest,
		sem:  semaphore.NewWeighted(int64(concurrency)),
		logger: log.L().With(
			zap.String("src", src.Config().Bucket),
			zap.String("dest", dest.Config().Bucket),
			zap.String("copier", "stream"),
		),
	}
}

func (sc *streamCopier) CopyObjects(ctx context.Context, attrs []CopyAttr, opts ...CopyOpt) error {
	var o CopyOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	shuffled := slices.Clone(attrs)
	mutable.Shuffle(shuffled)

	innerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, subCtx := errgroup.WithContext(innerCtx)

	var acquireErr error
	for _, attr := range shuffled {
		if attr.Src.IsEmpty() && strings.HasSuffix(attr.Src.Key, "/") {
			continue
		}
		if err := sc.sem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		g.Go(func() error {
			defer sc.sem.Release(1)
			return sc.copyOne(subCtx, attr, o.Copied)
		})
	}

	waitErr := g.Wait()
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: stream copier acquire semaphore: %w", acquireErr)
	}
	return nil
}

func (sc *streamCopier) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...CopyOpt) error {
	var o CopyOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	innerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, subCtx := errgroup.WithContext(innerCtx)

	var iterErr, acquireErr error
	for src, err := range sc.src.NewObjectIter(subCtx, srcPrefix, true) {
		if err != nil {
			iterErr = fmt.Errorf("storage: stream copier iter object: %w", err)
			cancel()
			break
		}
		if src.IsEmpty() && strings.HasSuffix(src.Key, "/") {
			continue
		}
		if err := sc.sem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		attr := CopyAttr{Src: src, DestKey: strings.Replace(src.Key, srcPrefix, destPrefix, 1)}
		g.Go(func() error {
			defer sc.sem.Release(1)
			return sc.copyOne(subCtx, attr, o.Copied)
		})
	}

	waitErr := g.Wait()
	if waitErr != nil && !errors.Is(waitErr, context.Canceled) {
		return waitErr
	}
	if iterErr != nil {
		return iterErr
	}
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: stream copier acquire semaphore: %w", acquireErr)
	}
	return nil
}

func (sc *streamCopier) copyOne(ctx context.Context, copyAttr CopyAttr, copied *atomic.Int64) error {
	sc.logger.Debug("copy object", zap.String("src_key", copyAttr.Src.Key), zap.String("dest_key", copyAttr.DestKey))

	return retry.Do(ctx, func() error {
		obj, err := sc.src.GetObject(ctx, copyAttr.Src.Key)
		if err != nil {
			wrapped := fmt.Errorf("storage: stream copier get object: %w", err)
			if errors.Is(err, ErrObjectNotFound) {
				return retry.Unrecoverable(wrapped)
			}
			return wrapped
		}
		defer obj.Body.Close()

		tr := newTrackReader(obj.Body, copied)
		i := UploadObjectInput{Body: tr, Key: copyAttr.DestKey, Size: copyAttr.Src.Length}
		if err := sc.dest.UploadObject(ctx, i); err != nil {
			if tr.attempt > 0 && copied != nil {
				copied.Add(-tr.attempt)
			}
			return fmt.Errorf("storage: stream copier upload object: %w", err)
		}

		return nil
	})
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
		if t.total != nil {
			t.total.Add(int64(n))
		}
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
