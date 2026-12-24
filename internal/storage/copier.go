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

	"github.com/zilliztech/milvus-backup/internal/cfg"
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
	// same backend (including cross-account Azure Blob Storage within the same
	// Azure cloud), and streams through this process otherwise.
	CopyModeAuto CopyMode = iota // auto
	// CopyModeDirect requires a backend-native copy without streaming bytes
	// through this process.
	CopyModeDirect // direct
	// CopyModeStreaming downloads from the source and uploads to the
	// destination through this process.
	CopyModeStreaming // streaming
)

// ParseCopyMode parses a transfer mode name ("auto", "direct", "streaming")
// into a CopyMode. An empty string selects CopyModeAuto.
func ParseCopyMode(mode string) (CopyMode, error) {
	switch mode {
	case "", cfg.TransferAuto:
		return CopyModeAuto, nil
	case cfg.TransferDirect:
		return CopyModeDirect, nil
	case cfg.TransferStreaming:
		return CopyModeStreaming, nil
	default:
		return CopyModeAuto, fmt.Errorf("storage: unsupported copy mode %q", mode)
	}
}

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

// NewCopier constructs a Copier transferring objects from src to dest under opt.
//
// In CopyModeAuto, compatible concrete clients on the same backend (or across
// Azure storage accounts within the same Azure cloud) use a backend-native
// copier, and all other pairs fall back to streamCopier. In CopyModeDirect,
// incompatible client pairs fail immediately instead of streaming.
func NewCopier(src, dest Client, opt CopierOpt) (Copier, error) {
	if src == nil || dest == nil {
		return nil, errors.New("storage: new copier requires non-nil src and dest clients")
	}

	srcCfg, destCfg := src.Config(), dest.Config()

	var (
		cp   Copier
		kind string
	)

	switch opt.Mode {
	case CopyModeStreaming:
		cp, kind = newStreamCopier(src, dest, opt.Concurrency), "stream"
	case CopyModeDirect:
		var err error
		cp, kind, err = newDirectCopier(src, dest, srcCfg, destCfg, opt)
		if err != nil {
			return nil, err
		}
	case CopyModeAuto:
		if canAutoDirectCopy(srcCfg, destCfg) {
			if direct, directKind, err := newDirectCopier(src, dest, srcCfg, destCfg, opt); err == nil {
				cp, kind = direct, directKind
			}
		}
		if cp == nil {
			cp, kind = newStreamCopier(src, dest, opt.Concurrency), "stream"
		}
	default:
		return nil, fmt.Errorf("storage: unsupported copy mode %q", opt.Mode)
	}

	log.Info("create storage copier",
		zap.String("mode", opt.Mode.String()),
		zap.String("copier", kind),
		zap.String("src_provider", srcCfg.Provider),
		zap.String("src_bucket", srcCfg.Bucket),
		zap.String("dest_provider", destCfg.Provider),
		zap.String("dest_bucket", destCfg.Bucket),
		zap.Int("concurrency", normalizeCopyConcurrency(opt.Concurrency)))

	return cp, nil
}

func normalizeCopyConcurrency(concurrency int) int {
	if concurrency <= 0 {
		return _defaultCopyConcurrency
	}
	return concurrency
}

func parseCopyOptions(opts []CopyOpt) CopyOptions {
	var o CopyOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	return o
}

type copyFunc func(ctx context.Context, attr CopyAttr, copied *atomic.Int64) error

// copyRunner implements Copier.CopyObjects and Copier.CopyPrefix on top of a
// per-object copy callback, an object-level semaphore, and a source Client for
// prefix listing. Concrete copiers embed it so concurrency limiting, optional
// shuffling, directory-placeholder skipping, key remapping, and cancellation
// live in one place.
type copyRunner struct {
	listSrc Client
	objSem  *semaphore.Weighted
	shuffle bool
	label   string
	copyOne copyFunc
}

func newCopyRunner(src Client, concurrency int, shuffle bool, label string, copyOne copyFunc) copyRunner {
	return copyRunner{
		listSrc: src,
		objSem:  semaphore.NewWeighted(int64(normalizeCopyConcurrency(concurrency))),
		shuffle: shuffle,
		label:   label,
		copyOne: copyOne,
	}
}

func (r *copyRunner) CopyObjects(ctx context.Context, attrs []CopyAttr, opts ...CopyOpt) error {
	o := parseCopyOptions(opts)

	items := attrs
	if r.shuffle {
		items = slices.Clone(attrs)
		mutable.Shuffle(items)
	}

	eg, subCtx := errgroup.WithContext(ctx)

	var acquireErr error
	for _, attr := range items {
		if attr.Src.IsDirPlaceholder() {
			continue
		}
		if err := r.objSem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			break
		}
		eg.Go(func() error {
			defer r.objSem.Release(1)
			return r.copyOne(subCtx, attr, o.Copied)
		})
	}

	if err := eg.Wait(); err != nil {
		return err
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: %s copier acquire semaphore: %w", r.label, acquireErr)
	}
	return nil
}

func (r *copyRunner) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...CopyOpt) error {
	o := parseCopyOptions(opts)

	innerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	eg, subCtx := errgroup.WithContext(innerCtx)

	var iterErr, acquireErr error
	for src, err := range r.listSrc.NewObjectIter(subCtx, srcPrefix, true) {
		if err != nil {
			iterErr = fmt.Errorf("storage: %s copier iter object: %w", r.label, err)
			cancel()
			break
		}
		if src.IsDirPlaceholder() {
			continue
		}
		if err := r.objSem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		attr := CopyAttr{Src: src, DestKey: strings.Replace(src.Key, srcPrefix, destPrefix, 1)}
		eg.Go(func() error {
			defer r.objSem.Release(1)
			return r.copyOne(subCtx, attr, o.Copied)
		})
	}

	waitErr := eg.Wait()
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
		return fmt.Errorf("storage: %s copier acquire semaphore: %w", r.label, acquireErr)
	}
	return nil
}

// canAutoDirectCopy reports whether CopyModeAuto should pick a backend-native
// copier instead of streaming through this process.
//
// Most backends require SameBackend (same provider, endpoint, region, and TLS
// setting). Azure Blob Storage's Copy Blob From URL and Put Block From URL
// natively copy across storage accounts and regions within the same Azure
// cloud using a source SAS token (minted and cached by azureClient.sourceSAS),
// so two Azure clients sharing the same cloud endpoint qualify even when their
// storage account or region differs.
func canAutoDirectCopy(src, dest Config) bool {
	if SameBackend(src, dest) {
		return true
	}
	return sameAzureCloud(src, dest)
}

func sameAzureCloud(a, b Config) bool {
	return a.Provider == cfg.ProviderAzure &&
		b.Provider == cfg.ProviderAzure &&
		strings.TrimSuffix(a.Endpoint, ":443") == strings.TrimSuffix(b.Endpoint, ":443")
}

func newDirectCopier(src, dest Client, srcCfg, destCfg Config, opt CopierOpt) (Copier, string, error) {
	if s, ok := src.(*localClient); ok {
		if d, ok := dest.(*localClient); ok {
			return newLocalCopier(s, d, opt.Concurrency), "local", nil
		}
	}
	if s, ok := src.(*gcpNativeClient); ok {
		if d, ok := dest.(*gcpNativeClient); ok {
			return newGCPNativeCopier(s, d, opt.Concurrency), "gcp_native", nil
		}
	}
	if s, ok := unwrapMinioClient(src); ok {
		if d, ok := unwrapMinioClient(dest); ok {
			return newMinioCopier(s, d, opt.Concurrency), "minio", nil
		}
	}
	if s, ok := src.(*s3Client); ok {
		if d, ok := dest.(*s3Client); ok {
			return newS3Copier(s, d, opt), "s3", nil
		}
	}
	if s, ok := src.(*azureClient); ok {
		if d, ok := dest.(*azureClient); ok {
			return newAzureCopier(s, d, opt), "azure", nil
		}
	}

	return nil, "", fmt.Errorf("storage: direct copy is not supported between %s and %s",
		providerLabel(srcCfg), providerLabel(destCfg))
}

func providerLabel(c Config) string {
	if c.Provider == "" {
		return "unknown"
	}
	return c.Provider
}

var _ Copier = (*streamCopier)(nil)

// streamCopier downloads objects from src and uploads them to dest through this
// process, serving cross-provider, cross-endpoint, and explicit streaming copies.
type streamCopier struct {
	copyRunner
	src    Client
	dest   Client
	logger *zap.Logger
}

func newStreamCopier(src, dest Client, concurrency int) *streamCopier {
	sc := &streamCopier{
		src:  src,
		dest: dest,
		logger: log.L().With(
			zap.String("src", src.Config().Bucket),
			zap.String("dest", dest.Config().Bucket),
			zap.String("copier", "stream"),
		),
	}
	sc.copyRunner = newCopyRunner(src, concurrency, true, "stream", sc.copyOne)
	return sc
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
