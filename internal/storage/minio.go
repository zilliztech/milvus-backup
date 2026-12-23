package storage

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/minio/minio-go/v7"
	"github.com/samber/lo/mutable"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/retry"
)

var _ Client = (*minioClient)(nil)

// minioClient implements Client against the GCS XML API through minio-go, the
// one backend that cannot ride the shared S3 adapter: its static-credential
// flow is legacy SigV2 and its bearer-token flow rewrites x-amz headers into
// x-goog ones (see gcp.go), neither of which aws-sdk-go-v2 offers. It is
// reached only through the gcpClient wrapper in gcp.go.
type minioClient struct {
	cfg Config

	logger *zap.Logger

	cli *minio.Client
}

func newInternalMinio(storeCfg Config, opts *minio.Options) (*minioClient, error) {
	if storeCfg.CACertPath != "" {
		// minio-go's TLS configuration is reachable only through the
		// transport, so trusting a private CA means supplying one.
		tr, err := tlsTransport(storeCfg.CACertPath)
		if err != nil {
			return nil, err
		}
		opts.Transport = tr
	}

	cli, err := minio.New(storeCfg.Endpoint, opts)
	if err != nil {
		return nil, fmt.Errorf("storage: create %s client: %w", storeCfg.Provider, err)
	}

	logger := log.L().With(zap.String("provider", storeCfg.Provider), zap.String("endpoint", storeCfg.Endpoint))

	return &minioClient{cfg: storeCfg, cli: cli, logger: logger}, nil
}

func (m *minioClient) Config() Config {
	return m.cfg
}

func (m *minioClient) s3Cfg() Config { return m.cfg }

func (m *minioClient) CopyObject(ctx context.Context, i CopyObjectInput) error {
	srcCli, ok := i.SrcCli.(s3Backed)
	if !ok {
		return fmt.Errorf("storage: minio copy object only supports an s3-compatible source client")
	}
	srcCfg := srcCli.s3Cfg()

	// The GCS XML API has no multipart copy, so server-side copies are
	// single-part regardless of size; S3-compatible providers take that path
	// through the shared adapter in s3.go.
	m.logger.Debug("copy object by single part", zap.String("src_key", i.SrcAttr.Key), zap.String("dest_key", i.DestKey))
	return m.copyObject(ctx, srcCfg, i)
}

func (m *minioClient) copyObject(ctx context.Context, srcCfg Config, i CopyObjectInput) error {
	dst := minio.CopyDestOptions{Bucket: m.cfg.Bucket, Object: i.DestKey}
	src := minio.CopySrcOptions{Bucket: srcCfg.Bucket, Object: i.SrcAttr.Key}
	return retry.Do(ctx, func() error {
		// minio-go >= v7.4.0 detects the S3 "200 OK with an embedded <Error>"
		// failure mode itself (minio-go#2306) and returns it as an error here.
		if _, err := m.cli.CopyObject(ctx, dst, src); err != nil {
			return fmt.Errorf("storage: %s copy from %s / %s to %s / %s: %w", m.cfg.Provider, srcCfg.Bucket, i.SrcAttr.Key, m.cfg.Bucket, i.DestKey, err)
		}

		return nil
	})
}

func isMinioNoSuchKey(err error) bool {
	xmlErr, ok := errors.AsType[minio.ErrorResponse](err)
	return ok && xmlErr.Code == "NoSuchKey"
}

func (m *minioClient) HeadObject(ctx context.Context, key string) (ObjectAttr, error) {
	attr, err := m.cli.StatObject(ctx, m.cfg.Bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return ObjectAttr{}, wrapObjectErr(m.cfg.Provider+" head object", err, isMinioNoSuchKey(err))
	}

	return ObjectAttr{Key: attr.Key, Length: attr.Size}, nil
}

func (m *minioClient) GetObject(ctx context.Context, key string) (*Object, error) {
	obj, err := m.cli.GetObject(ctx, m.cfg.Bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, wrapObjectErr(m.cfg.Provider+" get object", err, isMinioNoSuchKey(err))
	}

	attr, err := obj.Stat()
	if err != nil {
		_ = obj.Close()
		return nil, wrapObjectErr(m.cfg.Provider+" get object attr", err, isMinioNoSuchKey(err))
	}

	return &Object{Length: attr.Size, Body: obj}, nil
}

func (m *minioClient) UploadObject(ctx context.Context, i UploadObjectInput) error {
	size := int64(-1)
	if i.Size > 0 {
		size = i.Size
	}
	if _, err := m.cli.PutObject(ctx, m.cfg.Bucket, i.Key, i.Body, size, minio.PutObjectOptions{}); err != nil {
		return fmt.Errorf("storage: %s upload object: %w", m.cfg.Provider, err)
	}

	return nil
}

func (m *minioClient) DeleteObject(ctx context.Context, key string) error {
	return retry.Do(ctx, func() error {
		if err := m.cli.RemoveObject(ctx, m.cfg.Bucket, key, minio.RemoveObjectOptions{}); err != nil {
			notFound := isMinioNoSuchKey(err)
			wrapped := wrapObjectErr(m.cfg.Provider+" delete object", err, notFound)
			if notFound {
				return retry.Unrecoverable(wrapped)
			}
			return wrapped
		}

		return nil
	})
}

// NewObjectIter lists objects in the bucket under prefix. minio-go's
// ListObjects runs on a background goroutine that only returns once its
// context is canceled and the channel is drained, so the sequence cancels
// and drains in a defer. That defer runs whenever the range ends —
// exhausted, cut short by a break or return, or stopped by a listing error —
// and guarantees the goroutine exits; draining a fully-exhausted channel
// returns immediately.
func (m *minioClient) NewObjectIter(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
	return func(yield func(ObjectAttr, error) bool) {
		opt := minio.ListObjectsOptions{Prefix: prefix, Recursive: recursive}
		subCtx, cancel := context.WithCancel(ctx)
		objCh := m.cli.ListObjects(subCtx, m.cfg.Bucket, opt)
		defer func() {
			cancel()
			for range objCh {
			}
		}()

		for item := range objCh {
			if item.Err != nil {
				yield(ObjectAttr{}, fmt.Errorf("storage: %s list prefix: %w", m.cfg.Provider, item.Err))
				return
			}
			if !yield(ObjectAttr{Key: item.Key, Length: item.Size}, nil) {
				return
			}
		}
	}
}

// BucketExist checks if the bucket exists by listing a single object.
// We use ListObjects instead of BucketExists (HEAD bucket) to minimize
// required S3 permissions. MaxKeys=1 avoids iterating the entire bucket,
// which can timeout on large buckets, while preserving caller context
// propagation.
func (m *minioClient) BucketExist(ctx context.Context, prefix string) (bool, error) {
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	objCh := m.cli.ListObjects(subCtx, m.cfg.Bucket, minio.ListObjectsOptions{
		Prefix:  prefix,
		MaxKeys: 1,
	})

	obj, ok := <-objCh
	if !ok {
		return true, nil
	}

	if obj.Err != nil {
		if minio.ToErrorResponse(obj.Err).Code == "NoSuchBucket" {
			return false, nil
		}
		return false, fmt.Errorf("storage: %s list objects: %w", m.cfg.Provider, obj.Err)
	}

	return true, nil
}

func (m *minioClient) CreateBucket(ctx context.Context) error {
	if err := m.cli.MakeBucket(ctx, m.cfg.Bucket, minio.MakeBucketOptions{}); err != nil {
		return fmt.Errorf("storage: %s create bucket: %w", m.cfg.Provider, err)
	}

	return nil
}

var _ Copier = (*minioCopier)(nil)

// unwrapMinioClient extracts the underlying *minioClient from either a direct
// *minioClient or the *gcpClient wrapper that hides non-Client methods.
func unwrapMinioClient(cli Client) (*minioClient, bool) {
	switch c := cli.(type) {
	case *minioClient:
		return c, c != nil
	case *gcpClient:
		if c == nil {
			return nil, false
		}
		mc, ok := c.Client.(*minioClient)
		return mc, ok && mc != nil
	default:
		return nil, false
	}
}

// minioCopier performs server-side single-part copies across minio-backed
// clients (the GCS XML adapter, which has no multipart copy API).
type minioCopier struct {
	src    *minioClient
	dest   *minioClient
	sem    *semaphore.Weighted
	logger *zap.Logger
}

func newMinioCopier(src, dest *minioClient, concurrency int) *minioCopier {
	if concurrency <= 0 {
		concurrency = _defaultCopyConcurrency
	}
	return &minioCopier{
		src:  src,
		dest: dest,
		sem:  semaphore.NewWeighted(int64(concurrency)),
		logger: log.L().With(
			zap.String("src", src.cfg.Bucket),
			zap.String("dest", dest.cfg.Bucket),
			zap.String("copier", "minio"),
		),
	}
}

func (m *minioCopier) CopyObjects(ctx context.Context, attrs []CopyAttr, opts ...CopyOpt) error {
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
	eg, subCtx := errgroup.WithContext(innerCtx)

	var acquireErr error
	for _, attr := range shuffled {
		if attr.Src.IsEmpty() && strings.HasSuffix(attr.Src.Key, "/") {
			continue
		}
		if err := m.sem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		eg.Go(func() error {
			defer m.sem.Release(1)
			return m.copyOne(subCtx, attr, o.Copied)
		})
	}

	waitErr := eg.Wait()
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: minio copier acquire semaphore: %w", acquireErr)
	}
	return nil
}

func (m *minioCopier) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...CopyOpt) error {
	var o CopyOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	innerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	eg, subCtx := errgroup.WithContext(innerCtx)

	var iterErr, acquireErr error
	for src, err := range m.src.NewObjectIter(subCtx, srcPrefix, true) {
		if err != nil {
			iterErr = fmt.Errorf("storage: minio copier iter object: %w", err)
			cancel()
			break
		}
		if src.IsEmpty() && strings.HasSuffix(src.Key, "/") {
			continue
		}
		if err := m.sem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		attr := CopyAttr{Src: src, DestKey: strings.Replace(src.Key, srcPrefix, destPrefix, 1)}
		eg.Go(func() error {
			defer m.sem.Release(1)
			return m.copyOne(subCtx, attr, o.Copied)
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
		return fmt.Errorf("storage: minio copier acquire semaphore: %w", acquireErr)
	}
	return nil
}

func (m *minioCopier) copyOne(ctx context.Context, copyAttr CopyAttr, copied *atomic.Int64) error {
	m.logger.Debug("copy object", zap.String("src_key", copyAttr.Src.Key), zap.String("dest_key", copyAttr.DestKey))

	dst := minio.CopyDestOptions{Bucket: m.dest.cfg.Bucket, Object: copyAttr.DestKey}
	src := minio.CopySrcOptions{Bucket: m.src.cfg.Bucket, Object: copyAttr.Src.Key}
	err := retry.Do(ctx, func() error {
		// minio-go >= v7.4.0 detects the S3 "200 OK with an embedded <Error>"
		// failure mode itself (minio-go#2306) and returns it as an error here.
		if _, err := m.dest.cli.CopyObject(ctx, dst, src); err != nil {
			notFound := isMinioNoSuchKey(err)
			wrapped := wrapObjectErr(
				fmt.Sprintf("%s copy from %s/%s to %s/%s", m.dest.cfg.Provider, m.src.cfg.Bucket, copyAttr.Src.Key, m.dest.cfg.Bucket, copyAttr.DestKey),
				err,
				notFound,
			)
			if notFound {
				return retry.Unrecoverable(wrapped)
			}
			return wrapped
		}

		return nil
	})
	if err != nil {
		return err
	}

	if copied != nil {
		copied.Add(copyAttr.Src.Length)
	}
	return nil
}
