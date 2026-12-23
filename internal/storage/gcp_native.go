package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"os"
	"slices"
	"strings"
	"sync/atomic"

	"cloud.google.com/go/storage"
	"github.com/samber/lo/mutable"
	"go.uber.org/zap"
	"golang.org/x/oauth2/google"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/retry"
)

var _ Client = (*gcpNativeClient)(nil)

type gcpNativeClient struct {
	client *storage.Client

	projectID string
	cfg       Config
}

func (gcm *gcpNativeClient) UploadObject(ctx context.Context, i UploadObjectInput) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wc := gcm.client.Bucket(gcm.cfg.Bucket).Object(i.Key).NewWriter(ctx)
	if _, err := io.Copy(wc, i.Body); err != nil {
		cancel()
		_ = wc.Close()
		return fmt.Errorf("storage: gcp native upload object: %w", err)
	}
	return wc.Close()
}

func (gcm *gcpNativeClient) CopyObject(ctx context.Context, i CopyObjectInput) error {
	srcCli, ok := i.SrcCli.(*gcpNativeClient)
	if !ok {
		return fmt.Errorf("storage: gcp native copy object only supports a gcp native source client")
	}

	srcObj := gcm.client.Bucket(srcCli.cfg.Bucket).Object(i.SrcAttr.Key)
	dstObj := gcm.client.Bucket(gcm.cfg.Bucket).Object(i.DestKey)

	if _, err := dstObj.CopierFrom(srcObj).Run(ctx); err != nil {
		return fmt.Errorf("storage: gcp native copy object from %s to %s: %w", i.SrcAttr.Key, i.DestKey, err)
	}

	return nil
}

func (gcm *gcpNativeClient) HeadObject(ctx context.Context, key string) (ObjectAttr, error) {
	obj := gcm.client.Bucket(gcm.cfg.Bucket).Object(key)
	attrs, err := obj.Attrs(ctx)
	if err != nil {
		return ObjectAttr{}, wrapObjectErr("gcp native head object", err, errors.Is(err, storage.ErrObjectNotExist))
	}

	return ObjectAttr{Key: key, Length: attrs.Size}, nil
}

func (gcm *gcpNativeClient) GetObject(ctx context.Context, key string) (*Object, error) {
	reader, err := gcm.client.Bucket(gcm.cfg.Bucket).Object(key).NewReader(ctx)
	if err != nil {
		return nil, wrapObjectErr("gcp native get object", err, errors.Is(err, storage.ErrObjectNotExist))
	}

	return &Object{Length: reader.Attrs.Size, Body: reader}, nil
}

func (gcm *gcpNativeClient) DeleteObject(ctx context.Context, key string) error {
	return retry.Do(ctx, func() error {
		if err := gcm.client.Bucket(gcm.cfg.Bucket).Object(key).Delete(ctx); err != nil {
			notFound := errors.Is(err, storage.ErrObjectNotExist)
			wrapped := wrapObjectErr("gcp native delete object", err, notFound)
			if notFound {
				return retry.Unrecoverable(wrapped)
			}
			return wrapped
		}
		return nil
	})
}

// NewObjectIter constructs the GCS object iterator lazily inside the
// sequence, so no request is made until the range starts. It fetches pages
// synchronously and keeps no background goroutine.
func (gcm *gcpNativeClient) NewObjectIter(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
	return func(yield func(ObjectAttr, error) bool) {
		delimiter := ""
		if !recursive {
			delimiter = "/"
		}

		iter := gcm.client.Bucket(gcm.cfg.Bucket).Objects(ctx, &storage.Query{
			Prefix:    prefix,
			Delimiter: delimiter,
		})

		for {
			next, err := iter.Next()
			if err != nil {
				if errors.Is(err, iterator.Done) {
					return
				}
				yield(ObjectAttr{}, fmt.Errorf("storage: gcp native list prefix: %w", err))
				return
			}
			if !yield(ObjectAttr{Key: next.Name, Length: next.Size}, nil) {
				return
			}
		}
	}
}

func (gcm *gcpNativeClient) BucketExist(ctx context.Context, _ string) (bool, error) {
	bucket := gcm.client.Bucket(gcm.cfg.Bucket)
	_, err := bucket.Attrs(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrBucketNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("storage: gcp native get bucket attrs: %w", err)
	}

	return true, nil
}

func (gcm *gcpNativeClient) CreateBucket(ctx context.Context) error {
	if err := gcm.client.Bucket(gcm.cfg.Bucket).Create(ctx, gcm.projectID, nil); err != nil {
		return fmt.Errorf("storage: gcp native create bucket: %w", err)
	}
	return nil
}

func (gcm *gcpNativeClient) Config() Config {
	return gcm.cfg
}

// isStandardGCSEndpoint reports whether the configured endpoint points at the
// public Google Cloud Storage service (rather than a custom emulator host).
//
// The storage factory in factory.go always builds Config.Endpoint via
// net.JoinHostPort(address, port), so for a normal GCS backup the endpoint is
// something like "storage.googleapis.com:443" — never empty. Passing that host
// to option.WithEndpoint() makes cloud.google.com/go/storage.NewClient treat it
// as a custom endpoint and inject conflicting auth handling, which collides
// with the explicit option.WithCredentials() below and fails client init with
// "dialing: multiple credential options provided".
//
// For the standard GCS host the native client must use its own default
// endpoints, so WithEndpoint must be skipped entirely. WithEndpoint is only
// appropriate for a genuine non-GCS host (e.g. a fake-gcs-server emulator).
func isStandardGCSEndpoint(endpoint string) bool {
	if endpoint == "" {
		return true
	}
	host := endpoint
	if idx := strings.LastIndex(host, ":"); idx != -1 {
		// strip the ":port" suffix that net.JoinHostPort always appends
		host = host[:idx]
	}
	return host == "" ||
		host == "storage.googleapis.com" ||
		strings.HasSuffix(host, ".storage.googleapis.com") ||
		host == "www.googleapis.com" ||
		host == "googleapis.com"
}

func newGCPNativeClient(ctx context.Context, cfg Config) (*gcpNativeClient, error) {
	// This client only knows how to read a service account key file. Say so
	// here: without the check a missing path surfaces as a bare
	// "storage: gcp native read credentials file: open :" from the read below.
	if cfg.Credential.Type != GCPCredJSON {
		return nil, fmt.Errorf("storage: gcp native needs a service account credentials file, got credential type %s",
			cfg.Credential.Type)
	}

	var opts []option.ClientOption
	// Only set a custom endpoint for a genuine non-GCS host (an emulator).
	// For the standard GCS service we must leave the endpoint unset so the
	// native client uses its own defaults — otherwise WithEndpoint +
	// WithCredentials collide ("multiple credential options provided").
	if !isStandardGCSEndpoint(cfg.Endpoint) {
		address := "https://"
		if !cfg.UseSSL {
			address = "http://"
		}

		address = address + cfg.Endpoint + "/storage/v1/"
		opts = append(opts, option.WithEndpoint(address))
	}

	// Read the credentials file
	jsonData, err := os.ReadFile(cfg.Credential.GCPCredJSON)
	if err != nil {
		return nil, fmt.Errorf("storage: gcp native read credentials file: %w", err)
	}

	// Only service account keys are supported, getProjectID below requires the
	// project_id field that only they carry.
	creds, err := google.CredentialsFromJSONWithType(ctx, jsonData, google.ServiceAccount, storage.ScopeReadWrite)
	if err != nil {
		return nil, fmt.Errorf("storage: gcp native create credentials from JSON: %w", err)
	}
	projectID, err := getProjectID(jsonData)
	if err != nil {
		return nil, fmt.Errorf("storage: gcp native get project id: %w", err)
	}
	opts = append(opts, option.WithCredentials(creds))

	client, err := storage.NewClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("storage: create gcp native client: %w", err)
	}

	return &gcpNativeClient{client: client, cfg: cfg, projectID: projectID}, nil
}

func getProjectID(byts []byte) (string, error) {
	var data map[string]any
	if err := json.Unmarshal(byts, &data); err != nil {
		return "", fmt.Errorf("storage: parse gcp credential json file: %w", err)
	}

	propertyValue, ok := data["project_id"]
	if !ok {
		return "", fmt.Errorf("storage: gcp native get project id: project_id not found in credentials file")
	}

	projectID := fmt.Sprintf("%v", propertyValue)
	return projectID, nil
}

var _ Copier = (*gcpNativeCopier)(nil)

// gcpNativeCopier copies objects within Google Cloud Storage using the native
// objects.rewrite API (CopierFrom), reporting incremental progress after each
// rewrite step and rolling back uncommitted bytes if a multi-step rewrite fails.
type gcpNativeCopier struct {
	src    *gcpNativeClient
	dest   *gcpNativeClient
	sem    *semaphore.Weighted
	logger *zap.Logger
}

func newGCPNativeCopier(src, dest *gcpNativeClient, concurrency int) *gcpNativeCopier {
	if concurrency <= 0 {
		concurrency = _defaultCopyConcurrency
	}
	return &gcpNativeCopier{
		src:  src,
		dest: dest,
		sem:  semaphore.NewWeighted(int64(concurrency)),
		logger: log.L().With(
			zap.String("src", src.cfg.Bucket),
			zap.String("dest", dest.cfg.Bucket),
			zap.String("copier", "gcp_native"),
		),
	}
}

func (g *gcpNativeCopier) CopyObjects(ctx context.Context, attrs []CopyAttr, opts ...CopyOpt) error {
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
		if err := g.sem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		eg.Go(func() error {
			defer g.sem.Release(1)
			return g.copyOne(subCtx, attr, o.Copied)
		})
	}

	waitErr := eg.Wait()
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: gcp native copier acquire semaphore: %w", acquireErr)
	}
	return nil
}

func (g *gcpNativeCopier) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...CopyOpt) error {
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
	for src, err := range g.src.NewObjectIter(subCtx, srcPrefix, true) {
		if err != nil {
			iterErr = fmt.Errorf("storage: gcp native copier iter object: %w", err)
			cancel()
			break
		}
		if src.IsEmpty() && strings.HasSuffix(src.Key, "/") {
			continue
		}
		if err := g.sem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		attr := CopyAttr{Src: src, DestKey: strings.Replace(src.Key, srcPrefix, destPrefix, 1)}
		eg.Go(func() error {
			defer g.sem.Release(1)
			return g.copyOne(subCtx, attr, o.Copied)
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
		return fmt.Errorf("storage: gcp native copier acquire semaphore: %w", acquireErr)
	}
	return nil
}

func (g *gcpNativeCopier) copyOne(ctx context.Context, copyAttr CopyAttr, copied *atomic.Int64) error {
	g.logger.Debug("copy object", zap.String("src_key", copyAttr.Src.Key), zap.String("dest_key", copyAttr.DestKey))

	srcObj := g.dest.client.Bucket(g.src.cfg.Bucket).Object(copyAttr.Src.Key)
	dstObj := g.dest.client.Bucket(g.dest.cfg.Bucket).Object(copyAttr.DestKey).
		Retryer(storage.WithPolicy(storage.RetryAlways))

	var reported int64
	cp := dstObj.CopierFrom(srcObj)
	cp.ProgressFunc = func(copiedBytes, _ uint64) {
		cur := int64(min(copiedBytes, uint64(math.MaxInt64)))
		if delta := cur - reported; delta > 0 {
			reported = cur
			if copied != nil {
				copied.Add(delta)
			}
		}
	}

	if _, err := cp.Run(ctx); err != nil {
		if reported > 0 && copied != nil {
			copied.Add(-reported)
		}
		return wrapObjectErr(
			fmt.Sprintf("gcp native copy object from %s/%s to %s/%s", g.src.cfg.Bucket, copyAttr.Src.Key, g.dest.cfg.Bucket, copyAttr.DestKey),
			err,
			errors.Is(err, storage.ErrObjectNotExist),
		)
	}

	if copyAttr.Src.Length > reported && copied != nil {
		copied.Add(copyAttr.Src.Length - reported)
	}

	return nil
}
