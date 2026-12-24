package storage

import (
	"context"
	"crypto/md5"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	aws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	awsretry "github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awscred "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/samber/lo/mutable"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/cfg"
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

	// S3 multipart limits per AWS S3 documentation.
	_s3MinPartSize               int64 = 5 * _MiB
	_s3MaxPartSize               int64 = 5 * _GiB
	_s3MaxSingleCopy             int64 = 5 * _GiB
	_s3MaxObjectSize             int64 = 5 * _TiB
	_s3MaxParts                  int64 = 10000
	_s3DefaultCopyPart           int64 = 64 * _MiB
	_s3DefaultMultipartThreshold int64 = 500 * _MiB

	_maxCopyPartParallelism = 10

	// aborting an unfinished multipart upload runs on a context detached from the
	// caller's, so it needs its own bound to avoid hanging the copy path
	_abortTimeout = 30 * time.Second

	// the SDK retryer owns transient-error retries for every operation; 15
	// attempts with a 10s full-jitter backoff cap absorbs sustained throttling
	// bursts on lower-quota S3-compatible backends (e.g. COS/OSS) at 128+
	// concurrent workers without starving tail requests
	_sdkRetryAttempts   = 15
	_sdkRetryMaxBackoff = 10 * time.Second

	// S3 DeleteObjects takes at most 1000 keys per request, so one
	// DeleteObjects call is one request.
	_deleteObjectsBatchSize = 1000

	// uploads larger than this are split by the SDK's transfer manager into parts
	// of this size, matching the part size the minio client used for large writes.
	_uploadMultipartThreshold int64 = 64 * _MiB

	// aws-sdk-go-v2 defaults to MaxIdleConnsPerHost=10 and MaxIdleConns=100,
	// which evicts warm S3/OSS connections between copy bursts at the default
	// transfer concurrency (128).
	_maxIdleConnsPerHost = 256
)

var _ Client = (*s3Client)(nil)
var _ batchDeleter = (*s3Client)(nil)

// s3Client implements Client against any S3-compatible API — AWS S3, MinIO,
// self-hosted gateways, and the vendor endpoints of aliyun, tencent and hwc —
// using aws-sdk-go-v2.
type s3Client struct {
	cfg Config

	logger *zap.Logger

	cli *s3.Client
	tm  *transfermanager.Client
}

// newS3Client builds the client for the aws/s3/minio providers. Bucket
// resolution follows the rule the minio client applied: AWS and GCS endpoints
// resolve by virtual host, every other endpoint by path.
func newS3Client(ctx context.Context, cfg Config) (*s3Client, error) {
	var provider aws.CredentialsProvider
	switch cfg.Credential.Type {
	case IAM:
		p, err := iamCredProvider(cfg.Credential)
		if err != nil {
			return nil, err
		}
		provider = p
	case Static:
		provider = staticS3CredProvider(cfg.Credential)
	case AWSCredProvider:
		if cfg.Credential.AWSCredProvider == nil {
			return nil, fmt.Errorf("storage: s3 credential type %s requires a provider", cfg.Credential.Type.String())
		}
		provider = cfg.Credential.AWSCredProvider
	default:
		return nil, fmt.Errorf("storage: s3 unsupported credential type: %s", cfg.Credential.Type.String())
	}

	return newS3ClientWithCreds(ctx, cfg, provider, !isVirtualHostEndpoint(cfg.Endpoint))
}

// newS3ClientWithCreds is the constructor the vendor adapters delegate to. The
// vendor constructors resolve their own credentials and pin the bucket
// resolution style; the TLS/endpoint/checksum options and the region probe are
// shared here. optFns exist for tests to swap the HTTP client.
func newS3ClientWithCreds(ctx context.Context, cfg Config, provider aws.CredentialsProvider, usePathStyle bool, optFns ...func(*s3.Options)) (*s3Client, error) {
	opts, err := s3Options(cfg, provider, usePathStyle)
	if err != nil {
		return nil, err
	}
	for _, fn := range optFns {
		fn(&opts)
	}

	// The S3 API needs a signing region up front. The minio client discovered
	// it with GetBucketLocation for a config that leaves region empty; do the
	// same probe once, here.
	if opts.Region == "" {
		region, err := discoverRegion(ctx, cfg, opts)
		if err != nil {
			return nil, err
		}
		opts.Region = region
		cfg.Region = region
	}

	logger := log.L().With(zap.String("provider", cfg.Provider), zap.String("endpoint", cfg.Endpoint))
	cli := s3.New(opts)
	tm := transfermanager.New(cli, func(o *transfermanager.Options) {
		o.PartSizeBytes = _uploadMultipartThreshold
		o.MultipartUploadThreshold = _uploadMultipartThreshold
		// Old MinIO, Ceph and OSS releases reject the checksum headers a
		// default-on transfer manager would add.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	})

	return &s3Client{cfg: cfg, logger: logger, cli: cli, tm: tm}, nil
}

func s3Options(cfg Config, provider aws.CredentialsProvider, usePathStyle bool) (s3.Options, error) {
	opts := s3.Options{
		Region:      cfg.Region,
		Credentials: provider,
		// Transient errors retry here, inside the SDK retryer, not in
		// client-method wrappers: one retry domain in the stack, with the
		// SDK's error classification and full-jitter exponential backoff.
		Retryer: s3Retryer(),
		// Old MinIO, Ceph and OSS releases reject the checksum headers the
		// SDK adds by default, so only send and validate them when the
		// backend asks for it.
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	if cfg.Endpoint != "" {
		scheme := "https"
		if !cfg.UseSSL {
			scheme = "http"
		}
		opts.BaseEndpoint = aws.String(scheme + "://" + cfg.Endpoint)
	}
	httpCli, err := s3HTTPClient(cfg)
	if err != nil {
		return s3.Options{}, err
	}
	opts.HTTPClient = httpCli
	if usePathStyle {
		opts.UsePathStyle = true
	}

	// The SDK replaced the classic Content-MD5 of DeleteObjects with an
	// x-amz-checksum-crc32 header, which old MinIO releases reject with
	// MissingContentMD5. Restore the header so batch delete works across
	// backends.
	opts.APIOptions = append(opts.APIOptions, func(stack *smithymiddleware.Stack) error {
		return stack.Build.Add(contentMD5{}, smithymiddleware.After)
	})

	return opts, nil
}

// s3HTTPClient builds the SDK's HTTP client with a larger idle connection pool,
// and merges any custom CA bundle onto the same transport so private-CA
// deployments keep the same pool sizing and SDK transport defaults.
func s3HTTPClient(cfg Config) (*awshttp.BuildableClient, error) {
	var rootCAs *x509.CertPool
	if cfg.CACertPath != "" {
		var err error
		rootCAs, err = loadRootCAs(cfg.CACertPath)
		if err != nil {
			return nil, fmt.Errorf("storage: %s create tls transport: %w", cfg.Provider, err)
		}
	}

	return awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		tr.MaxIdleConnsPerHost = _maxIdleConnsPerHost
		tr.MaxIdleConns = _maxIdleConnsPerHost
		if rootCAs != nil {
			tr.TLSClientConfig.RootCAs = rootCAs
		}
	}), nil
}

// s3Retryer returns the SDK standard retryer configured for batch S3
// operations: client-side retry-quota circuit breaking is disabled so a
// throttling burst across 128+ workers cannot exhaust the default 500-token
// bucket and abort in-flight copies, HTTP 429 responses are retried regardless
// of vendor error code, and TLS certificate verification failures fail fast.
func s3Retryer() aws.Retryer {
	return awsretry.NewStandard(func(o *awsretry.StandardOptions) {
		o.MaxAttempts = _sdkRetryAttempts
		o.MaxBackoff = _sdkRetryMaxBackoff
		o.RateLimiter = ratelimit.None
		// smithy's RequestSendError marks every transport failure as a
		// ConnectionError, so RetryableConnectionError would retry an x509
		// handshake failure across all attempts. Reject certificate
		// verification errors up front, like the SDK already does for NXDOMAIN.
		noRetryTLS := awsretry.IsErrorRetryableFunc(func(err error) aws.Ternary {
			if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
				return aws.FalseTernary
			}
			return aws.UnknownTernary
		})
		// DefaultRetryableHTTPStatusCodes covers 500/502/503/504 but omits 429,
		// relying on AWS-specific XML error codes. Gateways and S3-compatible
		// backends (COS, OSS, GCS) can emit 429 with vendor codes.
		retryHTTP429 := awsretry.RetryableHTTPStatusCode{
			Codes: map[int]struct{}{http.StatusTooManyRequests: {}},
		}
		o.Retryables = append(append([]awsretry.IsErrorRetryable{noRetryTLS}, o.Retryables...), retryHTTP429)
	})
}

// contentMD5 sets the Content-MD5 header on DeleteObjects requests. The body
// is the serialized XML by the time Build runs, small enough (≤1000 keys) to
// hash in one pass; rewinding it keeps the sender and any retry reading the
// same bytes.
type contentMD5 struct{}

func (contentMD5) ID() string { return "milvus-backup:ContentMD5" }

func (contentMD5) HandleBuild(ctx context.Context, in smithymiddleware.BuildInput, next smithymiddleware.BuildHandler) (smithymiddleware.BuildOutput, smithymiddleware.Metadata, error) {
	req, ok := in.Request.(*smithyhttp.Request)
	if ok && req.Method == http.MethodPost && req.URL.Query().Has("delete") && req.Header.Get("Content-MD5") == "" {
		body, err := io.ReadAll(req.GetStream())
		if err != nil {
			return smithymiddleware.BuildOutput{}, smithymiddleware.Metadata{}, fmt.Errorf("storage: s3 content md5 read body: %w", err)
		}
		if err := req.RewindStream(); err != nil {
			return smithymiddleware.BuildOutput{}, smithymiddleware.Metadata{}, fmt.Errorf("storage: s3 content md5 rewind body: %w", err)
		}

		sum := md5.Sum(body)
		req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
	}

	return next.HandleBuild(ctx, in)
}

// isVirtualHostEndpoint mirrors the bucket-lookup rule the minio client
// applied by default: only AWS and GCS endpoints resolve buckets by virtual
// host, everything else (MinIO, Ceph, gateways) by path.
func isVirtualHostEndpoint(endpoint string) bool {
	host := endpoint
	if h, _, err := net.SplitHostPort(endpoint); err == nil {
		host = h
	}
	return strings.Contains(host, ".amazonaws.com") || strings.Contains(host, ".googleapis.com")
}

// staticS3CredProvider turns a static key pair into the SDK provider. Empty
// keys mean anonymous access, like the minio client skipping the signature.
func staticS3CredProvider(cred Credential) aws.CredentialsProvider {
	if cred.AK == "" && cred.SK == "" {
		return aws.AnonymousCredentials{}
	}
	return awscred.NewStaticCredentialsProvider(cred.AK, cred.SK, cred.Token)
}

// iamCredProvider hands the request to the SDK's default chain: environment,
// shared config files, then the instance or pod role — the chain the minio
// client's IAM credentials walked. IAMEndpoint overrides the EC2 metadata
// service endpoint when set.
func iamCredProvider(cred Credential) (aws.CredentialsProvider, error) {
	var loadOpts []func(*awsconfig.LoadOptions) error
	if cred.IAMEndpoint != "" {
		loadOpts = append(loadOpts, awsconfig.WithEC2IMDSEndpoint(cred.IAMEndpoint))
	}
	acfg, err := awsconfig.LoadDefaultConfig(context.Background(), loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("storage: s3 load default iam config: %w", err)
	}

	return acfg.Credentials, nil
}

// discoverRegion resolves the signing region for a bucket whose config leaves
// region empty, like the minio client's GetBucketLocation call. A bucket that
// does not exist yet (NewBackupStorage creates it after the client) or an
// unauthorized probe cannot name a region, so those resolve to us-east-1,
// matching the minio client's fallback; other probe failures fail construction.
func discoverRegion(ctx context.Context, cfg Config, opts s3.Options) (string, error) {
	opts.Region = "us-east-1"
	probe := s3.New(opts)

	out, err := probe.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: aws.String(cfg.Bucket)})
	if err != nil {
		if ae, ok := errors.AsType[smithy.APIError](err); ok {
			switch ae.ErrorCode() {
			case "NoSuchBucket", "AccessDenied", "AuthorizationHeaderMalformed", "InvalidRegion":
				return "us-east-1", nil
			}
		}
		return "", fmt.Errorf("storage: %s get bucket location: %w", cfg.Provider, err)
	}

	// The location XML is empty for us-east-1, and legacy buckets report 'EU'.
	region := string(out.LocationConstraint)
	if region == "" || region == "EU" {
		return "us-east-1", nil
	}

	return region, nil
}

// s3Backed is the capability CopyObject probes in the copy source: a client
// served by the shared S3 adapter, exposing the config a server-side copy
// needs (source bucket, provider). *s3Client satisfies it directly; the GCP
// wrapper re-declares it by hand because embedding the Client interface
// hides every method outside Client's own set.
type s3Backed interface {
	Client
	s3Cfg() Config
}

func (c *s3Client) s3Cfg() Config { return c.cfg }

func (c *s3Client) Config() Config { return c.cfg }

func (c *s3Client) multipartCopyThreshold() int64 {
	if c.cfg.MultipartCopyThresholdMiB > 0 {
		return c.cfg.MultipartCopyThresholdMiB * _MiB
	}
	return 500 * _MiB
}

func (c *s3Client) CopyObject(ctx context.Context, i CopyObjectInput) error {
	srcCli, ok := i.SrcCli.(s3Backed)
	if !ok {
		return fmt.Errorf("storage: s3 copy object only supports an s3-compatible source client")
	}
	srcCfg := srcCli.s3Cfg()

	// gcp does not support multipart copy
	threshold := c.multipartCopyThreshold()
	if i.SrcAttr.Length >= threshold && srcCfg.Provider != cfg.ProviderGCP {
		c.logger.Debug("copy object by multipart", zap.String("src_key", i.SrcAttr.Key), zap.String("dest_key", i.DestKey))
		return c.multiPartCopy(ctx, srcCfg, i)
	}

	c.logger.Debug("copy object by single part", zap.String("src_key", i.SrcAttr.Key), zap.String("dest_key", i.DestKey))
	return c.copyObject(ctx, srcCfg, i)
}

// copySource renders the x-amz-copy-source value: bucket and key joined by a
// slash, percent-escaped per path segment but with the separators kept.
func copySource(bucket, key string) string {
	u := url.URL{Path: bucket + "/" + key}
	return u.EscapedPath()
}

func (c *s3Client) copyObject(ctx context.Context, srcCfg Config, i CopyObjectInput) error {
	// The SDK detects the S3 "200 OK with an embedded <Error>" failure mode
	// itself for every S3 operation and retries it inside the retryer.
	_, err := c.cli.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     aws.String(c.cfg.Bucket),
		Key:        aws.String(i.DestKey),
		CopySource: aws.String(copySource(srcCfg.Bucket, i.SrcAttr.Key)),
	})
	if err != nil {
		return fmt.Errorf("storage: %s copy from %s / %s to %s / %s: %w", c.cfg.Provider, srcCfg.Bucket, i.SrcAttr.Key, c.cfg.Bucket, i.DestKey, err)
	}

	return nil
}

type copyPartInput struct {
	SrcBucket string
	SrcKey    string

	DestKey  string
	UploadID string

	Part part
}

func newCopyPartInput(srcCfg Config, srcKey, destKey, uploadID string, part part) copyPartInput {
	return copyPartInput{
		SrcBucket: srcCfg.Bucket,
		SrcKey:    srcKey,

		DestKey:  destKey,
		UploadID: uploadID,

		Part: part,
	}
}

func (c *s3Client) copyPart(ctx context.Context, i copyPartInput) (types.CompletedPart, error) {
	var completed types.CompletedPart

	c.logger.Debug("copy part", zap.Any("input", i))
	err := retry.Do(ctx, func() error {
		out, err := c.cli.UploadPartCopy(ctx, &s3.UploadPartCopyInput{
			Bucket:          aws.String(c.cfg.Bucket),
			Key:             aws.String(i.DestKey),
			CopySource:      aws.String(copySource(i.SrcBucket, i.SrcKey)),
			CopySourceRange: aws.String(fmt.Sprintf("bytes=%d-%d", i.Part.Offset, i.Part.Offset+i.Part.Size-1)),
			PartNumber:      aws.Int32(int32(i.Part.Index)),
			UploadId:        aws.String(i.UploadID),
		})
		if err != nil {
			// The SDK retryer has already spent its transient-error budget;
			// this loop retries only the shape failure below, so don't let
			// SDK-classified failures amplify through it.
			return retry.Unrecoverable(fmt.Errorf("storage: %s copy part: %w", c.cfg.Provider, err))
		}

		etag := ""
		if out.CopyPartResult != nil {
			etag = aws.ToString(out.CopyPartResult.ETag)
		}
		if etag == "" {
			// A 200 answer without an ETag carried the failure in its body in a
			// form the SDK could not decode; retry rather than complete with a
			// part that the backend would reject.
			return fmt.Errorf("storage: %s copy part %d: missing etag", c.cfg.Provider, i.Part.Index)
		}

		completed = types.CompletedPart{PartNumber: aws.Int32(int32(i.Part.Index)), ETag: aws.String(etag)}

		return nil
	})

	return completed, err
}

// abortMultipartUpload cleans up an unfinished multipart upload.
//
// The caller reaches here precisely when something went wrong, and the most common
// reason is that ctx was canceled -- the user canceled the backup, or a sibling copy
// failed and tore down the shared context. Aborting with that ctx would fail
// immediately and leave the already uploaded parts behind, billed until a bucket
// lifecycle rule reaps them. So detach from the caller's cancellation and give the
// abort its own deadline instead.
func (c *s3Client) abortMultipartUpload(ctx context.Context, destKey, uploadID string) {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), _abortTimeout)
	defer cancel()

	// The SDK retryer retries transient failures within abortCtx's deadline.
	_, err := c.cli.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(c.cfg.Bucket),
		Key:      aws.String(destKey),
		UploadId: aws.String(uploadID),
	})
	if err != nil {
		c.logger.Error("abort multipart upload failed", zap.Error(err),
			zap.String("dest_key", destKey), zap.String("upload_id", uploadID))
	}
}

type sortableCompletedParts []types.CompletedPart

func (a sortableCompletedParts) Len() int      { return len(a) }
func (a sortableCompletedParts) Swap(i, j int) { a[i], a[j] = a[j], a[i] }
func (a sortableCompletedParts) Less(i, j int) bool {
	return aws.ToInt32(a[i].PartNumber) < aws.ToInt32(a[j].PartNumber)
}

func (c *s3Client) multiPartCopy(ctx context.Context, srcCfg Config, i CopyObjectInput) error {
	parts, err := splitIntoParts(i.SrcAttr.Length)
	if err != nil {
		return fmt.Errorf("storage: %s split into parts: %w", c.cfg.Provider, err)
	}

	out, err := c.cli.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(c.cfg.Bucket),
		Key:    aws.String(i.DestKey),
	})
	if err != nil {
		return fmt.Errorf("storage: %s new multipart upload: %w", c.cfg.Provider, err)
	}
	uploadID := aws.ToString(out.UploadId)

	// do not use if err := ...; err != nil { return err } because we need to abort the multipart upload when error
	defer func() {
		if err != nil {
			c.logger.Error("multi part copy failed, abort multipart upload", zap.Error(err), zap.String("upload_id", uploadID))
			c.abortMultipartUpload(ctx, i.DestKey, uploadID)
		}
	}()

	completedParts := make([]types.CompletedPart, 0, len(parts))
	var mu sync.Mutex
	g, subCtx := errgroup.WithContext(ctx)
	g.SetLimit(_maxCopyPartParallelism)
	for _, p := range parts {
		g.Go(func() error {
			input := newCopyPartInput(srcCfg, i.SrcAttr.Key, i.DestKey, uploadID, p)
			completePart, err := c.copyPart(subCtx, input)
			if err != nil {
				return fmt.Errorf("storage: %s copy part: %w", c.cfg.Provider, err)
			}
			mu.Lock()
			completedParts = append(completedParts, completePart)
			mu.Unlock()

			return nil
		})
	}

	err = g.Wait()
	if err != nil {
		return fmt.Errorf("storage: %s wait for copy part: %w", c.cfg.Provider, err)
	}

	sort.Sort(sortableCompletedParts(completedParts))
	_, err = c.cli.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(c.cfg.Bucket),
		Key:             aws.String(i.DestKey),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completedParts},
	})
	if err != nil {
		return fmt.Errorf("storage: %s complete multipart upload: %w", c.cfg.Provider, err)
	}

	return nil
}

func (c *s3Client) HeadObject(ctx context.Context, key string) (ObjectAttr, error) {
	out, err := c.cli.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.cfg.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return ObjectAttr{}, wrapObjectErr(c.cfg.Provider+" head object", err, isS3HeadObjectNotFound(err))
	}

	// S3 does not echo the key back on HEAD, so the attribute carries the
	// key that was asked for.
	return ObjectAttr{Key: key, Length: aws.ToInt64(out.ContentLength)}, nil
}

func (c *s3Client) GetObject(ctx context.Context, key string) (*Object, error) {
	out, err := c.cli.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.cfg.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, wrapObjectErr(c.cfg.Provider+" get object", err, isNoSuchKey(err))
	}

	return &Object{Length: aws.ToInt64(out.ContentLength), Body: out.Body}, nil
}

func (c *s3Client) UploadObject(ctx context.Context, i UploadObjectInput) error {
	var contentLength *int64
	if i.Size > 0 {
		contentLength = aws.Int64(i.Size)
	}

	// The transfer manager picks the request shape: a known size under the
	// multipart threshold is one PutObject, an unknown or large stream is
	// buffered into fixed-size parts, uploaded in parallel and aborted whole
	// on failure.
	_, err := c.tm.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket:        aws.String(c.cfg.Bucket),
		Key:           aws.String(i.Key),
		Body:          i.Body,
		ContentLength: contentLength,
	})
	if err != nil {
		return fmt.Errorf("storage: %s upload object: %w", c.cfg.Provider, err)
	}

	return nil
}

func (c *s3Client) DeleteObject(ctx context.Context, key string) error {
	// The SDK accepts any 2xx answer and rewrites a 200 OK with an embedded
	// <Error> body into an error, so no per-backend salvage is needed here.
	_, err := c.cli.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(c.cfg.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return wrapObjectErr(c.cfg.Provider+" delete object", err, isNoSuchKey(err))
	}

	return nil
}

func (c *s3Client) DeleteObjectsBatchSize() int { return _deleteObjectsBatchSize }

// DeleteObjects deletes a batch of keys with one S3 DeleteObjects request. A
// request-level failure (the whole batch rejected) and per-key failures inside
// a 200 response both arrive on the returned error.
func (c *s3Client) DeleteObjects(ctx context.Context, keys []string) error {
	err := c.deleteObjects(ctx, keys)
	if isBatchDeleteUnsupported(err) {
		// A gateway without multi-object delete will never learn it, so tell
		// prefix deletion to degrade to per-key deletion for the rest of
		// the run.
		return fmt.Errorf("%w: %w", errBatchDeleteUnsupported, err)
	}
	return err
}

func (c *s3Client) deleteObjects(ctx context.Context, keys []string) error {
	ids := make([]types.ObjectIdentifier, len(keys))
	for idx, key := range keys {
		ids[idx] = types.ObjectIdentifier{Key: aws.String(key)}
	}

	out, err := c.cli.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: aws.String(c.cfg.Bucket),
		Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(true)},
	})
	if err != nil {
		return fmt.Errorf("storage: %s delete objects: %w", c.cfg.Provider, err)
	}

	var errs []error
	for idx := range out.Errors {
		e := &out.Errors[idx]
		// The per-key error shape is a plain struct, not an error, so re-emit
		// it as an API error: that keeps the code reachable for the
		// NotImplemented degrade check below and reads well in the join.
		errs = append(errs, fmt.Errorf("storage: %s delete object %s: %w", c.cfg.Provider, aws.ToString(e.Key),
			&smithy.GenericAPIError{Code: aws.ToString(e.Code), Message: aws.ToString(e.Message)}))
	}

	return errors.Join(errs...)
}

// isBatchDeleteUnsupported reports whether err is a NotImplemented rejection
// of the multi-object delete request itself. Per-key failures decoded from a
// 200 response surface as plain API errors with only a code, so they trip the
// code check, while per-key failures of any other kind never read as
// "unsupported".
func isBatchDeleteUnsupported(err error) bool {
	if re, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && re.HTTPStatusCode() == http.StatusNotImplemented {
		return true
	}

	if ae, ok := errors.AsType[smithy.APIError](err); ok && ae.ErrorCode() == "NotImplemented" {
		return true
	}

	return false
}

func isNoSuchKey(err error) bool {
	ae, ok := errors.AsType[smithy.APIError](err)
	return ok && ae.ErrorCode() == "NoSuchKey"
}

// isS3HeadObjectNotFound recognizes a missing key on HeadObject. HTTP HEAD
// carries no XML body, so aws-sdk-go-v2 decodes a 404 into *types.NotFound
// (ErrorCode "NotFound"); gateways that attach an error header (e.g. MinIO's
// X-Minio-Error-Code: NoSuchBucket) still let us reject a missing bucket.
func isS3HeadObjectNotFound(err error) bool {
	if re, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && re.Response != nil && re.Response.Response != nil {
		for _, h := range []string{"X-Amz-Error-Code", "X-Minio-Error-Code"} {
			if code := re.Response.Header.Get(h); code != "" && code != "NoSuchKey" && code != "NotFound" {
				return false
			}
		}
	}
	ae, ok := errors.AsType[smithy.APIError](err)
	return ok && (ae.ErrorCode() == "NotFound" || ae.ErrorCode() == "NoSuchKey")
}

func isNoSuchBucket(err error) bool {
	ae, ok := errors.AsType[smithy.APIError](err)
	return ok && ae.ErrorCode() == "NoSuchBucket"
}

// NewObjectIter lists objects in the bucket under prefix. The listing is
// driven synchronously by the range: each iteration pulls the next page when
// the previous one is consumed, so ending the range early — break, return, or
// panic — simply stops fetching and releases nothing, because no background
// goroutine ever existed. A non-recursive listing yields directory prefixes
// after the objects of each page, like the minio client did: some callers
// (Exist) only need to know that anything lives under a prefix, directories
// included.
func (c *s3Client) NewObjectIter(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
	return func(yield func(ObjectAttr, error) bool) {
		input := &s3.ListObjectsV2Input{
			Bucket: aws.String(c.cfg.Bucket),
			Prefix: aws.String(prefix),
		}
		if !recursive {
			input.Delimiter = aws.String("/")
		}

		pager := s3.NewListObjectsV2Paginator(c.cli, input)
		for pager.HasMorePages() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				yield(ObjectAttr{}, fmt.Errorf("storage: %s list prefix: %w", c.cfg.Provider, err))
				return
			}

			for _, obj := range page.Contents {
				if !yield(ObjectAttr{Key: aws.ToString(obj.Key), Length: aws.ToInt64(obj.Size)}, nil) {
					return
				}
			}
			for _, cp := range page.CommonPrefixes {
				if !yield(ObjectAttr{Key: aws.ToString(cp.Prefix)}, nil) {
					return
				}
			}
		}
	}
}

// BucketExist checks if the bucket exists by listing a single object.
// We use ListObjects instead of HeadBucket to minimize
// required S3 permissions. MaxKeys=1 avoids iterating the entire bucket,
// which can timeout on large buckets, while preserving caller context
// propagation.
func (c *s3Client) BucketExist(ctx context.Context, prefix string) (bool, error) {
	_, err := c.cli.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:  aws.String(c.cfg.Bucket),
		Prefix:  aws.String(prefix),
		MaxKeys: aws.Int32(1),
	})
	if err != nil {
		if isNoSuchBucket(err) {
			return false, nil
		}
		return false, fmt.Errorf("storage: %s list objects: %w", c.cfg.Provider, err)
	}

	return true, nil
}

func (c *s3Client) CreateBucket(ctx context.Context) error {
	input := &s3.CreateBucketInput{Bucket: aws.String(c.cfg.Bucket)}
	// us-east-1 rejects a location constraint; every other region requires one.
	if region := c.cfg.Region; region != "" && region != "us-east-1" {
		input.CreateBucketConfiguration = &types.CreateBucketConfiguration{
			LocationConstraint: types.BucketLocationConstraint(region),
		}
	}

	if _, err := c.cli.CreateBucket(ctx, input); err != nil {
		return fmt.Errorf("storage: %s create bucket: %w", c.cfg.Provider, err)
	}

	return nil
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

var _ Copier = (*s3Copier)(nil)

// s3Copier performs server-side S3-compatible copies (*s3Client -> *s3Client)
// under a two-level semaphore hierarchy: objSem bounds concurrently open
// objects (and in-flight multipart upload sessions), while ioSem bounds
// individual leaf S3 RPCs across both single-part and multipart copies.
type s3Copier struct {
	src  *s3Client
	dest *s3Client

	objSem *semaphore.Weighted
	ioSem  *semaphore.Weighted

	multipartThreshold int64
	// Optional override for tests; zero uses _s3DefaultCopyPart.
	partSize int64

	logger *zap.Logger
}

func newS3Copier(src, dest *s3Client, opt CopierOpt) *s3Copier {
	concurrency := opt.Concurrency
	if concurrency <= 0 {
		concurrency = _defaultCopyConcurrency
	}
	threshold := opt.MultipartThreshold
	if threshold <= 0 {
		threshold = _s3DefaultMultipartThreshold
	}
	return &s3Copier{
		src:                src,
		dest:               dest,
		objSem:             semaphore.NewWeighted(int64(concurrency)),
		ioSem:              semaphore.NewWeighted(int64(concurrency)),
		multipartThreshold: threshold,
		logger: log.L().With(
			zap.String("src", src.cfg.Bucket),
			zap.String("dest", dest.cfg.Bucket),
			zap.String("copier", "s3"),
		),
	}
}

func (c *s3Copier) CopyObjects(ctx context.Context, attrs []CopyAttr, opts ...CopyOpt) error {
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
		if attr.Src.IsDirPlaceholder() {
			continue
		}
		if err := c.objSem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		eg.Go(func() error {
			defer c.objSem.Release(1)
			return c.copyObject(subCtx, attr, o.Copied)
		})
	}

	waitErr := eg.Wait()
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: %s copier acquire object semaphore: %w", c.dest.cfg.Provider, acquireErr)
	}
	return nil
}

func (c *s3Copier) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...CopyOpt) error {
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
	for src, err := range c.src.NewObjectIter(subCtx, srcPrefix, true) {
		if err != nil {
			iterErr = fmt.Errorf("storage: %s copier iter object: %w", c.dest.cfg.Provider, err)
			cancel()
			break
		}
		if src.IsDirPlaceholder() {
			continue
		}
		if err := c.objSem.Acquire(subCtx, 1); err != nil {
			acquireErr = err
			cancel()
			break
		}
		attr := CopyAttr{Src: src, DestKey: strings.Replace(src.Key, srcPrefix, destPrefix, 1)}
		eg.Go(func() error {
			defer c.objSem.Release(1)
			return c.copyObject(subCtx, attr, o.Copied)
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
		return fmt.Errorf("storage: %s copier acquire object semaphore: %w", c.dest.cfg.Provider, acquireErr)
	}
	return nil
}

func (c *s3Copier) withIO(ctx context.Context, fn func(context.Context) error) error {
	if err := c.ioSem.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("storage: %s copier acquire io semaphore: %w", c.dest.cfg.Provider, err)
	}
	defer c.ioSem.Release(1)
	return fn(ctx)
}

func (c *s3Copier) shouldMultipart(attr CopyAttr) bool {
	if attr.Src.Length <= _s3MinPartSize {
		return false
	}
	return attr.Src.Length >= c.multipartThreshold || attr.Src.Length > _s3MaxSingleCopy
}

func (c *s3Copier) copyObject(ctx context.Context, attr CopyAttr, copied *atomic.Int64) error {
	if c.shouldMultipart(attr) {
		return c.copyMultipart(ctx, attr, copied)
	}
	return c.copySingle(ctx, attr, copied)
}

func (c *s3Copier) copySingle(ctx context.Context, attr CopyAttr, copied *atomic.Int64) error {
	c.logger.Debug("copy object by single part", zap.String("src_key", attr.Src.Key), zap.String("dest_key", attr.DestKey))

	err := c.withIO(ctx, func(ctx context.Context) error {
		// The SDK detects the S3 "200 OK with an embedded <Error>" failure mode
		// itself for every S3 operation and retries it inside the retryer.
		_, err := c.dest.cli.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket:     aws.String(c.dest.cfg.Bucket),
			Key:        aws.String(attr.DestKey),
			CopySource: aws.String(copySource(c.src.cfg.Bucket, attr.Src.Key)),
		})
		if err != nil {
			return wrapObjectErr(
				fmt.Sprintf("%s copy from %s/%s to %s/%s", c.dest.cfg.Provider, c.src.cfg.Bucket, attr.Src.Key, c.dest.cfg.Bucket, attr.DestKey),
				err,
				isNoSuchKey(err),
			)
		}
		return nil
	})
	if err != nil {
		return err
	}

	if copied != nil {
		copied.Add(attr.Src.Length)
	}
	return nil
}

func (c *s3Copier) copyMultipart(ctx context.Context, attr CopyAttr, copied *atomic.Int64) (retErr error) {
	c.logger.Debug("copy object by multipart", zap.String("src_key", attr.Src.Key), zap.String("dest_key", attr.DestKey))

	parts, err := c.splitParts(attr.Src.Length)
	if err != nil {
		return err
	}

	var uploadID string
	err = c.withIO(ctx, func(ctx context.Context) error {
		out, err := c.dest.cli.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(c.dest.cfg.Bucket),
			Key:    aws.String(attr.DestKey),
		})
		if err != nil {
			return fmt.Errorf("storage: %s create multipart upload: %w", c.dest.cfg.Provider, err)
		}
		uploadID = aws.ToString(out.UploadId)
		return nil
	})
	if err != nil {
		return err
	}

	var reported atomic.Int64
	defer func() {
		if retErr != nil {
			if n := reported.Load(); n > 0 && copied != nil {
				copied.Add(-n)
			}
			c.logger.Error("multipart copy failed, abort multipart upload",
				zap.Error(retErr),
				zap.String("dest_key", attr.DestKey),
				zap.String("upload_id", uploadID))
			c.dest.abortMultipartUpload(ctx, attr.DestKey, uploadID)
		}
	}()

	completed := make([]types.CompletedPart, len(parts))
	partParentCtx, partCancel := context.WithCancel(ctx)
	defer partCancel()
	partEG, partCtx := errgroup.WithContext(partParentCtx)

	var acquireErr error
	for idx, p := range parts {
		if err := c.ioSem.Acquire(partCtx, 1); err != nil {
			acquireErr = err
			partCancel()
			break
		}
		partEG.Go(func() error {
			defer c.ioSem.Release(1)

			cp, err := c.copyPart(partCtx, attr, uploadID, p)
			if err != nil {
				return err
			}
			completed[idx] = cp
			reported.Add(p.Size)
			if copied != nil {
				copied.Add(p.Size)
			}
			return nil
		})
	}

	// Wait runs while holding 1 objSem and 0 ioSem permits, so part workers can
	// always make progress even when Concurrency == 1, and every in-flight
	// UploadPartCopy finishes before the deferred abort runs.
	waitErr := partEG.Wait()
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: %s copier acquire io semaphore: %w", c.dest.cfg.Provider, acquireErr)
	}

	return c.withIO(ctx, func(ctx context.Context) error {
		_, err := c.dest.cli.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			Bucket:          aws.String(c.dest.cfg.Bucket),
			Key:             aws.String(attr.DestKey),
			UploadId:        aws.String(uploadID),
			MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
		})
		if err != nil {
			return fmt.Errorf("storage: %s complete multipart upload: %w", c.dest.cfg.Provider, err)
		}
		return nil
	})
}

func (c *s3Copier) copyPart(ctx context.Context, attr CopyAttr, uploadID string, p s3Part) (types.CompletedPart, error) {
	out, err := c.dest.cli.UploadPartCopy(ctx, &s3.UploadPartCopyInput{
		Bucket:          aws.String(c.dest.cfg.Bucket),
		Key:             aws.String(attr.DestKey),
		CopySource:      aws.String(copySource(c.src.cfg.Bucket, attr.Src.Key)),
		CopySourceRange: aws.String(fmt.Sprintf("bytes=%d-%d", p.Offset, p.Offset+p.Size-1)),
		PartNumber:      aws.Int32(p.Number),
		UploadId:        aws.String(uploadID),
	})
	if err != nil {
		return types.CompletedPart{}, wrapObjectErr(
			fmt.Sprintf("%s copy part %d from %s/%s to %s/%s", c.dest.cfg.Provider, p.Number, c.src.cfg.Bucket, attr.Src.Key, c.dest.cfg.Bucket, attr.DestKey),
			err,
			isNoSuchKey(err),
		)
	}

	return types.CompletedPart{PartNumber: aws.Int32(p.Number), ETag: out.CopyPartResult.ETag}, nil
}

type s3Part struct {
	Number int32
	Offset int64
	Size   int64
}

// splitParts partitions totalSize into S3-compliant 1-based parts (<= 10,000
// parts, every non-final part >= 5 MiB, every part <= 5 GiB, total <= 5 TiB).
// c.partSize sets the target part size (defaulting to 64 MiB); when totalSize
// is below 2*partSize (for example when a caller lowers MultipartThreshold),
// partSize shrinks toward ceil(totalSize/2) down to the 5 MiB S3 minimum so
// multipart copy splits into two balanced parts without leaving a 1-byte tail
// on odd sizes, while scaling up above the target size when needed to stay
// within 10,000 parts.
func (c *s3Copier) splitParts(totalSize int64) ([]s3Part, error) {
	if totalSize <= 0 {
		return nil, fmt.Errorf("storage: s3 multipart total size %d must be positive", totalSize)
	}
	if totalSize > _s3MaxObjectSize {
		return nil, fmt.Errorf("storage: s3 multipart total size %d exceeds max object size %d", totalSize, _s3MaxObjectSize)
	}

	desiredPartSize := c.partSize
	if desiredPartSize <= 0 {
		desiredPartSize = _s3DefaultCopyPart
	}
	partSize := min(max(desiredPartSize, _s3MinPartSize), _s3MaxPartSize)
	if totalSize <= _s3MinPartSize {
		return []s3Part{{Number: 1, Offset: 0, Size: totalSize}}, nil
	}
	partSize = max(_s3MinPartSize, min(partSize, (totalSize+1)/2))
	minForMaxParts := (totalSize + _s3MaxParts - 1) / _s3MaxParts
	partSize = max(partSize, minForMaxParts)

	numParts := int((totalSize + partSize - 1) / partSize)
	parts := make([]s3Part, 0, numParts)
	var offset int64
	for number := int32(1); offset < totalSize; number++ {
		size := min(totalSize-offset, partSize)
		parts = append(parts, s3Part{Number: number, Offset: offset, Size: size})
		offset += size
	}

	return parts, nil
}
