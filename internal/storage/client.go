package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"

	aws "github.com/aws/aws-sdk-go-v2/aws"
	"golang.org/x/oauth2"
)

type UploadObjectInput struct {
	Key  string
	Body io.Reader

	// The size of the file to be uploaded, if unknown, set to 0 or negative
	// Configuring this parameter can help reduce memory usage.
	Size int64
}

type Object struct {
	Length int64
	Body   io.ReadCloser
}

type ObjectAttr struct {
	Key    string
	Length int64
}

func (o *ObjectAttr) IsEmpty() bool          { return o.Length == 0 }
func (o *ObjectAttr) IsDirPlaceholder() bool { return o.IsEmpty() && strings.HasSuffix(o.Key, "/") }

type Config struct {
	Provider string

	Endpoint string
	UseSSL   bool
	Region   string

	// CACertPath is the path to a file of PEM-encoded CA certificates used to
	// verify Endpoint's TLS certificate, for stores presenting a certificate
	// signed outside the system pool. Empty means the system pool only.
	CACertPath string

	// MilvusEndpoint is the endpoint the Milvus server itself uses to reach
	// this storage, when it differs from Endpoint: a container port mapping, a
	// private link, or an internal DNS name gives one store two endpoints.
	// Snapshot URIs handed to Milvus name it, since Milvus connects to it.
	// Empty means Endpoint serves both.
	MilvusEndpoint string

	Credential Credential

	Bucket string

	// SourceSAS is a read-scoped SAS that authorizes reading the copy source
	// when a snapshot-format copy crosses Azure storage accounts: no single
	// credential can read another account's blobs, so the destination-side
	// Credential never covers the source side. It is set from the source
	// account's own config (its explicit token, or one minted from its
	// credential) and rendered into the extfs handed to Milvus alongside the
	// destination credentials.
	SourceSAS string
}

type Credential struct {
	Type CredentialType

	// Static credential
	AK    string
	SK    string
	Token string

	// IAM
	IAMEndpoint string

	// GCPCredJSON
	GCPCredJSON string

	// AWSCredProvider hands the S3 client a credentials provider the caller
	// built from an SDK of its own (the migrate volume, for instance).
	AWSCredProvider aws.CredentialsProvider

	// OAuth2 TokenSource
	OAuth2TokenSource oauth2.TokenSource

	// Azure Specific
	AzureAccountName string
}

type CredentialType uint8

const (
	Unknown CredentialType = iota
	Static
	IAM

	// GCPCredJSON For GCPNative storage. pass the json file path to the GCPNative storage.
	GCPCredJSON
	// AWSCredProvider For S3 compatible storage, pass a struct which implements
	// aws.CredentialsProvider.
	AWSCredProvider
	// OAuth2TokenSource for some object storage which need OAuth2 to auth.
	OAuth2TokenSource
)

func (c CredentialType) String() string {
	switch c {
	case Static:
		return "Static"
	case IAM:
		return "IAM"
	case GCPCredJSON:
		return "GCPCredJSON"
	case AWSCredProvider:
		return "AWSCredProvider"
	case OAuth2TokenSource:
		return "OAuth2TokenSource"
	case Unknown:
		return "Unknown"
	}

	return "Can not find the credential type"
}

// Client is the interface for storage service.
// All implementations should include retry logic internally for idempotent operations.
type Client interface {
	Config() Config

	// HeadObject determines if an object exists and you have permission to
	// access it. A missing key returns an error wrapping ErrObjectNotFound.
	HeadObject(ctx context.Context, key string) (ObjectAttr, error)
	// GetObject gets an object. A missing key returns an error wrapping
	// ErrObjectNotFound.
	GetObject(ctx context.Context, key string) (*Object, error)
	// UploadObject stream upload an object
	UploadObject(ctx context.Context, i UploadObjectInput) error
	// DeleteObject deletes an object. Backends that report a missing key return
	// an error wrapping ErrObjectNotFound; backends where single-key deletion is
	// idempotent (such as S3) return nil.
	DeleteObject(ctx context.Context, key string) error

	// NewObjectIter returns an iterator over the objects sharing prefix, as a
	// range-over-function sequence:
	//
	//	for attr, err := range cli.NewObjectIter(ctx, prefix, true) {
	//		if err != nil {
	//			return err
	//		}
	//		// use attr
	//	}
	//
	// The sequence is driven by the range: no request is made until the first
	// iteration, so construction cannot fail, and listing errors surface as a
	// non-nil err — the last value yielded before the sequence stops.
	// Exhaustion simply ends the range.
	//
	// Leaving the loop early — break, return, or panic — stops the listing
	// and releases its resources. A provider-backed listing may hold a
	// background goroutine; ending the range is what stops it, so there is no
	// Close to call and an early return leaks nothing.
	//
	// Each range over the returned sequence runs an independent listing.
	NewObjectIter(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error]

	// BucketExist use a prefix to check if bucket exist.
	// Using a prefix to confirm whether a bucket exists can avoid requesting the head Bucket permission.
	BucketExist(ctx context.Context, prefix string) (bool, error)
	// CreateBucket create a bucket.
	CreateBucket(ctx context.Context) error
}

// ErrObjectNotFound reports that the requested object key does not exist.
// HeadObject, GetObject, and DeleteObject wrap it when the backend reports a
// missing key, without conflating an absent bucket or denied access with a
// missing object.
var ErrObjectNotFound = errors.New("storage: object not found")

func wrapObjectErr(op string, err error, notFound bool) error {
	if notFound {
		return fmt.Errorf("%w: %s: %w", ErrObjectNotFound, op, err)
	}
	return fmt.Errorf("storage: %s: %w", op, err)
}

// errBatchDeleteUnsupported marks a DeleteObjects rejection that retrying
// cannot fix — the backend answered NotImplemented — so prefix deletion
// degrades to per-key deletion instead of failing the run.
var errBatchDeleteUnsupported = errors.New("storage: batch delete unsupported by the backend")

// batchDeleter is an optional Client capability: a multi-object delete that
// removes a batch of keys in one request, like S3 DeleteObjects.
// deletePrefixTask probes for it with a type assertion; clients without it
// take the per-key fan-out path. Clients embedding the Client interface (the
// GCP wrapper) do not promote these methods, which is exactly what keeps the
// probe from selecting a batch API the backend does not have.
type batchDeleter interface {
	// DeleteObjects deletes keys in one request. The caller never passes more
	// than DeleteObjectsBatchSize keys. A request-level rejection the backend
	// cannot fix by retrying (NotImplemented) must wrap
	// errBatchDeleteUnsupported so the caller degrades instead of retrying.
	DeleteObjects(ctx context.Context, keys []string) error

	// DeleteObjectsBatchSize is the maximum number of keys one DeleteObjects
	// call accepts: 1000 for S3 DeleteObjects. Backends with a different
	// ceiling (Azure Blob Batch allows 256) report their own.
	DeleteObjectsBatchSize() int
}

func Size(ctx context.Context, cli Client, prefix string) (int64, error) {
	var total int64
	for attr, err := range cli.NewObjectIter(ctx, prefix, true) {
		if err != nil {
			return 0, fmt.Errorf("storage: size list prefix: %w", err)
		}
		total += attr.Length
	}

	return total, nil
}

func Exist(ctx context.Context, cli Client, prefix string) (bool, error) {
	for _, err := range cli.NewObjectIter(ctx, prefix, false) {
		if err != nil {
			return false, fmt.Errorf("storage: exist list prefix: %w", err)
		}
		// One yielded object is enough to prove existence; returning here
		// stops the listing through the sequence itself.
		return true, nil
	}
	return false, nil
}

func Read(ctx context.Context, cli Client, key string) ([]byte, error) {
	obj, err := cli.GetObject(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("storage: read to byte slice get object: %w", err)
	}
	defer obj.Body.Close()

	byts, err := io.ReadAll(obj.Body)
	if err != nil {
		return nil, fmt.Errorf("storage: read to byte slice read all: %w", err)
	}

	return byts, nil
}

func Write(ctx context.Context, cli Client, key string, body []byte) error {
	i := UploadObjectInput{Key: key, Body: bytes.NewReader(body), Size: int64(len(body))}
	if err := cli.UploadObject(ctx, i); err != nil {
		return fmt.Errorf("storage: write from byte slice upload object: %w", err)
	}

	return nil
}

// CreateBucketIfNotExist creates cli's configured bucket when it does not
// already exist. Existence is checked by listing under prefix (see
// Client.BucketExist) so callers with prefix-scoped list permissions do not
// need bucket-level head permissions.
func CreateBucketIfNotExist(ctx context.Context, cli Client, prefix string) error {
	exist, err := cli.BucketExist(ctx, prefix)
	if err != nil {
		return fmt.Errorf("storage: create bucket if not exist: %w", err)
	}

	if exist {
		return nil
	}

	if err := cli.CreateBucket(ctx); err != nil {
		return fmt.Errorf("storage: create bucket if not exist: %w", err)
	}

	return nil
}
