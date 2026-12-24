package storage

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/samber/lo"
	"github.com/samber/lo/mutable"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/retry"
)

var _ Client = (*azureClient)(nil)
var _ batchDeleter = (*azureClient)(nil)

func newAzureClient(cfg Config) (*azureClient, error) {
	// backwards compatible, don't know why we kept the "blob" in the code instead of letting it be input externally.
	// Remove standard HTTPS port :443 from endpoint if present
	endpoint := strings.TrimSuffix(cfg.Endpoint, ":443")
	ep := fmt.Sprintf("https://%s.blob.%s", cfg.Credential.AzureAccountName, endpoint)
	logger := log.L().With(zap.String("provider", cfg.Provider), zap.String("endpoint", endpoint))

	// Both clients must carry the transport: sasCli mints the SAS tokens the
	// copy path uses, so a connection it can make but cli cannot is useless.
	var blobOpts *azblob.ClientOptions
	var svcOpts *service.ClientOptions
	if cfg.CACertPath != "" {
		tr, err := tlsTransport(cfg.CACertPath)
		if err != nil {
			return nil, err
		}
		// azcore's Transporter wants a Do method, so the transport rides in
		// an http.Client the way the SDK's own default transport does.
		blobOpts = &azblob.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: &http.Client{Transport: tr}}}
		svcOpts = &service.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: &http.Client{Transport: tr}}}
	}

	switch cfg.Credential.Type {
	case IAM:
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, fmt.Errorf("storage: new azure default credential: %w", err)
		}
		cli, err := azblob.NewClient(ep, cred, blobOpts)
		if err != nil {
			return nil, fmt.Errorf("storage: new azure client: %w", err)
		}
		sasCli, err := service.NewClient(ep, cred, svcOpts)
		if err != nil {
			return nil, fmt.Errorf("storage: new azure service client: %w", err)
		}

		return &azureClient{cfg: cfg, cli: cli, sasCli: sasCli, logger: logger}, nil
	case Static:
		cred, err := azblob.NewSharedKeyCredential(cfg.Credential.AK, cfg.Credential.SK)
		if err != nil {
			return nil, fmt.Errorf("storage: new azure shared key credential: %w", err)
		}
		cli, err := azblob.NewClientWithSharedKeyCredential(ep, cred, blobOpts)
		if err != nil {
			return nil, fmt.Errorf("storage: new azure client: %w", err)
		}
		sasCli, err := service.NewClientWithSharedKeyCredential(ep, cred, svcOpts)
		if err != nil {
			return nil, fmt.Errorf("storage: new azure service client: %w", err)
		}
		return &azureClient{cfg: cfg, cli: cli, sasCli: sasCli, logger: logger}, nil
	default:
		return nil, fmt.Errorf("storage: azure unsupported credential type: %s", cfg.Credential.Type.String())
	}
}

type azureClient struct {
	cfg Config

	cli *azblob.Client

	// sasCli is used to generate SAS token.
	// When we want to copy object under two different service accounts, AD auth is not supported.
	// So we need to use AD auth to generate SAS token and use SAS token to copy object.
	sasCli *service.Client

	sasMu     sync.Mutex
	sasToken  string
	sasExpiry time.Time
	// Optional clock override for tests; nil uses time.Now.
	now func() time.Time

	logger *zap.Logger
}

// sourceSAS returns the raw SAS query string authorizing read access to this
// client's container for server-side copy. An explicit Config.SourceSAS is
// honored as-is; otherwise a container-scoped read SAS is minted once and
// cached on the client until shortly before expiry so high-concurrency copies
// do not trigger per-object GetUserDelegationCredential storms under IAM auth.
func (a *azureClient) sourceSAS(ctx context.Context) (string, error) {
	if token := strings.TrimPrefix(strings.TrimSpace(a.cfg.SourceSAS), "?"); token != "" {
		return token, nil
	}

	a.sasMu.Lock()
	defer a.sasMu.Unlock()

	now := time.Now()
	if a.now != nil {
		now = a.now()
	}
	if a.sasToken != "" && now.Add(_azureSASRefreshBefore).Before(a.sasExpiry) {
		return a.sasToken, nil
	}

	token, expiry, err := a.mintContainerReadSAS(ctx, now)
	if err != nil {
		return "", err
	}
	a.sasToken = token
	a.sasExpiry = expiry
	return token, nil
}

func (a *azureClient) mintContainerReadSAS(ctx context.Context, now time.Time) (string, time.Time, error) {
	// Anchor in UTC: azblob/sas formats timestamps with a literal "Z" layout
	// without converting local times, which would shift st/se/skt into the
	// future on positive-offset hosts.
	start := now.UTC().Add(-10 * time.Second)
	expiry := start.Add(_sourceSASTTL)
	values := sas.BlobSignatureValues{
		Protocol:      sas.ProtocolHTTPS,
		StartTime:     start,
		ExpiryTime:    expiry,
		Permissions:   new(sas.ContainerPermissions{Read: true, List: true}).String(),
		ContainerName: a.cfg.Bucket,
	}

	switch a.cfg.Credential.Type {
	case Static:
		cred, err := azblob.NewSharedKeyCredential(a.cfg.Credential.AK, a.cfg.Credential.SK)
		if err != nil {
			return "", time.Time{}, fmt.Errorf("storage: azure create shared key credential: %w", err)
		}
		qp, err := values.SignWithSharedKey(cred)
		if err != nil {
			return "", time.Time{}, fmt.Errorf("storage: azure sign sas with shared key: %w", err)
		}
		return qp.Encode(), expiry, nil
	case IAM:
		if a.sasCli == nil {
			return "", time.Time{}, errors.New("storage: azure service client is not initialized for user delegation sas")
		}
		info := service.KeyInfo{
			Start:  new(start.Format(sas.TimeFormat)),
			Expiry: new(expiry.Format(sas.TimeFormat)),
		}
		udc, err := a.sasCli.GetUserDelegationCredential(ctx, info, nil)
		if err != nil {
			return "", time.Time{}, fmt.Errorf("storage: azure get user delegation credential: %w", err)
		}
		qp, err := values.SignWithUserDelegation(udc)
		if err != nil {
			return "", time.Time{}, fmt.Errorf("storage: azure sign with user delegation: %w", err)
		}
		return qp.Encode(), expiry, nil
	default:
		return "", time.Time{}, fmt.Errorf("storage: azure unsupported credential type for sas: %s", a.cfg.Credential.Type)
	}
}

func (a *azureClient) getSAS(ctx context.Context, srcCli *azureClient) (*sas.QueryParameters, error) {
	if srcCli.cfg.Credential.Type == IAM {
		return a.getSASByUserDelegation(ctx, srcCli)
	}
	return a.getSASBySharedKeyCredential(srcCli)
}

func (a *azureClient) getSASBySharedKeyCredential(srcCli *azureClient) (*sas.QueryParameters, error) {
	return a.signAccountSAS(srcCli, time.Now())
}

func (a *azureClient) signAccountSAS(srcCli *azureClient, now time.Time) (*sas.QueryParameters, error) {
	credential, err := azblob.NewSharedKeyCredential(srcCli.cfg.Credential.AK, srcCli.cfg.Credential.SK)
	if err != nil {
		return nil, fmt.Errorf("storage: azure create shared key credential: %w", err)
	}

	// azblob/sas formats timestamps with a literal "Z" layout without converting
	// local times to UTC, so anchor in UTC to keep SAS valid on non-UTC hosts.
	sasQueryParams, err := sas.AccountSignatureValues{
		Protocol:      sas.ProtocolHTTPS,
		ExpiryTime:    now.UTC().Add(48 * time.Hour),
		Permissions:   new(sas.AccountPermissions{Read: true, List: true}).String(),
		ResourceTypes: new(sas.AccountResourceTypes{Container: true, Object: true}).String(),
	}.SignWithSharedKey(credential)

	if err != nil {
		return nil, fmt.Errorf("storage: azure sign sas with shared key: %w", err)
	}

	return &sasQueryParams, nil
}

func (a *azureClient) getSASByUserDelegation(ctx context.Context, srcCli *azureClient) (*sas.QueryParameters, error) {
	return a.signUserDelegationSAS(ctx, srcCli, time.Now())
}

func (a *azureClient) signUserDelegationSAS(ctx context.Context, srcCli *azureClient, now time.Time) (*sas.QueryParameters, error) {
	// Anchor in UTC: azblob/sas formats timestamps with a literal "Z" layout
	// without converting local times, which would shift st/skt into the future
	// on positive-offset hosts.
	start := now.UTC().Add(-10 * time.Second)
	expiry := start.Add(48 * time.Hour)
	info := service.KeyInfo{
		Start:  new(start.Format(sas.TimeFormat)),
		Expiry: new(expiry.Format(sas.TimeFormat)),
	}
	udc, err := srcCli.sasCli.GetUserDelegationCredential(ctx, info, nil)
	if err != nil {
		return nil, fmt.Errorf("storage: azure get user delegation credential: %w", err)
	}
	// Create Blob Signature Values with desired permissions and sign with user delegation credential
	sasQueryParams, err := sas.BlobSignatureValues{
		Protocol:      sas.ProtocolHTTPS,
		StartTime:     start,
		ExpiryTime:    expiry,
		Permissions:   new(sas.ContainerPermissions{Read: true, List: true}).String(),
		ContainerName: srcCli.cfg.Bucket,
	}.SignWithUserDelegation(udc)
	if err != nil {
		return nil, fmt.Errorf("storage: azure sign with user delegation: %w", err)
	}
	return &sasQueryParams, nil
}

func (a *azureClient) Config() Config { return a.cfg }

func (a *azureClient) CopyObject(ctx context.Context, i CopyObjectInput) error {
	srcCli, ok := i.SrcCli.(*azureClient)
	if !ok {
		return fmt.Errorf("storage: azure copy object src client is not azure")
	}

	threshold := a.multipartCopyThreshold()
	if i.SrcAttr.Length >= threshold {
		a.logger.Debug("copy object by multipart", zap.String("src_key", i.SrcAttr.Key), zap.String("dest_key", i.DestKey))
		return a.multiPartCopy(ctx, srcCli, i)
	}

	a.logger.Debug("copy object by single part", zap.String("src_key", i.SrcAttr.Key), zap.String("dest_key", i.DestKey))
	return a.copyObject(ctx, srcCli, i)
}

const (
	// Azure Blob Storage copy limits (REST API 2020-10-02+): Copy Blob From URL
	// is synchronous up to 256 MiB; Put Block From URL stages blocks from 1 B
	// up to 4000 MiB and Put Block List commits up to 50,000 blocks (~190.7 TiB).
	_azureMaxSyncCopySize  int64 = blockblob.MaxUploadBlobBytes
	_azureMinBlockSize     int64 = 1
	_azureMaxBlockSize     int64 = blockblob.MaxStageBlockBytes
	_azureMaxBlocks        int64 = blockblob.MaxBlocks
	_azureMaxObjectSize    int64 = _azureMaxBlockSize * _azureMaxBlocks
	_azureDefaultCopyBlock int64 = 64 * _MiB
	_azureSASRefreshBefore       = 1 * time.Hour
)

func (a *azureClient) multipartCopyThreshold() int64 {
	if a.cfg.MultipartCopyThresholdMiB > 0 {
		threshold := a.cfg.MultipartCopyThresholdMiB * _MiB
		// Azure CopyFromURL (synchronous copy) has a 256 MB limit,
		// so we cap the threshold to avoid errors
		if threshold > _azureMaxSyncCopySize {
			return _azureMaxSyncCopySize
		}
		return threshold
	}
	return _azureMaxSyncCopySize
}

func (a *azureClient) copyObject(ctx context.Context, srcCli *azureClient, i CopyObjectInput) error {
	return retry.Do(ctx, func() error {
		// Remove standard HTTPS port :443 from endpoint if present
		endpoint := strings.TrimSuffix(srcCli.cfg.Endpoint, ":443")
		srcURL := fmt.Sprintf("https://%s.blob.%s/%s/%s", srcCli.cfg.Credential.AzureAccountName, endpoint, srcCli.cfg.Bucket, i.SrcAttr.Key)
		// Azure CopyFromURL always requires authentication for the source URL, even for same account
		// Generate SAS token for source URL
		srcSAS, err := a.getSAS(ctx, srcCli)
		if err != nil {
			return err
		}
		srcURL += "?" + srcSAS.Encode()

		blobCli := a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket).NewBlockBlobClient(i.DestKey)
		// we need to abort the previous copy operation before copy from url
		abortErr := func() error {
			blobProperties, err := blobCli.BlobClient().GetProperties(ctx, nil)
			if err != nil {
				return fmt.Errorf("storage: azure get properties: %w", err)
			}
			if blobProperties.CopyID != nil {
				if _, err = blobCli.AbortCopyFromURL(ctx, *blobProperties.CopyID, nil); err != nil {
					return fmt.Errorf("storage: azure abort copy from url: %w", err)
				}
			}
			return nil
		}()

		if _, err := blobCli.CopyFromURL(ctx, srcURL, nil); err != nil {
			// abortErr is nil when the blob had no previous copy to abort, and
			// a nil %w renders as "%!w(<nil>)", so wrap it only when set.
			if abortErr != nil {
				return fmt.Errorf("storage: azure copy from url: %w, abort previous copy: %w", err, abortErr)
			}
			return fmt.Errorf("storage: azure copy from url: %w", err)
		}

		return nil
	})
}

type azureBlockInfo struct {
	blockID string
	index   int
}

func (a *azureClient) multiPartCopy(ctx context.Context, srcCli *azureClient, i CopyObjectInput) error {
	parts, err := splitIntoParts(i.SrcAttr.Length)
	if err != nil {
		return fmt.Errorf("storage: azure split into parts: %w", err)
	}

	// Generate SAS token for source URL
	endpoint := strings.TrimSuffix(srcCli.cfg.Endpoint, ":443")
	srcBaseURL := fmt.Sprintf("https://%s.blob.%s/%s/%s", srcCli.cfg.Credential.AzureAccountName, endpoint, srcCli.cfg.Bucket, i.SrcAttr.Key)
	srcSAS, err := a.getSAS(ctx, srcCli)
	if err != nil {
		return fmt.Errorf("storage: azure get sas: %w", err)
	}
	srcURL := srcBaseURL + "?" + srcSAS.Encode()

	blobCli := a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket).NewBlockBlobClient(i.DestKey)

	blockInfos := make([]azureBlockInfo, 0, len(parts))
	var mu sync.Mutex
	g, subCtx := errgroup.WithContext(ctx)
	g.SetLimit(_maxCopyPartParallelism)

	for _, p := range parts {
		g.Go(func() error {
			// Block ID must be base64 encoded and all block IDs must have the same length
			blockID := base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "block-%08d", p.Index))

			a.logger.Debug("stage block from url",
				zap.String("dest_key", i.DestKey),
				zap.String("block_id", blockID),
				zap.Int("index", p.Index),
				zap.Int64("offset", p.Offset),
				zap.Int64("size", p.Size))

			err := retry.Do(subCtx, func() error {
				_, err := blobCli.StageBlockFromURL(subCtx, blockID, srcURL, &blockblob.StageBlockFromURLOptions{
					Range: azblob.HTTPRange{Offset: p.Offset, Count: p.Size},
				})
				if err != nil {
					return fmt.Errorf("storage: azure stage block from url: %w", err)
				}
				return nil
			})
			if err != nil {
				return err
			}

			mu.Lock()
			blockInfos = append(blockInfos, azureBlockInfo{blockID: blockID, index: p.Index})
			mu.Unlock()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return fmt.Errorf("storage: azure wait for stage block: %w", err)
	}

	// Sort block IDs by index to maintain order
	slices.SortFunc(blockInfos, func(a, b azureBlockInfo) int {
		return cmp.Compare(a.index, b.index)
	})

	blockIDs := make([]string, len(blockInfos))
	for i, info := range blockInfos {
		blockIDs[i] = info.blockID
	}

	// Commit all blocks
	_, err = blobCli.CommitBlockList(ctx, blockIDs, nil)
	if err != nil {
		return fmt.Errorf("storage: azure commit block list: %w", err)
	}

	return nil
}

func (a *azureClient) HeadObject(ctx context.Context, key string) (ObjectAttr, error) {
	resp, err := a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket).NewBlobClient(key).
		GetProperties(ctx, nil)
	if err != nil {
		return ObjectAttr{}, wrapObjectErr("azure get properties", err, bloberror.HasCode(err, bloberror.BlobNotFound))
	}

	return ObjectAttr{Key: key, Length: *resp.ContentLength}, nil
}

func (a *azureClient) GetObject(ctx context.Context, key string) (*Object, error) {
	blobCli := a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket).NewBlockBlobClient(key)
	resp, err := blobCli.DownloadStream(ctx, nil)
	if err != nil {
		return nil, wrapObjectErr("azure download stream", err, bloberror.HasCode(err, bloberror.BlobNotFound))
	}

	return &Object{
		Length: *resp.ContentLength,
		// NewRetryReader re-issues a ranged request from the current offset if the
		// stream breaks mid-read, instead of surfacing a partial-failure to callers.
		Body: resp.NewRetryReader(ctx, nil),
	}, nil
}

func (a *azureClient) UploadObject(ctx context.Context, i UploadObjectInput) error {
	if _, err := a.cli.UploadStream(ctx, a.cfg.Bucket, i.Key, i.Body, nil); err != nil {
		return fmt.Errorf("storage: azure upload stream: %w", err)
	}

	return nil
}

// iteratePager drives the Azure pager API as a sequence. It fetches one page
// at a time and yields the page's entries; a NextPage error is yielded and
// stops the sequence. Both flat (recursive) and hierarchy (delimiter)
// listings share this logic, differing only in the pager type and how a page
// is converted to ObjectAttr entries.
//
// Notice: the first call to `pager.More()` returns `true` even if the current
// prefix has no content, and ListBlobs* can yield empty pages (no blobs and
// no prefixes), so the loop keeps fetching until a page yields an entry or
// the pager is exhausted.
func iteratePager[T any](ctx context.Context, yield func(ObjectAttr, error) bool, pager *runtime.Pager[T], toAttrs func(T) []ObjectAttr) {
	for {
		if !pager.More() {
			return
		}

		page, err := pager.NextPage(ctx)
		if err != nil {
			yield(ObjectAttr{}, fmt.Errorf("storage: azure list prefix: %w", err))
			return
		}

		for _, attr := range toAttrs(page) {
			if !yield(attr, nil) {
				return
			}
		}
	}
}

// NewObjectIter constructs the pager lazily inside the sequence, so no
// request is made until the range starts. The pager fetches pages
// synchronously and keeps no background goroutine.
func (a *azureClient) NewObjectIter(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
	return func(yield func(ObjectAttr, error) bool) {
		if recursive {
			pager := a.cli.NewListBlobsFlatPager(a.cfg.Bucket, &azblob.ListBlobsFlatOptions{Prefix: new(prefix)})
			iteratePager(ctx, yield, pager, func(page azblob.ListBlobsFlatResponse) []ObjectAttr {
				attrs := make([]ObjectAttr, 0, len(page.Segment.BlobItems))
				for _, blob := range page.Segment.BlobItems {
					attrs = append(attrs, ObjectAttr{Key: *blob.Name, Length: *blob.Properties.ContentLength})
				}
				return attrs
			})
			return
		}

		pager := a.cli.ServiceClient().
			NewContainerClient(a.cfg.Bucket).
			NewListBlobsHierarchyPager("/", &container.ListBlobsHierarchyOptions{Prefix: new(prefix)})
		iteratePager(ctx, yield, pager, func(page container.ListBlobsHierarchyResponse) []ObjectAttr {
			attrs := make([]ObjectAttr, 0, len(page.Segment.BlobItems)+len(page.Segment.BlobPrefixes))
			for _, blob := range page.Segment.BlobItems {
				attrs = append(attrs, ObjectAttr{Key: *blob.Name, Length: *blob.Properties.ContentLength})
			}
			for _, prefix := range page.Segment.BlobPrefixes {
				attrs = append(attrs, ObjectAttr{Key: *prefix.Name})
			}
			return attrs
		})
	}
}

func (a *azureClient) DeleteObject(ctx context.Context, key string) error {
	if _, err := a.cli.DeleteBlob(ctx, a.cfg.Bucket, key, nil); err != nil {
		return wrapObjectErr("azure delete blob", err, bloberror.HasCode(err, bloberror.BlobNotFound))
	}

	return nil
}

// Azure Blob Batch takes at most 256 sub-requests per call.
const _azureDeleteObjectsBatchSize = 256

func (a *azureClient) DeleteObjectsBatchSize() int { return _azureDeleteObjectsBatchSize }

// DeleteObjects deletes a batch of keys with one Blob Batch request
// (POST ?restype=container&comp=batch). A key already gone counts as
// deleted, so a per-key failure inside the 202 response is retried as the
// whole batch without the already-deleted keys failing the retry.
func (a *azureClient) DeleteObjects(ctx context.Context, keys []string) error {
	return retry.Do(ctx, func() error {
		err := a.deleteObjects(ctx, keys)
		if isAzureBatchDeleteUnsupported(err) {
			// A backend without Blob Batch (an emulator on an old API
			// version) will never learn it, so skip the retries and tell
			// prefix deletion to degrade to per-key deletion.
			return retry.Unrecoverable(fmt.Errorf("%w: %w", errBatchDeleteUnsupported, err))
		}
		return err
	})
}

func (a *azureClient) deleteObjects(ctx context.Context, keys []string) error {
	containerCli := a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket)
	bb, err := containerCli.NewBatchBuilder()
	if err != nil {
		return fmt.Errorf("storage: azure new batch builder: %w", err)
	}
	for _, key := range keys {
		if err := bb.Delete(key, nil); err != nil {
			return fmt.Errorf("storage: azure add delete sub-request for %s: %w", key, err)
		}
	}

	resp, err := containerCli.SubmitBatch(ctx, bb, nil)
	if err != nil {
		return fmt.Errorf("storage: azure submit batch: %w", err)
	}

	var errs []error
	for _, item := range resp.Responses {
		if item.Error == nil || bloberror.HasCode(item.Error, bloberror.BlobNotFound) {
			continue
		}
		errs = append(errs, fmt.Errorf("storage: azure delete object %s: %w", lo.FromPtr(item.BlobName), item.Error))
	}

	return errors.Join(errs...)
}

// isAzureBatchDeleteUnsupported reports whether err is a NotImplemented
// rejection of the Blob Batch request itself, the answer an Azure-compatible
// endpoint without Blob Batch gives. Per-key failures decoded from a 202
// response never reach here: SubmitBatch returns them on the response, not
// as the error.
func isAzureBatchDeleteUnsupported(err error) bool {
	if azErr, ok := errors.AsType[*azcore.ResponseError](err); ok {
		return azErr.StatusCode == http.StatusNotImplemented
	}
	return false
}

func (a *azureClient) BucketExist(ctx context.Context, _ string) (bool, error) {
	_, err := a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket).
		GetProperties(ctx, &container.GetPropertiesOptions{})
	if err != nil {
		if bloberror.HasCode(err, bloberror.ContainerNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("storage: azure get container properties: %w", err)
	}

	return true, nil
}

func (a *azureClient) CreateBucket(ctx context.Context) error {
	_, err := a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket).Create(ctx, &azblob.CreateContainerOptions{})
	if err != nil {
		return fmt.Errorf("storage: azure create container: %w", err)
	}

	return nil
}

var _ Copier = (*azureCopier)(nil)

// azureCopier performs server-side Azure Blob copies (*azureClient -> *azureClient)
// under a two-level semaphore hierarchy: objSem bounds concurrently open
// objects (and active block-staging sessions), while ioSem bounds individual
// leaf Azure RPCs (CopyFromURL, StageBlockFromURL, CommitBlockList).
type azureCopier struct {
	src  *azureClient
	dest *azureClient

	objSem *semaphore.Weighted
	ioSem  *semaphore.Weighted

	multipartThreshold int64
	// Optional override for tests; zero uses _azureDefaultCopyBlock.
	blockSize int64

	logger *zap.Logger
}

func newAzureCopier(src, dest *azureClient, opt CopierOpt) *azureCopier {
	concurrency := opt.Concurrency
	if concurrency <= 0 {
		concurrency = _defaultCopyConcurrency
	}
	threshold := opt.MultipartThreshold
	if threshold <= 0 || threshold > _azureMaxSyncCopySize {
		threshold = _azureMaxSyncCopySize
	}
	return &azureCopier{
		src:                src,
		dest:               dest,
		objSem:             semaphore.NewWeighted(int64(concurrency)),
		ioSem:              semaphore.NewWeighted(int64(concurrency)),
		multipartThreshold: threshold,
		logger: log.L().With(
			zap.String("src", src.cfg.Bucket),
			zap.String("dest", dest.cfg.Bucket),
			zap.String("copier", "azure"),
		),
	}
}

func (c *azureCopier) CopyObjects(ctx context.Context, attrs []CopyAttr, opts ...CopyOpt) error {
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
		return fmt.Errorf("storage: azure copier acquire object semaphore: %w", acquireErr)
	}
	return nil
}

func (c *azureCopier) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...CopyOpt) error {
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
			iterErr = fmt.Errorf("storage: azure copier iter object: %w", err)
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
		return fmt.Errorf("storage: azure copier acquire object semaphore: %w", acquireErr)
	}
	return nil
}

func (c *azureCopier) withIO(ctx context.Context, fn func(context.Context) error) error {
	if err := c.ioSem.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("storage: azure copier acquire io semaphore: %w", err)
	}
	defer c.ioSem.Release(1)
	return fn(ctx)
}

func (c *azureCopier) shouldMultipart(attr CopyAttr) bool {
	if attr.Src.Length <= _azureMinBlockSize {
		return false
	}
	return attr.Src.Length >= c.multipartThreshold || attr.Src.Length > _azureMaxSyncCopySize
}

func (c *azureCopier) sourceBlobURL(ctx context.Context, key string) (string, error) {
	token, err := c.src.sourceSAS(ctx)
	if err != nil {
		return "", err
	}
	endpoint := strings.TrimSuffix(c.src.cfg.Endpoint, ":443")
	u := url.URL{
		Scheme:   "https",
		Host:     fmt.Sprintf("%s.blob.%s", c.src.cfg.Credential.AzureAccountName, endpoint),
		Path:     "/" + c.src.cfg.Bucket + "/" + key,
		RawQuery: token,
	}
	return u.String(), nil
}

func (c *azureCopier) copyObject(ctx context.Context, attr CopyAttr, copied *atomic.Int64) error {
	if c.shouldMultipart(attr) {
		return c.copyBlocks(ctx, attr, copied)
	}
	return c.copySingle(ctx, attr, copied)
}

func (c *azureCopier) copySingle(ctx context.Context, attr CopyAttr, copied *atomic.Int64) error {
	c.logger.Debug("copy object by single part", zap.String("src_key", attr.Src.Key), zap.String("dest_key", attr.DestKey))

	srcURL, err := c.sourceBlobURL(ctx, attr.Src.Key)
	if err != nil {
		return err
	}

	blobCli := c.dest.cli.ServiceClient().NewContainerClient(c.dest.cfg.Bucket).NewBlockBlobClient(attr.DestKey)
	err = c.withIO(ctx, func(ctx context.Context) error {
		if _, err := blobCli.CopyFromURL(ctx, srcURL, nil); err != nil {
			if bloberror.HasCode(err, bloberror.PendingCopyOperation) {
				if abortErr := abortPendingCopy(ctx, blobCli); abortErr != nil {
					return fmt.Errorf("storage: azure copy from %s/%s to %s/%s: %w (abort pending copy: %w)",
						c.src.cfg.Bucket, attr.Src.Key, c.dest.cfg.Bucket, attr.DestKey, err, abortErr)
				}
				if _, retryErr := blobCli.CopyFromURL(ctx, srcURL, nil); retryErr != nil {
					return wrapObjectErr(
						fmt.Sprintf("azure copy from %s/%s to %s/%s", c.src.cfg.Bucket, attr.Src.Key, c.dest.cfg.Bucket, attr.DestKey),
						retryErr,
						isAzureCopySourceNotFound(retryErr),
					)
				}
				return nil
			}
			return wrapObjectErr(
				fmt.Sprintf("azure copy from %s/%s to %s/%s", c.src.cfg.Bucket, attr.Src.Key, c.dest.cfg.Bucket, attr.DestKey),
				err,
				isAzureCopySourceNotFound(err),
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

func abortPendingCopy(ctx context.Context, blobCli *blockblob.Client) error {
	props, err := blobCli.BlobClient().GetProperties(ctx, nil)
	if err != nil {
		if bloberror.HasCode(err, bloberror.BlobNotFound) {
			return nil
		}
		return fmt.Errorf("get properties: %w", err)
	}
	if props.CopyID == nil {
		return nil
	}
	if _, err := blobCli.AbortCopyFromURL(ctx, *props.CopyID, nil); err != nil {
		if bloberror.HasCode(err, bloberror.NoPendingCopyOperation) {
			return nil
		}
		return fmt.Errorf("abort copy %s: %w", *props.CopyID, err)
	}
	return nil
}

func (c *azureCopier) copyBlocks(ctx context.Context, attr CopyAttr, copied *atomic.Int64) (retErr error) {
	c.logger.Debug("copy object by blocks", zap.String("src_key", attr.Src.Key), zap.String("dest_key", attr.DestKey))

	blocks, err := c.splitBlocks(attr.Src.Length)
	if err != nil {
		return err
	}

	srcURL, err := c.sourceBlobURL(ctx, attr.Src.Key)
	if err != nil {
		return err
	}

	// Azure uncommitted blocks are invisible until CommitBlockList and expire
	// automatically after 7 days (there is no abort API), so failure cleanup
	// only needs to roll back reported progress after in-flight blocks drain.
	var reported atomic.Int64
	defer func() {
		if retErr != nil {
			if n := reported.Load(); n > 0 && copied != nil {
				copied.Add(-n)
			}
		}
	}()

	blobCli := c.dest.cli.ServiceClient().NewContainerClient(c.dest.cfg.Bucket).NewBlockBlobClient(attr.DestKey)
	blockIDs := make([]string, len(blocks))

	blockParentCtx, blockCancel := context.WithCancel(ctx)
	defer blockCancel()
	blockEG, blockCtx := errgroup.WithContext(blockParentCtx)

	var acquireErr error
	for idx, b := range blocks {
		if err := c.ioSem.Acquire(blockCtx, 1); err != nil {
			acquireErr = err
			blockCancel()
			break
		}
		blockID := azureBlockID(b.Index)
		blockIDs[idx] = blockID
		blockEG.Go(func() error {
			defer c.ioSem.Release(1)

			if err := c.stageBlock(blockCtx, blobCli, attr, srcURL, blockID, b); err != nil {
				return err
			}
			reported.Add(b.Size)
			if copied != nil {
				copied.Add(b.Size)
			}
			return nil
		})
	}

	// Wait runs while holding 1 objSem and 0 ioSem permits, so block workers
	// can always make progress even when Concurrency == 1, and every in-flight
	// StageBlockFromURL finishes before deferred byte rollback runs.
	waitErr := blockEG.Wait()
	if waitErr != nil {
		return waitErr
	}
	if acquireErr != nil {
		return fmt.Errorf("storage: azure copier acquire io semaphore: %w", acquireErr)
	}

	return c.withIO(ctx, func(ctx context.Context) error {
		if _, err := blobCli.CommitBlockList(ctx, blockIDs, nil); err != nil {
			return fmt.Errorf("storage: azure commit block list %s/%s: %w", c.dest.cfg.Bucket, attr.DestKey, err)
		}
		return nil
	})
}

func (c *azureCopier) stageBlock(ctx context.Context, blobCli *blockblob.Client, attr CopyAttr, srcURL, blockID string, b azureBlock) error {
	c.logger.Debug("stage block from url",
		zap.String("dest_key", attr.DestKey),
		zap.String("block_id", blockID),
		zap.Int("index", b.Index),
		zap.Int64("offset", b.Offset),
		zap.Int64("size", b.Size))

	_, err := blobCli.StageBlockFromURL(ctx, blockID, srcURL, &blockblob.StageBlockFromURLOptions{
		Range: azblob.HTTPRange{Offset: b.Offset, Count: b.Size},
	})
	if err != nil {
		return wrapObjectErr(
			fmt.Sprintf("azure stage block %d from %s/%s to %s/%s", b.Index, c.src.cfg.Bucket, attr.Src.Key, c.dest.cfg.Bucket, attr.DestKey),
			err,
			isAzureCopySourceNotFound(err),
		)
	}
	return nil
}

// isAzureCopySourceNotFound reports whether a CopyFromURL or StageBlockFromURL
// failure means the source blob does not exist. Azure returns CannotVerifyCopySource
// for both 404 (missing source) and 403 (bad SAS/firewall), so status 404 is
// required and a non-BlobNotFound x-ms-copy-source-error-code (such as
// ContainerNotFound) is rejected.
func isAzureCopySourceNotFound(err error) bool {
	if bloberror.HasCode(err, bloberror.BlobNotFound) {
		return true
	}
	azErr, ok := errors.AsType[*azcore.ResponseError](err)
	if !ok || azErr.StatusCode != http.StatusNotFound {
		return false
	}
	if !bloberror.HasCode(err, bloberror.CannotVerifyCopySource) {
		return false
	}
	if azErr.RawResponse != nil {
		if srcCode := azErr.RawResponse.Header.Get("x-ms-copy-source-error-code"); srcCode != "" && srcCode != string(bloberror.BlobNotFound) {
			return false
		}
	}
	return true
}

type azureBlock struct {
	Index  int
	Offset int64
	Size   int64
}

func azureBlockID(index int) string {
	// Block IDs for a blob must be base64-encoded strings of identical length.
	return base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "block-%08d", index))
}

// splitBlocks partitions totalSize into Azure Block Blob blocks (<= 50,000
// blocks, every block in [1 B, 4000 MiB], total <= 50,000 * 4000 MiB).
// c.blockSize sets the target block size (defaulting to 64 MiB); when
// totalSize is below 2*blockSize (for example when a caller lowers
// MultipartThreshold), blockSize shrinks toward ceil(totalSize/2) down to 1 B
// so block copy splits into two balanced blocks without leaving a 1-byte tail
// on odd sizes, while scaling up above the target size when needed to stay
// within 50,000 blocks.
func (c *azureCopier) splitBlocks(totalSize int64) ([]azureBlock, error) {
	if totalSize <= 0 {
		return nil, fmt.Errorf("storage: azure block copy total size %d must be positive", totalSize)
	}
	if totalSize > _azureMaxObjectSize {
		return nil, fmt.Errorf("storage: azure block copy total size %d exceeds max object size %d", totalSize, _azureMaxObjectSize)
	}

	desiredBlockSize := c.blockSize
	if desiredBlockSize <= 0 {
		desiredBlockSize = _azureDefaultCopyBlock
	}
	blockSize := min(max(desiredBlockSize, _azureMinBlockSize), _azureMaxBlockSize)
	if totalSize == _azureMinBlockSize {
		return []azureBlock{{Index: 0, Offset: 0, Size: totalSize}}, nil
	}
	blockSize = max(_azureMinBlockSize, min(blockSize, (totalSize+1)/2))
	minForMaxBlocks := (totalSize + _azureMaxBlocks - 1) / _azureMaxBlocks
	blockSize = max(blockSize, minForMaxBlocks)

	numBlocks := int((totalSize + blockSize - 1) / blockSize)
	blocks := make([]azureBlock, 0, numBlocks)
	var offset int64
	for index := 0; offset < totalSize; index++ {
		size := min(totalSize-offset, blockSize)
		blocks = append(blocks, azureBlock{Index: index, Offset: offset, Size: size})
		offset += size
	}

	return blocks, nil
}
