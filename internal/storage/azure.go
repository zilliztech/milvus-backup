package storage

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"strings"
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
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/retry"
)

var _ Client = (*azureClient)(nil)
var _ batchDeleter = (*azureClient)(nil)
var _ multipartCopyDest = (*azureClient)(nil)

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

	logger *zap.Logger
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

const _azureMaxSyncCopySize int64 = 256 * _MiB

func (a *azureClient) multipartCopyThreshold(_ Client) int64 {
	if a.cfg.MultipartCopyThresholdMiB > 0 {
		// Azure CopyFromURL (synchronous copy) has a 256 MiB limit,
		// so cap the threshold to avoid errors.
		return min(a.cfg.MultipartCopyThresholdMiB*_MiB, _azureMaxSyncCopySize)
	}
	return _azureMaxSyncCopySize
}

func (a *azureClient) sourceBlobURL(ctx context.Context, srcCli *azureClient, srcKey string) (string, error) {
	endpoint := strings.TrimSuffix(srcCli.cfg.Endpoint, ":443")
	srcSAS, err := a.getSAS(ctx, srcCli)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("https://%s.blob.%s/%s/%s?%s",
		srcCli.cfg.Credential.AzureAccountName, endpoint, srcCli.cfg.Bucket, srcKey, srcSAS.Encode()), nil
}

func (a *azureClient) CopyObject(ctx context.Context, i CopyObjectInput) error {
	srcCli, ok := i.SrcCli.(*azureClient)
	if !ok {
		return fmt.Errorf("storage: azure copy object src client is not azure")
	}

	a.logger.Debug("copy object by single part", zap.String("src_key", i.SrcAttr.Key), zap.String("dest_key", i.DestKey))
	return retry.Do(ctx, func() error {
		// Azure CopyFromURL always requires authentication for the source URL, even for same account.
		srcURL, err := a.sourceBlobURL(ctx, srcCli, i.SrcAttr.Key)
		if err != nil {
			return err
		}

		blobCli := a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket).NewBlockBlobClient(i.DestKey)
		// Abort any previous pending copy operation before CopyFromURL.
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

type azureMultipartCopy struct {
	a        *azureClient
	blobCli  *blockblob.Client
	srcURL   string
	destKey  string
	blockIDs []string
}

func (a *azureClient) newMultipartCopy(ctx context.Context, src Client, srcKey, destKey string, numParts int) (copyPartUpload, error) {
	srcCli, ok := src.(*azureClient)
	if !ok {
		return nil, fmt.Errorf("storage: azure copy object src client is not azure")
	}

	srcURL, err := a.sourceBlobURL(ctx, srcCli, srcKey)
	if err != nil {
		return nil, fmt.Errorf("storage: azure get sas: %w", err)
	}

	return &azureMultipartCopy{
		a:        a,
		blobCli:  a.cli.ServiceClient().NewContainerClient(a.cfg.Bucket).NewBlockBlobClient(destKey),
		srcURL:   srcURL,
		destKey:  destKey,
		blockIDs: make([]string, numParts),
	}, nil
}

func (m *azureMultipartCopy) copyPart(ctx context.Context, p part) error {
	// Block IDs must be base64-encoded and share the same length within a blob.
	blockID := base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("block-%08d", p.Index)))

	m.a.logger.Debug("stage block from url",
		zap.String("dest_key", m.destKey),
		zap.String("block_id", blockID),
		zap.Int("index", p.Index),
		zap.Int64("offset", p.Offset),
		zap.Int64("size", p.Size))

	err := retry.Do(ctx, func() error {
		_, err := m.blobCli.StageBlockFromURL(ctx, blockID, m.srcURL, &blockblob.StageBlockFromURLOptions{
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

	m.blockIDs[p.Index-1] = blockID
	return nil
}

func (m *azureMultipartCopy) complete(ctx context.Context) error {
	if _, err := m.blobCli.CommitBlockList(ctx, m.blockIDs, nil); err != nil {
		return fmt.Errorf("storage: azure commit block list: %w", err)
	}
	return nil
}

func (m *azureMultipartCopy) abort(context.Context) {}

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
