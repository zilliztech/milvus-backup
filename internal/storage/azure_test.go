package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAzureMultipartCopyThreshold(t *testing.T) {
	tests := []struct {
		name         string
		thresholdMiB int64
		want         int64
	}{
		{"DefaultThreshold", 0, _azureMaxSyncCopySize},
		{"ConfiguredBelowLimit", 100, 100 * _MiB},
		{"ConfiguredAtLimit", 256, _azureMaxSyncCopySize},
		{"ConfiguredAboveLimitCapped", 500, _azureMaxSyncCopySize},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := &AzureClient{cfg: Config{MultipartCopyThresholdMiB: tt.thresholdMiB}}
			assert.Equal(t, tt.want, cli.multipartCopyThreshold())
		})
	}
}

func TestAzureIteratePager(t *testing.T) {
	// A pagination error must surface through the sequence instead of ending
	// silently and letting copy/delete/verify tasks return nil.
	t.Run("SurfacesPaginationError", func(t *testing.T) {
		listErr := errors.New("azure list blobs failed")
		pager := runtime.NewPager(runtime.PagingHandler[[]ObjectAttr]{
			More: func([]ObjectAttr) bool { return true },
			Fetcher: func(context.Context, *[]ObjectAttr) ([]ObjectAttr, error) {
				return nil, listErr
			},
		})
		seq := func(yield func(ObjectAttr, error) bool) {
			iteratePager(context.Background(), yield, pager, func(page []ObjectAttr) []ObjectAttr { return page })
		}

		var got error
		for _, err := range seq {
			if err != nil {
				got = err
				break
			}
		}
		require.ErrorIs(t, got, listErr)
	})

	// ListBlobs* can return an empty page before a populated page; the iterator
	// must skip the empty page and yield items from subsequent pages.
	t.Run("SkipsEmptyPageBeforeItems", func(t *testing.T) {
		want := []ObjectAttr{{Key: "a/b", Length: 10}, {Key: "a/c", Length: 20}}
		fetched := 0
		pager := runtime.NewPager(runtime.PagingHandler[[]ObjectAttr]{
			More: func([]ObjectAttr) bool { return fetched < 2 },
			Fetcher: func(context.Context, *[]ObjectAttr) ([]ObjectAttr, error) {
				fetched++
				if fetched == 1 {
					return nil, nil
				}
				return want, nil
			},
		})
		seq := func(yield func(ObjectAttr, error) bool) {
			iteratePager(context.Background(), yield, pager, func(page []ObjectAttr) []ObjectAttr { return page })
		}

		var got []ObjectAttr
		for attr, err := range seq {
			require.NoError(t, err)
			got = append(got, attr)
		}
		assert.Equal(t, 2, fetched)
		assert.Equal(t, want, got)
	})
}

// azureBatchPart describes one sub-response in a fake Blob Batch reply.
type azureBatchPart struct {
	contentID int
	status    string // e.g. "204 No Content"
	errorCode string // x-ms-error-code, empty for a success sub-response
}

// azureTransportFunc adapts a handler func to azcore's policy.Transporter.
type azureTransportFunc func(*http.Request) (*http.Response, error)

func (f azureTransportFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

// newAzureBatchTestClient builds an AzureClient whose HTTP layer is fn.
func newAzureBatchTestClient(t *testing.T, fn azureTransportFunc) *AzureClient {
	t.Helper()
	cred, err := azblob.NewSharedKeyCredential("account", base64.StdEncoding.EncodeToString([]byte("sk")))
	require.NoError(t, err)
	cli, err := azblob.NewClientWithSharedKeyCredential("https://account.blob.core.windows.net/", cred, &azblob.ClientOptions{
		ClientOptions: policy.ClientOptions{Transport: fn},
	})
	require.NoError(t, err)
	return &AzureClient{cfg: Config{Bucket: "bucket"}, cli: cli}
}

// azureBatchResponse renders a 202 Blob Batch response carrying parts.
func azureBatchResponse(r *http.Request, parts []azureBatchPart) *http.Response {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	for _, p := range parts {
		h := textproto.MIMEHeader{}
		h.Set("Content-Type", "application/http")
		h.Set("Content-ID", strconv.Itoa(p.contentID))
		pw, err := w.CreatePart(h)
		if err != nil {
			panic(err)
		}
		fmt.Fprintf(pw, "HTTP/1.1 %s\r\n", p.status)
		if p.errorCode != "" {
			fmt.Fprintf(pw, "x-ms-error-code: %s\r\n", p.errorCode)
		}
		fmt.Fprintf(pw, "x-ms-request-id: req-%d\r\n", p.contentID)
		fmt.Fprintf(pw, "x-ms-version: 2023-11-03\r\n\r\n")
		if p.errorCode != "" {
			fmt.Fprintf(pw, `<?xml version="1.0" encoding="utf-8"?><Error><Code>%s</Code><Message>msg</Message></Error>`, p.errorCode)
		}
	}
	if err := w.Close(); err != nil {
		panic(err)
	}

	return &http.Response{
		StatusCode: http.StatusAccepted,
		Header:     http.Header{"Content-Type": []string{"multipart/mixed; boundary=" + w.Boundary()}},
		Body:       io.NopCloser(&buf),
		Request:    r,
	}
}

// TestAzureDeleteObjects pins the happy path: a batch of keys goes out as one
// Blob Batch request carrying one delete sub-request per key.
func TestAzureDeleteObjects(t *testing.T) {
	var batchReqCount atomic.Int32
	cli := newAzureBatchTestClient(t, azureTransportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("comp") != "batch" {
			return nil, errors.New("unexpected request")
		}
		batchReqCount.Add(1)

		body, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		// Blob names travel URL-escaped in the sub-request path.
		assert.Equal(t, 2, bytes.Count(body, []byte("\nDELETE ")), "one delete sub-request per key")
		assert.Contains(t, string(body), "DELETE /bucket/a%2Fb%2Fc")
		assert.Contains(t, string(body), "DELETE /bucket/a%2Fb%2Fd")

		return azureBatchResponse(r, []azureBatchPart{
			{contentID: 0, status: "204 No Content"},
			{contentID: 1, status: "204 No Content"},
		}), nil
	}))

	err := cli.DeleteObjects(context.Background(), []string{"a/b/c", "a/b/d"})
	require.NoError(t, err)
	assert.EqualValues(t, 1, batchReqCount.Load(), "one batch is one Blob Batch request")
}

// TestAzureDeleteObjectsNotFoundSwallowed pins the idempotency contract: a
// key that is already gone answers BlobNotFound inside the 202 response and
// must not fail the batch, or a retried batch would choke on the keys its
// previous attempt already deleted.
func TestAzureDeleteObjectsNotFoundSwallowed(t *testing.T) {
	cli := newAzureBatchTestClient(t, azureTransportFunc(func(r *http.Request) (*http.Response, error) {
		return azureBatchResponse(r, []azureBatchPart{
			{contentID: 0, status: "204 No Content"},
			{contentID: 1, status: "404 The specified blob does not exist.", errorCode: string(bloberror.BlobNotFound)},
		}), nil
	}))

	err := cli.DeleteObjects(context.Background(), []string{"a/b/c", "a/b/gone"})
	assert.NoError(t, err)
}

// TestAzureDeleteObjectsPerItemFailureRetried pins the failure contract: a
// failed sub-response inside a 202 fails the batch, and the whole batch is
// retried. synctest fast-forwards the retry backoff.
func TestAzureDeleteObjectsPerItemFailureRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var batchReqCount atomic.Int32
		cli := newAzureBatchTestClient(t, azureTransportFunc(func(r *http.Request) (*http.Response, error) {
			batchReqCount.Add(1)
			return azureBatchResponse(r, []azureBatchPart{
				{contentID: 0, status: "204 No Content"},
				{contentID: 1, status: "500 Internal Server Error", errorCode: "InternalError"},
			}), nil
		}))

		err := cli.DeleteObjects(context.Background(), []string{"a/b/c", "a/b/d"})
		require.ErrorContains(t, err, "azure delete object a/b/d")
		assert.Greater(t, batchReqCount.Load(), int32(1), "a failed sub-response retries the batch")
	})
}

// TestAzureDeleteObjectsNotImplemented pins the degrade contract: a backend
// answering 501 to the Blob Batch request gets the error wrapped with
// errBatchDeleteUnsupported, and the request is not retried.
func TestAzureDeleteObjectsNotImplemented(t *testing.T) {
	var batchReqCount atomic.Int32
	cli := newAzureBatchTestClient(t, azureTransportFunc(func(r *http.Request) (*http.Response, error) {
		batchReqCount.Add(1)
		return &http.Response{
			StatusCode: http.StatusNotImplemented,
			Header:     http.Header{"Content-Type": []string{"application/xml"}},
			Body: io.NopCloser(bytes.NewReader([]byte(
				`<?xml version="1.0" encoding="utf-8"?><Error><Code>NotImplemented</Code><Message>Blob Batch is not supported.</Message></Error>`))),
			Request: r,
		}, nil
	}))

	err := cli.DeleteObjects(context.Background(), []string{"a/b/c", "a/b/d"})
	assert.ErrorIs(t, err, errBatchDeleteUnsupported)
	assert.EqualValues(t, 1, batchReqCount.Load(), "NotImplemented must not be retried")
}

// The azure service URL is always https, so a private CA can only enter
// through the pipeline transport; this locks that wiring via the loud failure
// path of a missing CA file.
func TestNewAzureClientCACert(t *testing.T) {
	cred := Credential{Type: Static, AK: "account", SK: base64.StdEncoding.EncodeToString([]byte("account-key")), AzureAccountName: "account"}

	t.Run("MissingFile", func(t *testing.T) {
		cfg := Config{
			Provider:   "azure",
			Endpoint:   "blob.core.windows.net",
			CACertPath: filepath.Join(t.TempDir(), "no-such-ca.pem"),
			Credential: cred,
		}

		cli, err := newAzureClient(cfg)
		assert.ErrorContains(t, err, "read ca cert")
		assert.Nil(t, cli)
	})
}
