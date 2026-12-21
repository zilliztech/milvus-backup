package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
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
			cli := &azureClient{cfg: Config{MultipartCopyThresholdMiB: tt.thresholdMiB}}
			assert.Equal(t, tt.want, cli.multipartCopyThreshold(nil))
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

// newAzureBatchTestClient builds an azureClient whose HTTP layer is fn.
func newAzureBatchTestClient(t *testing.T, fn azureTransportFunc) *azureClient {
	t.Helper()
	cred, err := azblob.NewSharedKeyCredential("account", base64.StdEncoding.EncodeToString([]byte("sk")))
	require.NoError(t, err)
	cli, err := azblob.NewClientWithSharedKeyCredential("https://account.blob.core.windows.net/", cred, &azblob.ClientOptions{
		ClientOptions: policy.ClientOptions{Transport: fn},
	})
	require.NoError(t, err)
	return &azureClient{cfg: Config{Bucket: "bucket"}, cli: cli}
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

// TestAzureSASUsesUTC locks that both SAS signing paths emit UTC timestamps
// even when given a non-UTC local time: azblob/sas formats times with a
// literal "Z" layout without calling .UTC(), so a local time would shift
// st/se/KeyInfo by the host's timezone offset.
func TestAzureSASUsesUTC(t *testing.T) {
	// 2026-11-25 16:00:00 +08:00 == 2026-11-25 08:00:00 UTC.
	nonUTC := time.Date(2026, 11, 25, 16, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))

	t.Run("SharedKey", func(t *testing.T) {
		cli := &azureClient{
			cfg: Config{
				Credential: Credential{Type: Static, AK: "account", SK: azureSharedKey(), AzureAccountName: "account"},
			},
		}

		qp, err := cli.signAccountSAS(cli, nonUTC)
		require.NoError(t, err)

		query, err := url.ParseQuery(qp.Encode())
		require.NoError(t, err)
		assert.Equal(t, "2026-11-27T08:00:00Z", query.Get("se"))
	})

	t.Run("UserDelegation", func(t *testing.T) {
		var sentKeyInfo struct {
			Start  string `xml:"Start"`
			Expiry string `xml:"Expiry"`
		}
		svc, err := service.NewClientWithNoCredential("https://account.blob.core.windows.net/", &service.ClientOptions{
			ClientOptions: policy.ClientOptions{
				Transport: azureTransportFunc(func(r *http.Request) (*http.Response, error) {
					body, err := io.ReadAll(r.Body)
					if err != nil {
						return nil, err
					}
					if err := xml.Unmarshal(body, &sentKeyInfo); err != nil {
						return nil, err
					}
					respXML := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>
<UserDelegationKey>
	<SignedOid>00000000-0000-0000-0000-000000000001</SignedOid>
	<SignedTid>00000000-0000-0000-0000-000000000002</SignedTid>
	<SignedStart>%s</SignedStart>
	<SignedExpiry>%s</SignedExpiry>
	<SignedService>b</SignedService>
	<SignedVersion>2023-11-03</SignedVersion>
	<Value>%s</Value>
</UserDelegationKey>`, sentKeyInfo.Start, sentKeyInfo.Expiry, azureSharedKey())
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{"application/xml"}},
						Body:       io.NopCloser(bytes.NewBufferString(respXML)),
						Request:    r,
					}, nil
				}),
			},
		})
		require.NoError(t, err)

		cli := &azureClient{
			cfg:    Config{Bucket: "milvus-bucket", Credential: Credential{Type: IAM, AzureAccountName: "account"}},
			sasCli: svc,
		}

		qp, err := cli.signUserDelegationSAS(t.Context(), cli, nonUTC)
		require.NoError(t, err)

		assert.Equal(t, "2026-11-25T07:59:50Z", sentKeyInfo.Start)
		assert.Equal(t, "2026-11-27T07:59:50Z", sentKeyInfo.Expiry)

		query, err := url.ParseQuery(qp.Encode())
		require.NoError(t, err)
		assert.Equal(t, "2026-11-25T07:59:50Z", query.Get("st"))
		assert.Equal(t, "2026-11-27T07:59:50Z", query.Get("se"))
	})
}

func TestAzureBucketExist(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		errorCode bloberror.Code
		wantExist bool
		wantErr   bool
	}{
		{"Exists", http.StatusOK, "", true, false},
		{"ContainerNotFound", http.StatusNotFound, bloberror.ContainerNotFound, false, false},
		{"Forbidden", http.StatusForbidden, bloberror.AuthorizationPermissionMismatch, false, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := newAzureBatchTestClient(t, func(r *http.Request) (*http.Response, error) {
				h := http.Header{}
				if tt.errorCode != "" {
					h.Set("x-ms-error-code", string(tt.errorCode))
				}
				return &http.Response{
					StatusCode: tt.status,
					Header:     h,
					Body:       http.NoBody,
					Request:    r,
				}, nil
			})

			exist, err := cli.BucketExist(t.Context(), "")
			assert.Equal(t, tt.wantExist, exist)
			if tt.wantErr {
				require.Error(t, err)
				assert.True(t, bloberror.HasCode(err, tt.errorCode))
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestAzureObjectNotFound(t *testing.T) {
	tests := []struct {
		name         string
		status       int
		errorCode    bloberror.Code
		wantNotFound bool
	}{
		{"BlobNotFound", http.StatusNotFound, bloberror.BlobNotFound, true},
		{"ContainerNotFound", http.StatusNotFound, bloberror.ContainerNotFound, false},
		{"PermissionDenied", http.StatusForbidden, bloberror.AuthorizationPermissionMismatch, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := newAzureBatchTestClient(t, func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: tt.status,
					Header: http.Header{
						"Content-Type":    []string{"application/xml"},
						"x-ms-error-code": []string{string(tt.errorCode)},
					},
					Body: io.NopCloser(bytes.NewBufferString(
						fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?><Error><Code>%s</Code><Message>msg</Message></Error>`, tt.errorCode))),
					Request: r,
				}, nil
			})

			check := func(err error) {
				require.Error(t, err)
				if tt.wantNotFound {
					assert.ErrorIs(t, err, ErrObjectNotFound)
				} else {
					assert.NotErrorIs(t, err, ErrObjectNotFound)
				}
			}

			_, err := cli.HeadObject(t.Context(), "blob")
			check(err)

			_, err = cli.GetObject(t.Context(), "blob")
			check(err)

			err = cli.DeleteObject(t.Context(), "blob")
			check(err)
		})
	}
}

func TestAzureMultipartCopy(t *testing.T) {
	src := &azureClient{
		cfg: Config{
			Bucket:   "src-container",
			Endpoint: "core.windows.net:443",
			Credential: Credential{
				Type:             Static,
				AK:               "srcaccount",
				SK:               azureSharedKey(),
				AzureAccountName: "srcaccount",
			},
		},
	}

	var mu sync.Mutex
	var ranges []string
	var commitBody string
	dest := newAzureBatchTestClient(t, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Query().Get("comp") {
		case "block":
			mu.Lock()
			for k, vals := range r.Header {
				if strings.EqualFold(k, "x-ms-source-range") && len(vals) > 0 {
					ranges = append(ranges, vals[0])
				}
			}
			mu.Unlock()
			return &http.Response{StatusCode: http.StatusCreated, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
		case "blocklist":
			b, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			commitBody = string(b)
			return &http.Response{StatusCode: http.StatusCreated, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
		default:
			return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
	})
	dest.cfg.MultipartCopyThresholdMiB = 10
	dest.logger = zap.NewNop()

	cp := newCopier(src, dest, false, nil)
	err := cp.copy(t.Context(), CopyAttr{
		Src:     ObjectAttr{Key: "src/blob", Length: 11 * _MiB},
		DestKey: "dest/blob",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 11*_MiB, cp.copied())
	assert.ElementsMatch(t, []string{"bytes=0-10485759", "bytes=10485760-11534335"}, ranges)

	b1 := base64.StdEncoding.EncodeToString([]byte("block-00000001"))
	b2 := base64.StdEncoding.EncodeToString([]byte("block-00000002"))
	assert.Less(t, strings.Index(commitBody, b1), strings.Index(commitBody, b2))
}
