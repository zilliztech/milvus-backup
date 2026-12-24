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
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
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

func azureReqHeader(r *http.Request, name string) string {
	if v := r.Header.Get(name); v != "" {
		return v
	}
	if vals := r.Header[name]; len(vals) > 0 {
		return vals[0]
	}
	return ""
}

func azureErrorResponse(r *http.Request, status int, code bloberror.Code, extraHeaders map[string]string) *http.Response {
	h := http.Header{}
	h.Set("Content-Type", "application/xml")
	h.Set("x-ms-error-code", string(code))
	for k, v := range extraHeaders {
		h.Set(k, v)
	}
	return &http.Response{
		StatusCode: status,
		Header:     h,
		Body: io.NopCloser(bytes.NewBufferString(
			fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?><Error><Code>%s</Code><Message>msg</Message></Error>`, code))),
		Request: r,
	}
}

func newAzureTestClient(t *testing.T, cfg Config, fn azureTransportFunc) *azureClient {
	t.Helper()
	cred, err := azblob.NewSharedKeyCredential(cfg.Credential.AK, cfg.Credential.SK)
	require.NoError(t, err)
	ep := fmt.Sprintf("https://%s.blob.%s/", cfg.Credential.AzureAccountName, strings.TrimSuffix(cfg.Endpoint, ":443"))
	cli, err := azblob.NewClientWithSharedKeyCredential(ep, cred, &azblob.ClientOptions{
		ClientOptions: policy.ClientOptions{Transport: fn},
	})
	require.NoError(t, err)
	return &azureClient{cfg: cfg, cli: cli}
}

func newAzureTestServiceClient(t *testing.T, account string, fn azureTransportFunc) *service.Client {
	t.Helper()
	svc, err := service.NewClientWithNoCredential(fmt.Sprintf("https://%s.blob.core.windows.net/", account), &service.ClientOptions{
		ClientOptions: policy.ClientOptions{Transport: fn},
	})
	require.NoError(t, err)
	return svc
}

func azureUDCHandler(r *http.Request) (*http.Response, error) {
	var sentKeyInfo struct {
		Start  string `xml:"Start"`
		Expiry string `xml:"Expiry"`
	}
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
}

func staticAzureCfg(account, bucket string) Config {
	return Config{
		Provider: "azure",
		Endpoint: "core.windows.net:443",
		Bucket:   bucket,
		Credential: Credential{
			Type:             Static,
			AK:               account,
			SK:               azureSharedKey(),
			AzureAccountName: account,
		},
	}
}

func TestAzureClientSourceSAS(t *testing.T) {
	t.Run("HonorsExplicitSourceSASWithoutMinting", func(t *testing.T) {
		var udcCalls atomic.Int32
		svc := newAzureTestServiceClient(t, "srcacct", func(r *http.Request) (*http.Response, error) {
			udcCalls.Add(1)
			return azureUDCHandler(r)
		})
		cli := &azureClient{
			cfg: Config{
				Bucket:     "src-bucket",
				SourceSAS:  "  ?sv=2024-08-04&sig=explicit  ",
				Credential: Credential{Type: IAM, AzureAccountName: "srcacct"},
			},
			sasCli: svc,
		}

		token, err := cli.sourceSAS(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "sv=2024-08-04&sig=explicit", token)
		assert.Zero(t, udcCalls.Load())
	})

	t.Run("StaticSharedKeyUsesUTCIsContainerScopedCachedAndRefreshed", func(t *testing.T) {
		// 2026-11-25 16:00:00 +08:00 == 2026-11-25 08:00:00 UTC.
		cur := time.Date(2026, 11, 25, 16, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))
		cli := &azureClient{
			cfg: staticAzureCfg("srcacct", "src-bucket"),
			now: func() time.Time { return cur },
		}

		tok1, err := cli.sourceSAS(t.Context())
		require.NoError(t, err)
		q1, err := url.ParseQuery(tok1)
		require.NoError(t, err)
		assert.Equal(t, "c", q1.Get("sr"))
		assert.Contains(t, q1.Get("sp"), "r")
		assert.Equal(t, "2026-11-25T07:59:50Z", q1.Get("st"))
		assert.Equal(t, "2026-11-27T07:59:50Z", q1.Get("se"))

		// Advance 46 hours (still > 1h before expiry): cached token is reused.
		cur = cur.Add(46 * time.Hour)
		tok2, err := cli.sourceSAS(t.Context())
		require.NoError(t, err)
		assert.Equal(t, tok1, tok2)

		// Advance past refresh margin (47 hours total): token is re-signed.
		cur = cur.Add(1 * time.Hour)
		tok3, err := cli.sourceSAS(t.Context())
		require.NoError(t, err)
		assert.NotEqual(t, tok1, tok3)
		q3, err := url.ParseQuery(tok3)
		require.NoError(t, err)
		expiry3, err := time.Parse(sas.TimeFormat, q3.Get("se"))
		require.NoError(t, err)
		assert.True(t, expiry3.After(cur.UTC()))
	})

	t.Run("IAMUserDelegationDeduplicatesConcurrentCallsAndRefreshesBeforeExpiry", func(t *testing.T) {
		var udcCalls atomic.Int32
		cur := time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)
		var clockMu sync.Mutex

		svc := newAzureTestServiceClient(t, "srcacct", func(r *http.Request) (*http.Response, error) {
			udcCalls.Add(1)
			return azureUDCHandler(r)
		})
		cli := &azureClient{
			cfg: Config{
				Bucket:     "src-bucket",
				Credential: Credential{Type: IAM, AzureAccountName: "srcacct"},
			},
			sasCli: svc,
			now: func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return cur
			},
		}

		// 16 concurrent callers share one GetUserDelegationCredential RPC.
		const callers = 16
		tokens := make([]string, callers)
		var eg errgroup.Group
		for i := range callers {
			eg.Go(func() error {
				tok, err := cli.sourceSAS(t.Context())
				if err != nil {
					return err
				}
				tokens[i] = tok
				return nil
			})
		}
		require.NoError(t, eg.Wait())
		assert.EqualValues(t, 1, udcCalls.Load())
		for i := 1; i < callers; i++ {
			assert.Equal(t, tokens[0], tokens[i])
		}

		// Advance into the refresh window -> triggers one fresh UDC request.
		clockMu.Lock()
		cur = cur.Add(47 * time.Hour)
		clockMu.Unlock()

		refreshed, err := cli.sourceSAS(t.Context())
		require.NoError(t, err)
		assert.NotEqual(t, tokens[0], refreshed)
		assert.EqualValues(t, 2, udcCalls.Load())
	})

	t.Run("IAMFailureIsNotCachedAndNilServiceClientErrors", func(t *testing.T) {
		nilCli := &azureClient{
			cfg: Config{Bucket: "src-bucket", Credential: Credential{Type: IAM, AzureAccountName: "srcacct"}},
		}
		_, err := nilCli.sourceSAS(t.Context())
		require.ErrorContains(t, err, "service client is not initialized")

		var calls atomic.Int32
		svc := newAzureTestServiceClient(t, "srcacct", func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				return azureErrorResponse(r, http.StatusForbidden, bloberror.AuthorizationFailure, nil), nil
			}
			return azureUDCHandler(r)
		})
		cli := &azureClient{
			cfg:    Config{Bucket: "src-bucket", Credential: Credential{Type: IAM, AzureAccountName: "srcacct"}},
			sasCli: svc,
		}

		_, err = cli.sourceSAS(t.Context())
		require.Error(t, err)

		tok, err := cli.sourceSAS(t.Context())
		require.NoError(t, err)
		assert.NotEmpty(t, tok)
		assert.EqualValues(t, 2, calls.Load())
	})

	t.Run("UnsupportedCredentialTypeErrors", func(t *testing.T) {
		cli := &azureClient{
			cfg: Config{Bucket: "src-bucket", Credential: Credential{Type: Unknown}},
		}
		_, err := cli.sourceSAS(t.Context())
		require.ErrorContains(t, err, "unsupported credential type")
	})
}

func TestAzureCopier_SplitBlocks(t *testing.T) {
	t.Run("RejectsInvalidSizes", func(t *testing.T) {
		var cp azureCopier
		_, err := cp.splitBlocks(0)
		assert.Error(t, err)

		_, err = cp.splitBlocks(-1)
		assert.Error(t, err)

		_, err = cp.splitBlocks(_azureMaxObjectSize + 1)
		assert.Error(t, err)
	})

	t.Run("OneByteUsesSingleBlock", func(t *testing.T) {
		var cp azureCopier
		blocks, err := cp.splitBlocks(1)
		require.NoError(t, err)
		assert.Equal(t, []azureBlock{{Index: 0, Offset: 0, Size: 1}}, blocks)
	})

	t.Run("OddAndBoundarySizesBelowTwoBlocksSplitCleanly", func(t *testing.T) {
		tests := []struct {
			name string
			size int64
			want []azureBlock
		}{
			{
				name: "ThreeBytes",
				size: 3,
				want: []azureBlock{
					{Index: 0, Offset: 0, Size: 2},
					{Index: 1, Offset: 2, Size: 1},
				},
			},
			{
				name: "HundredMiBPlusOne",
				size: 100*_MiB + 1,
				want: []azureBlock{
					{Index: 0, Offset: 0, Size: 50*_MiB + 1},
					{Index: 1, Offset: 50*_MiB + 1, Size: 50 * _MiB},
				},
			},
			{
				name: "TwoDefaultMinusOne",
				size: 2*_azureDefaultCopyBlock - 1,
				want: []azureBlock{
					{Index: 0, Offset: 0, Size: _azureDefaultCopyBlock},
					{Index: 1, Offset: _azureDefaultCopyBlock, Size: _azureDefaultCopyBlock - 1},
				},
			},
			{
				name: "TwoDefaultPlusOne",
				size: 2*_azureDefaultCopyBlock + 1,
				want: []azureBlock{
					{Index: 0, Offset: 0, Size: _azureDefaultCopyBlock},
					{Index: 1, Offset: _azureDefaultCopyBlock, Size: _azureDefaultCopyBlock},
					{Index: 2, Offset: 2 * _azureDefaultCopyBlock, Size: 1},
				},
			},
		}

		var cp azureCopier
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				blocks, err := cp.splitBlocks(tt.size)
				require.NoError(t, err)
				assert.Equal(t, tt.want, blocks)
			})
		}
	})

	t.Run("SplitsLowThresholdAndLargeObjectsWithinAzureLimits", func(t *testing.T) {
		tests := []struct {
			name             string
			size             int64
			desiredBlockSize int64
			minExpected      int
		}{
			{"TwoBytes", 2, 0, 2},
			{"OneMiBNo5MiBFloor", 1 * _MiB, 0, 2},
			{"EightMiB", 8 * _MiB, 0, 2},
			{"TenMiB", 10 * _MiB, 0, 2},
			{"TwoHundredFiftySixMiB", 256 * _MiB, 0, 4},
			{"FiveHundredMiB", 500 * _MiB, 0, 8},
			{"TenGiB", 10 * _GiB, 0, 160},
			{"ThreeTiB", 3 * _TiB, 0, 49000},
			{"FourTiBScalesAbove64MiB", 4 * _TiB, 0, 45000},
			{"MaxObjectSize", _azureMaxObjectSize, 0, 50000},
			{"CustomBlockSize16MiB", 50 * _MiB, 16 * _MiB, 4},
			{"DesiredAboveMaxClampedTo4000MiB", 10 * _GiB, 10 * _GiB, 3},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				cp := &azureCopier{blockSize: tt.desiredBlockSize}
				blocks, err := cp.splitBlocks(tt.size)
				require.NoError(t, err)
				assert.GreaterOrEqual(t, len(blocks), tt.minExpected)
				assert.LessOrEqual(t, int64(len(blocks)), _azureMaxBlocks)

				var offset int64
				firstIDLen := len(azureBlockID(blocks[0].Index))
				for idx, b := range blocks {
					if b.Index != idx || b.Offset != offset || b.Size < _azureMinBlockSize || b.Size > _azureMaxBlockSize {
						assert.Equal(t, idx, b.Index)
						assert.Equal(t, offset, b.Offset)
						assert.GreaterOrEqual(t, b.Size, _azureMinBlockSize)
						assert.LessOrEqual(t, b.Size, _azureMaxBlockSize)
						break
					}
					offset += b.Size
				}
				assert.Equal(t, tt.size, offset)
				// Spot-check first and last block IDs have equal base64 length.
				lastID := azureBlockID(blocks[len(blocks)-1].Index)
				assert.Len(t, lastID, firstIDLen)
				decoded, err := base64.StdEncoding.DecodeString(lastID)
				require.NoError(t, err)
				assert.LessOrEqual(t, len(decoded), 64)
			})
		}
	})
}

func TestAzureCopier(t *testing.T) {
	t.Run("SinglePartCopyEscapesSourceSkipsDirPlaceholderAndAvoidsSpeculativeHead", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "?sv=2024-08-04&sig=tok"

		var headCount, copyCount atomic.Int32
		var gotCopySources []string
		var mu sync.Mutex
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				headCount.Add(1)
				return nil, errors.New("unexpected HEAD request")
			}
			copyCount.Add(1)
			mu.Lock()
			gotCopySources = append(gotCopySources, azureReqHeader(r, "x-ms-copy-source"))
			mu.Unlock()
			return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Request: r}, nil
		})

		// Low threshold (1 byte) still sends 0-byte and 1-byte non-dir objects via CopyFromURL.
		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 2, MultipartThreshold: 1})
		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{
			{Src: ObjectAttr{Key: "src/dir/", Length: 0}, DestKey: "dest/dir/"},
			{Src: ObjectAttr{Key: "empty.bin", Length: 0}, DestKey: "dest/empty.bin"},
			{Src: ObjectAttr{Key: "src key/with spaces?v=1#frag", Length: 1}, DestKey: "dest/escaped"},
		}, WithCopied(&copied))
		require.NoError(t, err)
		assert.Zero(t, headCount.Load())
		assert.EqualValues(t, 2, copyCount.Load())
		assert.ElementsMatch(t, []string{
			"https://srcacct.blob.core.windows.net/src-bucket/empty.bin?sv=2024-08-04&sig=tok",
			"https://srcacct.blob.core.windows.net/src-bucket/src%20key/with%20spaces%3Fv=1%23frag?sv=2024-08-04&sig=tok",
		}, gotCopySources)
		assert.EqualValues(t, 1, copied.Load())
	})

	t.Run("SinglePartPendingCopyOperationAbortsAndRetries", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

		var copyReqs, headReqs, abortReqs atomic.Int32
		var abortedCopyID string
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			switch {
			case r.Method == http.MethodHead:
				headReqs.Add(1)
				h := http.Header{}
				h.Set("x-ms-copy-id", "copy-123")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     h,
					Body:       http.NoBody,
					Request:    r,
				}, nil
			case r.Method == http.MethodPut && r.URL.Query().Get("comp") == "copy":
				abortReqs.Add(1)
				abortedCopyID = r.URL.Query().Get("copyid")
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Request: r}, nil
			case r.Method == http.MethodPut:
				if copyReqs.Add(1) == 1 {
					return azureErrorResponse(r, http.StatusConflict, bloberror.PendingCopyOperation, nil), nil
				}
				return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Request: r}, nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 1})
		var copied atomic.Int64
		require.NoError(t, cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src.bin", Length: 4096},
			DestKey: "dst.bin",
		}}, WithCopied(&copied)))
		assert.EqualValues(t, 2, copyReqs.Load())
		assert.EqualValues(t, 1, headReqs.Load())
		assert.EqualValues(t, 1, abortReqs.Load())
		assert.Equal(t, "copy-123", abortedCopyID)
		assert.EqualValues(t, 4096, copied.Load())
	})

	t.Run("SinglePartPendingCopyAbortFailureSurfacesBothErrors", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				return azureErrorResponse(r, http.StatusForbidden, bloberror.AuthorizationFailure, nil), nil
			}
			return azureErrorResponse(r, http.StatusConflict, bloberror.PendingCopyOperation, nil), nil
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 1})
		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src.bin", Length: 1024},
			DestKey: "dst.bin",
		}}, WithCopied(&copied))
		require.ErrorContains(t, err, "abort pending copy")
		assert.True(t, bloberror.HasCode(err, bloberror.PendingCopyOperation))
		assert.Zero(t, copied.Load())
	})

	t.Run("CopyPrefixListsSkipsDirPlaceholdersAndCopiesObjects", func(t *testing.T) {
		listXML := `<?xml version="1.0" encoding="utf-8"?>
<EnumerationResults ServiceEndpoint="https://srcacct.blob.core.windows.net/" ContainerName="src-bucket">
  <Prefix>src/</Prefix>
  <Blobs>
    <Blob><Name>src/dir/</Name><Properties><Content-Length>0</Content-Length></Properties></Blob>
    <Blob><Name>src/a.bin</Name><Properties><Content-Length>100</Content-Length></Properties></Blob>
    <Blob><Name>src/sub/b.bin</Name><Properties><Content-Length>200</Content-Length></Properties></Blob>
  </Blobs>
  <NextMarker />
</EnumerationResults>`

		srcCfg := staticAzureCfg("srcacct", "src-bucket")
		srcCfg.SourceSAS = "sv=2024-08-04&sig=tok"
		src := newAzureTestClient(t, srcCfg, func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/xml"}},
				Body:       io.NopCloser(strings.NewReader(listXML)),
				Request:    r,
			}, nil
		})

		var mu sync.Mutex
		var destPaths []string
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			destPaths = append(destPaths, r.URL.Path)
			mu.Unlock()
			return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Request: r}, nil
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 2})
		var copied atomic.Int64
		require.NoError(t, cp.CopyPrefix(t.Context(), "src/", "dest/", WithCopied(&copied)))
		assert.ElementsMatch(t, []string{"/dest-bucket/dest/a.bin", "/dest-bucket/dest/sub/b.bin"}, destPaths)
		assert.EqualValues(t, 300, copied.Load())
	})

	t.Run("CopyPrefixStopsInflightCopyOnListError", func(t *testing.T) {
		firstPageXML := `<?xml version="1.0" encoding="utf-8"?>
<EnumerationResults ServiceEndpoint="https://srcacct.blob.core.windows.net/" ContainerName="src-bucket">
  <Prefix>src/</Prefix>
  <Blobs>
    <Blob><Name>src/a.bin</Name><Properties><Content-Length>100</Content-Length></Properties></Blob>
  </Blobs>
  <NextMarker>marker-2</NextMarker>
</EnumerationResults>`

		started := make(chan struct{})
		released := make(chan struct{})
		var pages atomic.Int32
		srcCfg := staticAzureCfg("srcacct", "src-bucket")
		srcCfg.SourceSAS = "sv=2024-08-04&sig=tok"
		src := newAzureTestClient(t, srcCfg, func(r *http.Request) (*http.Response, error) {
			if pages.Add(1) == 1 {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/xml"}},
					Body:       io.NopCloser(strings.NewReader(firstPageXML)),
					Request:    r,
				}, nil
			}
			<-started
			return azureErrorResponse(r, http.StatusForbidden, bloberror.AuthorizationPermissionMismatch, nil), nil
		})
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			close(started)
			<-r.Context().Done()
			close(released)
			return nil, r.Context().Err()
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 2})
		err := cp.CopyPrefix(t.Context(), "src/", "dest/")
		require.Error(t, err)
		assert.True(t, bloberror.HasCode(err, bloberror.AuthorizationPermissionMismatch))
		<-released
	})

	t.Run("SinglePartMissingSourceErrorClassification", func(t *testing.T) {
		tests := []struct {
			name         string
			status       int
			code         bloberror.Code
			srcErrCode   string
			wantNotFound bool
		}{
			{"BlobNotFound", http.StatusNotFound, bloberror.BlobNotFound, "", true},
			{"CannotVerifyCopySource404", http.StatusNotFound, bloberror.CannotVerifyCopySource, "", true},
			{"CannotVerifyCopySource404BlobNotFound", http.StatusNotFound, bloberror.CannotVerifyCopySource, string(bloberror.BlobNotFound), true},
			{"CannotVerifyCopySource404ContainerNotFound", http.StatusNotFound, bloberror.CannotVerifyCopySource, string(bloberror.ContainerNotFound), false},
			{"CannotVerifyCopySource403BadSAS", http.StatusForbidden, bloberror.CannotVerifyCopySource, "", false},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
				src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

				var attempts atomic.Int32
				dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
					attempts.Add(1)
					var extra map[string]string
					if tt.srcErrCode != "" {
						extra = map[string]string{"x-ms-copy-source-error-code": tt.srcErrCode}
					}
					return azureErrorResponse(r, tt.status, tt.code, extra), nil
				})

				cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 2})
				var copied atomic.Int64
				err := cp.CopyObjects(t.Context(), []CopyAttr{{
					Src:     ObjectAttr{Key: "missing", Length: 128},
					DestKey: "dest-key",
				}}, WithCopied(&copied))
				require.Error(t, err)
				if tt.wantNotFound {
					assert.ErrorIs(t, err, ErrObjectNotFound)
				} else {
					assert.NotErrorIs(t, err, ErrObjectNotFound)
				}
				assert.EqualValues(t, 1, attempts.Load())
				assert.Zero(t, copied.Load())
			})
		}
	})

	t.Run("SinglePartRetriesTransientErrorViaSDK", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
			src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

			var attempts atomic.Int32
			dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
				if attempts.Add(1) < 3 {
					return azureErrorResponse(r, http.StatusServiceUnavailable, bloberror.ServerBusy, nil), nil
				}
				return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Request: r}, nil
			})

			cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 2})
			var copied atomic.Int64
			require.NoError(t, cp.CopyObjects(t.Context(), []CopyAttr{{
				Src:     ObjectAttr{Key: "src-key", Length: 512},
				DestKey: "dest-key",
			}}, WithCopied(&copied)))
			assert.EqualValues(t, 3, attempts.Load())
			assert.EqualValues(t, 512, copied.Load())
		})
	})

	t.Run("ThresholdBoundariesAnd256MiBSyncCopyCeiling", func(t *testing.T) {
		defaultCopier := newAzureCopier(&azureClient{cfg: staticAzureCfg("s", "sb")}, &azureClient{cfg: staticAzureCfg("d", "db")}, CopierOpt{})
		assert.False(t, defaultCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: _azureMaxSyncCopySize - 1}}))
		assert.True(t, defaultCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: _azureMaxSyncCopySize}}))

		lowCopier := newAzureCopier(&azureClient{cfg: staticAzureCfg("s", "sb")}, &azureClient{cfg: staticAzureCfg("d", "db")}, CopierOpt{MultipartThreshold: 8 * _MiB})
		assert.False(t, lowCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: 0}}))
		assert.False(t, lowCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: 1}}))
		assert.False(t, lowCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: 8*_MiB - 1}}))
		assert.True(t, lowCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: 8 * _MiB}}))

		highCopier := newAzureCopier(&azureClient{cfg: staticAzureCfg("s", "sb")}, &azureClient{cfg: staticAzureCfg("d", "db")}, CopierOpt{MultipartThreshold: 500 * _MiB})
		assert.False(t, highCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: 255 * _MiB}}))
		assert.True(t, highCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: _azureMaxSyncCopySize}}))
		assert.True(t, highCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: _azureMaxSyncCopySize + 1}}))
	})

	t.Run("BlockCopyTracksPerBlockProgressAndCommitsInOrder", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

		var mu sync.Mutex
		var ranges []string
		var committedIDs []string
		var copied atomic.Int64
		var sawMidProgress atomic.Bool

		// 16 MiB with 5 MiB block size -> 4 blocks: 5, 5, 5, 1 MiB.
		const totalSize = 16 * _MiB
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch q.Get("comp") {
			case "block":
				assert.Equal(t, "https://srcacct.blob.core.windows.net/src-bucket/src-key?sv=2024-08-04&sig=tok", azureReqHeader(r, "x-ms-copy-source"))
				mu.Lock()
				ranges = append(ranges, azureReqHeader(r, "x-ms-source-range"))
				mu.Unlock()
				if done := copied.Load(); done > 0 && done < totalSize {
					sawMidProgress.Store(true)
				}
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			case "blocklist":
				body, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				var req struct {
					Latest []string `xml:"Latest"`
				}
				require.NoError(t, xml.Unmarshal(body, &req))
				committedIDs = req.Latest
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 1, MultipartThreshold: 8 * _MiB})
		cp.blockSize = 5 * _MiB

		require.NoError(t, cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src-key", Length: totalSize},
			DestKey: "dest-key",
		}}, WithCopied(&copied)))
		assert.True(t, sawMidProgress.Load(), "block copy must report per-block progress before completion")
		assert.Equal(t, []string{
			azureBlockID(0),
			azureBlockID(1),
			azureBlockID(2),
			azureBlockID(3),
		}, committedIDs)
		assert.ElementsMatch(t, []string{
			fmt.Sprintf("bytes=0-%d", 5*_MiB-1),
			fmt.Sprintf("bytes=%d-%d", 5*_MiB, 10*_MiB-1),
			fmt.Sprintf("bytes=%d-%d", 10*_MiB, 15*_MiB-1),
			fmt.Sprintf("bytes=%d-%d", 15*_MiB, 16*_MiB-1),
		}, ranges)
		assert.EqualValues(t, totalSize, copied.Load())
	})

	t.Run("TwoLevelLimitingBoundsSingleLargeFileAndMultipleLargeFiles", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

		var inFlight, maxInFlight, arrived atomic.Int32
		fourInFlight := make(chan struct{})

		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			switch r.URL.Query().Get("comp") {
			case "block":
				cur := inFlight.Add(1)
				for prev := maxInFlight.Load(); cur > prev && !maxInFlight.CompareAndSwap(prev, cur); prev = maxInFlight.Load() {
				}
				defer inFlight.Add(-1)
				if arrived.Add(1) == 4 {
					close(fourInFlight)
				}
				<-fourInFlight
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			case "blocklist":
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		// 5 objects of 12 MiB (3 blocks each with 5 MiB block size) and Concurrency=4:
		// blocks across concurrent sessions must saturate ioSem=4 without exceeding 4.
		attrs := make([]CopyAttr, 5)
		for i := range attrs {
			key := fmt.Sprintf("obj-%d", i)
			attrs[i] = CopyAttr{Src: ObjectAttr{Key: key, Length: 12 * _MiB}, DestKey: key}
		}
		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 4, MultipartThreshold: 8 * _MiB})
		cp.blockSize = 5 * _MiB

		var copied atomic.Int64
		require.NoError(t, cp.CopyObjects(t.Context(), attrs, WithCopied(&copied)))
		assert.EqualValues(t, 4, maxInFlight.Load())
		assert.EqualValues(t, 60*_MiB, copied.Load())
	})

	t.Run("ConcurrencyOneMixedSmallAndLargeObjectsNoDeadlock", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

		var inFlight, maxInFlight atomic.Int32
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			cur := inFlight.Add(1)
			for prev := maxInFlight.Load(); cur > prev && !maxInFlight.CompareAndSwap(prev, cur); prev = maxInFlight.Load() {
			}
			defer inFlight.Add(-1)

			switch r.URL.Query().Get("comp") {
			case "block", "blocklist":
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			default:
				return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Request: r}, nil
			}
		})

		attrs := []CopyAttr{
			{Src: ObjectAttr{Key: "large-1", Length: 15 * _MiB}, DestKey: "large-1"},
			{Src: ObjectAttr{Key: "small-1", Length: 1 * _MiB}, DestKey: "small-1"},
			{Src: ObjectAttr{Key: "large-2", Length: 12 * _MiB}, DestKey: "large-2"},
			{Src: ObjectAttr{Key: "small-2", Length: 2 * _MiB}, DestKey: "small-2"},
		}
		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 1, MultipartThreshold: 8 * _MiB})
		cp.blockSize = 5 * _MiB

		var copied atomic.Int64
		require.NoError(t, cp.CopyObjects(t.Context(), attrs, WithCopied(&copied)))
		assert.EqualValues(t, 1, maxInFlight.Load(), "Concurrency=1 must serialize all Azure RPCs without deadlocking")
		assert.EqualValues(t, 30*_MiB, copied.Load())
	})

	t.Run("BlockCopyRetriesTransientErrorViaSDK", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
			src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

			var block0Reqs atomic.Int32
			block0ID := azureBlockID(0)
			dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
				q := r.URL.Query()
				switch q.Get("comp") {
				case "block":
					if q.Get("blockid") == block0ID && block0Reqs.Add(1) < 3 {
						return azureErrorResponse(r, http.StatusServiceUnavailable, bloberror.ServerBusy, nil), nil
					}
					return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
				case "blocklist":
					return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
				default:
					return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
			})

			cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 2, MultipartThreshold: 8 * _MiB})
			cp.blockSize = 5 * _MiB

			var copied atomic.Int64
			require.NoError(t, cp.CopyObjects(t.Context(), []CopyAttr{{
				Src:     ObjectAttr{Key: "src-key", Length: 12 * _MiB},
				DestKey: "dest-key",
			}}, WithCopied(&copied)))
			assert.EqualValues(t, 3, block0Reqs.Load())
			assert.EqualValues(t, 12*_MiB, copied.Load())
		})
	})

	t.Run("BlockCopyStageFailureRollsBackBytesAndWrapsNotFound", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

		var commitCount atomic.Int32
		block1ID := azureBlockID(1)
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch q.Get("comp") {
			case "block":
				if q.Get("blockid") == block1ID {
					return azureErrorResponse(r, http.StatusNotFound, bloberror.CannotVerifyCopySource, nil), nil
				}
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			case "blocklist":
				commitCount.Add(1)
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 1, MultipartThreshold: 8 * _MiB})
		cp.blockSize = 5 * _MiB

		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src-key", Length: 15 * _MiB},
			DestKey: "dest-key",
		}}, WithCopied(&copied))
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.Zero(t, commitCount.Load())
		assert.Zero(t, copied.Load())
	})

	t.Run("BlockCopyCommitFailureRollsBackBytes", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			switch r.URL.Query().Get("comp") {
			case "block":
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			case "blocklist":
				return azureErrorResponse(r, http.StatusForbidden, bloberror.AuthorizationPermissionMismatch, nil), nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 2, MultipartThreshold: 8 * _MiB})
		cp.blockSize = 5 * _MiB

		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src-key", Length: 12 * _MiB},
			DestKey: "dest-key",
		}}, WithCopied(&copied))
		require.Error(t, err)
		assert.Zero(t, copied.Load())
	})

	t.Run("BlockCopyCancelRollsBackBytesWithoutCommit", func(t *testing.T) {
		src := &azureClient{cfg: staticAzureCfg("srcacct", "src-bucket")}
		src.cfg.SourceSAS = "sv=2024-08-04&sig=tok"

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var commitCount atomic.Int32
		block0ID := azureBlockID(0)
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch q.Get("comp") {
			case "block":
				if q.Get("blockid") == block0ID {
					return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
				}
				cancel()
				return nil, r.Context().Err()
			case "blocklist":
				commitCount.Add(1)
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 1, MultipartThreshold: 8 * _MiB})
		cp.blockSize = 5 * _MiB

		var copied atomic.Int64
		err := cp.CopyObjects(ctx, []CopyAttr{{
			Src:     ObjectAttr{Key: "src-key", Length: 15 * _MiB},
			DestKey: "dest-key",
		}}, WithCopied(&copied))
		assert.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, commitCount.Load())
		assert.Zero(t, copied.Load())
	})

	t.Run("ReusesCachedIAMSourceSASAcrossMixedObjects", func(t *testing.T) {
		var udcCalls atomic.Int32
		svc := newAzureTestServiceClient(t, "srcacct", func(r *http.Request) (*http.Response, error) {
			udcCalls.Add(1)
			return azureUDCHandler(r)
		})
		src := &azureClient{
			cfg: Config{
				Provider:   "azure",
				Endpoint:   "core.windows.net:443",
				Bucket:     "src-bucket",
				Credential: Credential{Type: IAM, AzureAccountName: "srcacct"},
			},
			sasCli: svc,
		}
		dest := newAzureTestClient(t, staticAzureCfg("dstacct", "dest-bucket"), func(r *http.Request) (*http.Response, error) {
			switch r.URL.Query().Get("comp") {
			case "block", "blocklist":
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
			default:
				return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Request: r}, nil
			}
		})

		cp := newAzureCopier(src, dest, CopierOpt{Concurrency: 4, MultipartThreshold: 8 * _MiB})
		cp.blockSize = 5 * _MiB

		var copied atomic.Int64
		require.NoError(t, cp.CopyObjects(t.Context(), []CopyAttr{
			{Src: ObjectAttr{Key: "a.bin", Length: 1 * _MiB}, DestKey: "a.bin"},
			{Src: ObjectAttr{Key: "b.bin", Length: 2 * _MiB}, DestKey: "b.bin"},
			{Src: ObjectAttr{Key: "c.bin", Length: 12 * _MiB}, DestKey: "c.bin"},
			{Src: ObjectAttr{Key: "d.bin", Length: 15 * _MiB}, DestKey: "d.bin"},
		}, WithCopied(&copied)))
		assert.EqualValues(t, 1, udcCalls.Load(), "IAM UDC must be minted once and reused across all objects and blocks")
		assert.EqualValues(t, 30*_MiB, copied.Load())
	})
}
