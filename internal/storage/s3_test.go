package storage

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/pem"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"golang.org/x/sync/semaphore"
)

func TestSplitIntoParts(t *testing.T) {
	t.Run("TotalSizeLEMinPartSize", func(t *testing.T) {
		_, err := splitIntoParts(1024)
		assert.Error(t, err)

		_, err = splitIntoParts(_minPartSize)
		assert.Error(t, err)
	})

	t.Run("TotalSizeGTMinPartSize", func(t *testing.T) {
		tests := []struct {
			name string
			size int64
		}{
			{"MinPlusOne", _minPartSize + 1},
			{"OneGiB", 1 * _GiB},
			{"TenGiB", 10 * _GiB},
			{"HundredGiB", 100 * _GiB},
			{"OneTiB", 1 * _TiB},
			{"MaxMinusOne", _maxMultiCopySize - 1},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				parts, err := splitIntoParts(tt.size)
				require.NoError(t, err)
				assert.LessOrEqual(t, int64(len(parts)), _maxParts)
				assert.Equal(t, tt.size, lo.SumBy(parts, func(p part) int64 { return p.Size }))
			})
		}
	})

	t.Run("TotalSizeGTMaxPartSize", func(t *testing.T) {
		_, err := splitIntoParts(_maxMultiCopySize + 1)
		assert.Error(t, err)
	})
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func xmlResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/xml"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func headResponse() *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"ETag": []string{`"deadbeef"`}},
		Body:       http.NoBody,
	}
}

func staticS3Cfg(bucket string) Config {
	return Config{
		Provider: "s3",
		Endpoint: "example.com",
		UseSSL:   true,
		Region:   "us-east-1",
		Bucket:   bucket,
		Credential: Credential{
			Type: Static,
			AK:   "ak",
			SK:   "sk",
		},
	}
}

// newTestS3Client builds an s3Client whose requests run through the stub
// round tripper. The config must carry a region so no GetBucketLocation
// probe goes out; discovery has tests of its own.
func newTestS3Client(t *testing.T, cfg Config, tr roundTripperFunc) *s3Client {
	t.Helper()

	provider := staticS3CredProvider(cfg.Credential)
	cli, err := newS3ClientWithCreds(t.Context(), cfg, provider, !isVirtualHostEndpoint(cfg.Endpoint),
		func(o *s3.Options) { o.HTTPClient = &http.Client{Transport: tr} })
	require.NoError(t, err)

	return cli
}

func TestBucketExist(t *testing.T) {
	t.Run("StopsAfterFirstResult", func(t *testing.T) {
		var listReqCount atomic.Int32
		var firstReqPath string
		var firstReqMaxKeys string
		cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("list-type") != "2" {
				return nil, errors.New("unexpected request")
			}

			listReqCount.Add(1)
			firstReqPath = r.URL.Path
			firstReqMaxKeys = r.URL.Query().Get("max-keys")

			return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <Name>test-bucket</Name>
  <Prefix></Prefix>
  <MaxKeys>1</MaxKeys>
  <IsTruncated>true</IsTruncated>
  <Contents>
    <Key>first-object</Key>
    <Size>1</Size>
  </Contents>
  <NextContinuationToken>next-page</NextContinuationToken>
</ListBucketResult>`), nil
		})

		exists, err := cli.BucketExist(context.Background(), "")
		require.NoError(t, err)
		assert.True(t, exists)
		assert.EqualValues(t, 1, listReqCount.Load())
		assert.Equal(t, "/test-bucket", firstReqPath)
		assert.Equal(t, "1", firstReqMaxKeys)
	})

	t.Run("ReturnsFalseForNoSuchBucket", func(t *testing.T) {
		cli := newTestS3Client(t, staticS3Cfg("missing-bucket"), func(r *http.Request) (*http.Response, error) {
			return xmlResponse(http.StatusNotFound, `<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>NoSuchBucket</Code>
  <Message>The specified bucket does not exist</Message>
  <BucketName>missing-bucket</BucketName>
  <Resource>/missing-bucket/</Resource>
  <RequestId>req</RequestId>
  <HostId>host</HostId>
</Error>`), nil
		})

		exists, err := cli.BucketExist(context.Background(), "")
		require.NoError(t, err)
		assert.False(t, exists)
	})
}

// TestObjectIterEarlyStopFetchesNoSecondPage verifies that leaving the range
// before the listing is exhausted stops fetching. The iteration is
// synchronous — each page is pulled only when the previous one is consumed —
// so an early break has no background goroutine to leak (the goleak check
// below pins that property of the SDK path too); what must hold is that the
// broken range never issues the follow-up page request.
func TestObjectIterEarlyStopFetchesNoSecondPage(t *testing.T) {
	defer goleak.VerifyNone(t)

	var listReqCount atomic.Int32
	cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(r *http.Request) (*http.Response, error) {
		listReqCount.Add(1)

		// A truncated listing: pulling page two is the only way to fetch it.
		return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <Name>test-bucket</Name>
  <Prefix></Prefix>
  <IsTruncated>true</IsTruncated>
  <Contents>
    <Key>first-object</Key>
    <Size>1</Size>
  </Contents>
  <NextContinuationToken>next-page</NextContinuationToken>
</ListBucketResult>`), nil
	})

	var yielded bool
	for attr, err := range cli.NewObjectIter(context.Background(), "prefix/", true) {
		require.NoError(t, err)
		assert.Equal(t, "first-object", attr.Key)
		yielded = true
		break
	}
	assert.True(t, yielded)
	assert.EqualValues(t, 1, listReqCount.Load(), "the broken range must not fetch page two")
}

// TestObjectIterYieldsCommonPrefixes pins the non-recursive shape: the
// delimiter goes out on the request, and directory prefixes are yielded after
// the objects of each page — Exist counts a directory as existing, exactly
// like the minio client's listing did.
func TestObjectIterYieldsCommonPrefixes(t *testing.T) {
	var delimiter string
	cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(r *http.Request) (*http.Response, error) {
		delimiter = r.URL.Query().Get("delimiter")

		return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <Name>test-bucket</Name>
  <Prefix>backups/</Prefix>
  <Delimiter>/</Delimiter>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>backups/backup.meta</Key>
    <Size>10</Size>
  </Contents>
  <CommonPrefixes>
    <Prefix>backups/sub/</Prefix>
  </CommonPrefixes>
</ListBucketResult>`), nil
	})

	var attrs []ObjectAttr
	for attr, err := range cli.NewObjectIter(context.Background(), "backups/", false) {
		require.NoError(t, err)
		attrs = append(attrs, attr)
	}

	assert.Equal(t, "/", delimiter)
	require.Len(t, attrs, 2)
	assert.Equal(t, "backups/backup.meta", attrs[0].Key)
	assert.Equal(t, int64(10), attrs[0].Length)
	assert.Equal(t, "backups/sub/", attrs[1].Key)
}

// TestCopyObjectEmbeddedError simulates the documented S3 behavior where a
// failed CopyObject still answers 200 OK but embeds an <Error> document in the
// body. The SDK decodes that body into an error for every S3 operation, and
// the copy layer must surface it so the retry kicks in instead of silently
// dropping the object.
func TestCopyObjectEmbeddedError(t *testing.T) {
	// The SDK's internal retries on the embedded error back off on a real
	// clock; run the bubble on a fake one.
	synctest.Test(t, func(t *testing.T) {
		src := &s3Client{cfg: Config{Bucket: "src-bucket"}}

		var copyReqCount atomic.Int32
		cli := newTestS3Client(t, staticS3Cfg("dest-bucket"), func(r *http.Request) (*http.Response, error) {
			copyReqCount.Add(1)
			// S3's documented "200 OK with an embedded error" response for a
			// CopyObject that failed midway.
			return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>InternalError</Code>
  <Message>We encountered an internal error. Please try again.</Message>
</Error>`), nil
		})

		err := cli.copyObject(context.Background(), src.cfg, CopyObjectInput{
			SrcCli:  src,
			SrcAttr: ObjectAttr{Key: "src-key", Length: 1},
			DestKey: "dest-key",
		})
		require.ErrorContains(t, err, "InternalError")
		assert.Greater(t, copyReqCount.Load(), int32(1), "embedded error must trigger SDK retries")
	})
}

// TestCopyObject pins the happy path: a copy that returns a well-formed
// CopyObjectResult succeeds, addressed by an escaped x-amz-copy-source.
func TestCopyObject(t *testing.T) {
	src := &s3Client{cfg: Config{Bucket: "src-bucket"}}

	var copySourceHeader string
	cli := newTestS3Client(t, staticS3Cfg("dest-bucket"), func(r *http.Request) (*http.Response, error) {
		copySourceHeader = r.Header.Get("x-amz-copy-source")

		return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<CopyObjectResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <LastModified>2026-09-14T01:00:00.000Z</LastModified>
  <ETag>"9dd7d2e2f0a63a6e6f8e8c0a2b3c4d5e"</ETag>
</CopyObjectResult>`), nil
	})

	err := cli.copyObject(context.Background(), src.cfg, CopyObjectInput{
		SrcCli:  src,
		SrcAttr: ObjectAttr{Key: "src key/with spaces", Length: 1},
		DestKey: "dest-key",
	})
	require.NoError(t, err)
	assert.Equal(t, "src-bucket/src%20key/with%20spaces", copySourceHeader)
}

const _multipartUploadID = "upload-id-1"

// TestMultiPartCopy pins the hand-written multipart copy against the stubbed
// S3 flow: create, one UploadPartCopy per split part, then a complete request.
func TestMultiPartCopy(t *testing.T) {
	src := &s3Client{cfg: Config{Bucket: "src-bucket"}}

	var mu sync.Mutex
	var ranges []string
	cli := newTestS3Client(t, staticS3Cfg("dest-bucket"), func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		switch {
		case q.Has("uploads"):
			return xmlResponse(http.StatusOK, fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>dest-bucket</Bucket>
  <Key>dest-key</Key>
  <UploadId>%s</UploadId>
</InitiateMultipartUploadResult>`, _multipartUploadID)), nil
		case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPost:
			return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Location>https://dest-bucket.example.com/dest-key</Location>
  <Bucket>dest-bucket</Bucket>
  <Key>dest-key</Key>
  <ETag>"done"</ETag>
</CompleteMultipartUploadResult>`), nil
		case q.Get("uploadId") == _multipartUploadID:
			mu.Lock()
			ranges = append(ranges, r.Header.Get("x-amz-copy-source-range"))
			mu.Unlock()
			return xmlResponse(http.StatusOK, fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<CopyPartResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <ETag>"etag-%s"</ETag>
</CopyPartResult>`, q.Get("partNumber"))), nil
		default:
			return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
	})

	// 11 MiB splits into a 10 MiB part and a 1 MiB part.
	err := cli.multiPartCopy(context.Background(), src.cfg, CopyObjectInput{
		SrcCli:  src,
		SrcAttr: ObjectAttr{Key: "src-key", Length: 11 * _MiB},
		DestKey: "dest-key",
	})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"bytes=0-10485759", "bytes=10485760-11534335"}, ranges)
}

// TestCopyPartMissingETagRetries absorbs the guard PR #1367 pinned on the
// minio path: a 200 answer whose body carries no ETag is a failure the SDK
// cannot decode, and copyPart must reject it so the retry loop reruns the
// part instead of completing the upload with an invalid part.
func TestCopyPartMissingETagRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &s3Client{cfg: Config{Bucket: "src-bucket"}}

		var partReqCount atomic.Int32
		var abortReqCount atomic.Int32
		cli := newTestS3Client(t, staticS3Cfg("dest-bucket"), func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("uploads"):
				return xmlResponse(http.StatusOK, fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>dest-bucket</Bucket>
  <Key>dest-key</Key>
  <UploadId>%s</UploadId>
</InitiateMultipartUploadResult>`, _multipartUploadID)), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPost:
				return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>dest-bucket</Bucket>
  <Key>dest-key</Key>
</CompleteMultipartUploadResult>`), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodDelete:
				abortReqCount.Add(1)
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPut:
				partReqCount.Add(1)
				// A well-formed 200 whose CopyPartResult carries no ETag —
				// the shape that used to slip through as a silently skipped
				// part (an <Error> body would be caught by the SDK itself).
				return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<CopyPartResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></CopyPartResult>`), nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		err := cli.multiPartCopy(context.Background(), src.cfg, CopyObjectInput{
			SrcCli:  src,
			SrcAttr: ObjectAttr{Key: "src-key", Length: 11 * _MiB},
			DestKey: "dest-key",
		})
		require.ErrorContains(t, err, "missing etag")
		assert.Greater(t, partReqCount.Load(), int32(2), "missing ETag must trigger part retries")
		assert.EqualValues(t, 1, abortReqCount.Load(), "failed multipart copy must abort the upload once")
	})
}

// TestDeleteObjectsNotImplemented pins the degrade contract: a backend
// answering 501 to the multi-object delete request gets the error wrapped
// with errBatchDeleteUnsupported, and the request is not retried.
func TestDeleteObjectsNotImplemented(t *testing.T) {
	var deleteReqCount atomic.Int32
	cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(r *http.Request) (*http.Response, error) {
		deleteReqCount.Add(1)
		return xmlResponse(http.StatusNotImplemented, `<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>NotImplemented</Code>
  <Message>This gateway does not support multi-object delete.</Message>
</Error>`), nil
	})

	err := cli.DeleteObjects(context.Background(), []string{"a/b/c", "a/b/d"})
	assert.ErrorIs(t, err, errBatchDeleteUnsupported)
	assert.EqualValues(t, 1, deleteReqCount.Load(), "NotImplemented must not be retried")
}

// TestDeleteObjectsPerKeyErrorsSurface pins that per-key failures inside a 200
// DeleteResult are joined into the returned error, with the key in the message,
// and are not misclassified as unsupported batch delete.
func TestDeleteObjectsPerKeyErrorsSurface(t *testing.T) {
	cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(r *http.Request) (*http.Response, error) {
		return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Error><Key>a/b/c</Key><Code>AccessDenied</Code><Message>no</Message></Error>
</DeleteResult>`), nil
	})

	err := cli.DeleteObjects(context.Background(), []string{"a/b/c"})
	require.ErrorContains(t, err, "a/b/c")
	assert.NotErrorIs(t, err, errBatchDeleteUnsupported)

	var ae smithy.APIError
	require.ErrorAs(t, err, &ae)
	assert.Equal(t, "AccessDenied", ae.ErrorCode())
}

// TestDeleteObjectsCarriesContentMD5 pins the happy batch path and the compat
// middleware: one batch is one DeleteObjects request carrying the classic
// Content-MD5 header (required by old MinIO releases) equal to the body MD5.
func TestDeleteObjectsCarriesContentMD5(t *testing.T) {
	var deleteReqCount atomic.Int32
	var md5Header string
	var body []byte
	cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(r *http.Request) (*http.Response, error) {
		if _, ok := r.URL.Query()["delete"]; !ok {
			return nil, errors.New("unexpected request")
		}
		deleteReqCount.Add(1)
		md5Header = r.Header.Get("Content-MD5")
		body, _ = io.ReadAll(r.Body)
		_ = r.Body.Close()

		return xmlResponse(http.StatusOK, `<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Deleted><Key>a/b/c</Key></Deleted>
  <Deleted><Key>a/b/d</Key></Deleted>
</DeleteResult>`), nil
	})

	err := cli.DeleteObjects(context.Background(), []string{"a/b/c", "a/b/d"})
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleteReqCount.Load(), "one batch is one DeleteObjects request")

	require.NotEmpty(t, md5Header)
	sum := md5.Sum(body)
	assert.Equal(t, base64.StdEncoding.EncodeToString(sum[:]), md5Header)
}

// TestNewS3ClientDiscoversRegion pins the auto-discovery and fallback the minio
// client performed when config region is left empty.
func TestNewS3ClientDiscoversRegion(t *testing.T) {
	tests := []struct {
		name           string
		locationStatus int
		locationBody   string
		wantAuthRegion string
	}{
		{
			name:           "DiscoversFromGetBucketLocation",
			locationStatus: http.StatusOK,
			locationBody: `<?xml version="1.0" encoding="UTF-8"?>
<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">eu-west-2</LocationConstraint>`,
			wantAuthRegion: "/eu-west-2/",
		},
		{
			// A probe on a bucket that does not exist yet (NewBackupStorage
			// creates it after the client) falls back to us-east-1 signing.
			name:           "FallsBackOnMissingBucket",
			locationStatus: http.StatusNotFound,
			locationBody: `<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>NoSuchBucket</Code>
  <Message>The specified bucket does not exist</Message>
</Error>`,
			wantAuthRegion: "/us-east-1/",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var authHeader atomic.Pointer[string]
			probeDone := false
			provider := staticS3CredProvider(staticS3Cfg("test-bucket").Credential)

			cfg := staticS3Cfg("test-bucket")
			cfg.Region = ""
			cli, err := newS3ClientWithCreds(t.Context(), cfg, provider, true,
				func(o *s3.Options) {
					o.HTTPClient = &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
						if r.URL.Query().Has("location") && !probeDone {
							probeDone = true
							return xmlResponse(tt.locationStatus, tt.locationBody), nil
						}

						authHeader.Store(new(r.Header.Get("Authorization")))
						return headResponse(), nil
					})}
				})
			require.NoError(t, err)
			assert.True(t, probeDone, "construction must probe GetBucketLocation once")

			_, err = cli.HeadObject(context.Background(), "key")
			require.NoError(t, err)
			assert.Contains(t, *authHeader.Load(), tt.wantAuthRegion)
		})
	}
}

// TestS3ClientPathStyle pins the bucket-resolution rule the minio client
// applied: only AWS and GCS endpoints resolve by virtual host, everything
// else by path.
func TestS3ClientPathStyle(t *testing.T) {
	t.Run("CustomEndpointUsesPath", func(t *testing.T) {
		var requestHost, requestPath string
		cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(r *http.Request) (*http.Response, error) {
			requestHost = r.URL.Host
			requestPath = r.URL.Path
			return headResponse(), nil
		})

		_, err := cli.HeadObject(context.Background(), "key")
		require.NoError(t, err)
		assert.Equal(t, "example.com", requestHost)
		assert.Equal(t, "/test-bucket/key", requestPath)
	})

	t.Run("AWSEndpointUsesVirtualHost", func(t *testing.T) {
		var requestHost, requestPath string
		cfg := staticS3Cfg("test-bucket")
		cfg.Endpoint = "s3.us-east-1.amazonaws.com"
		cli := newTestS3Client(t, cfg, func(r *http.Request) (*http.Response, error) {
			requestHost = r.URL.Host
			requestPath = r.URL.Path
			return headResponse(), nil
		})

		_, err := cli.HeadObject(context.Background(), "key")
		require.NoError(t, err)
		assert.Equal(t, "test-bucket.s3.us-east-1.amazonaws.com", requestHost)
		assert.Equal(t, "/key", requestPath)
	})
}

func TestIsVirtualHostEndpoint(t *testing.T) {
	assert.True(t, isVirtualHostEndpoint("s3.us-east-1.amazonaws.com"))
	assert.True(t, isVirtualHostEndpoint("s3.cn-north-1.amazonaws.com.cn"))
	assert.True(t, isVirtualHostEndpoint("storage.googleapis.com:443"))
	assert.False(t, isVirtualHostEndpoint("minio.example.com:9000"))
	assert.False(t, isVirtualHostEndpoint("localhost:9000"))
}

// TestS3ClientSelfSignedTLS drives a real TLS handshake against a server
// presenting a self-signed certificate: the configured CA must be what
// admits the connection, and its absence must fail with an x509 error without
// retrying.
func TestS3ClientSelfSignedTLS(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("location") {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`)
			return
		}
		w.Header().Set("ETag", `"deadbeef"`)
		w.WriteHeader(http.StatusOK)
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			attempts.Add(1)
		}
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caPath, certPEM, 0o600))

	endpoint := strings.TrimPrefix(srv.URL, "https://")

	newCfg := func() Config {
		cfg := staticS3Cfg("test-bucket")
		cfg.Endpoint = endpoint
		return cfg
	}

	t.Run("WithoutTheCA", func(t *testing.T) {
		provider := staticS3CredProvider(newCfg().Credential)

		cli, err := newS3ClientWithCreds(t.Context(), newCfg(), provider, true)
		require.NoError(t, err)

		attempts.Store(0)
		_, err = cli.HeadObject(context.Background(), "key")
		assert.ErrorContains(t, err, "x509")
		assert.EqualValues(t, 1, attempts.Load(), "certificate verification failure must not be retried")
	})

	t.Run("WithTheCA", func(t *testing.T) {
		trusted := newCfg()
		trusted.CACertPath = caPath

		provider := staticS3CredProvider(trusted.Credential)

		cli, err := newS3ClientWithCreds(t.Context(), trusted, provider, true)
		require.NoError(t, err)

		_, err = cli.HeadObject(context.Background(), "key")
		assert.NoError(t, err)
	})
}

func TestS3Retryer(t *testing.T) {
	t.Run("SustainedThrottleBurstDoesNotExhaustRetryQuota", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// 150 concurrent requests each retrying twice (300 retries * 5 = 1500 tokens)
			// far exceed the SDK's default 500-token fail-fast retry quota bucket.
			const workers = 150
			var perKey sync.Map

			cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(r *http.Request) (*http.Response, error) {
				v, _ := perKey.LoadOrStore(r.URL.Path, new(atomic.Int32))
				n := v.(*atomic.Int32).Add(1)
				if n <= 2 {
					return xmlResponse(http.StatusServiceUnavailable,
						`<Error><Code>SlowDown</Code><Message>Reduce your request rate.</Message></Error>`), nil
				}
				return headResponse(), nil
			})

			var wg sync.WaitGroup
			for i := range workers {
				wg.Go(func() {
					_, err := cli.HeadObject(t.Context(), fmt.Sprintf("key-%d", i))
					assert.NoError(t, err)
				})
			}
			wg.Wait()
		})
	})

	t.Run("RetriesHTTP429WithVendorErrorCode", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var attempts atomic.Int32
			cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(_ *http.Request) (*http.Response, error) {
				if attempts.Add(1) < 3 {
					return xmlResponse(http.StatusTooManyRequests,
						`<Error><Code>QpsLimitExceeded</Code><Message>Too many requests.</Message></Error>`), nil
				}
				return headResponse(), nil
			})

			_, err := cli.HeadObject(t.Context(), "key")
			require.NoError(t, err)
			assert.EqualValues(t, 3, attempts.Load())
		})
	})
}

func TestS3ClientObjectNotFound(t *testing.T) {
	t.Run("HeadObject", func(t *testing.T) {
		tests := []struct {
			name         string
			resp         *http.Response
			wantNotFound bool
		}{
			{
				name:         "MissingObject404",
				resp:         &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody},
				wantNotFound: true,
			},
			{
				name: "MissingBucketHeader404",
				resp: &http.Response{
					StatusCode: http.StatusNotFound,
					Header:     http.Header{"X-Minio-Error-Code": []string{"NoSuchBucket"}},
					Body:       http.NoBody,
				},
				wantNotFound: false,
			},
			{
				name:         "Forbidden403",
				resp:         &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: http.NoBody},
				wantNotFound: false,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(*http.Request) (*http.Response, error) {
					return tt.resp, nil
				})
				_, err := cli.HeadObject(t.Context(), "missing-key")
				require.Error(t, err)
				if tt.wantNotFound {
					assert.ErrorIs(t, err, ErrObjectNotFound)
				} else {
					assert.NotErrorIs(t, err, ErrObjectNotFound)
				}
			})
		}
	})

	t.Run("GetObject", func(t *testing.T) {
		tests := []struct {
			name         string
			status       int
			code         string
			wantNotFound bool
		}{
			{"NoSuchKey", http.StatusNotFound, "NoSuchKey", true},
			{"NoSuchBucket", http.StatusNotFound, "NoSuchBucket", false},
			{"AccessDenied", http.StatusForbidden, "AccessDenied", false},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(*http.Request) (*http.Response, error) {
					return xmlResponse(tt.status, fmt.Sprintf(`<Error><Code>%s</Code><Message>msg</Message></Error>`, tt.code)), nil
				})
				_, err := cli.GetObject(t.Context(), "key")
				require.Error(t, err)
				if tt.wantNotFound {
					assert.ErrorIs(t, err, ErrObjectNotFound)
				} else {
					assert.NotErrorIs(t, err, ErrObjectNotFound)
				}
			})
		}
	})

	t.Run("DeleteObject", func(t *testing.T) {
		t.Run("Idempotent204ReturnsNil", func(t *testing.T) {
			cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusNoContent, Header: http.Header{}, Body: http.NoBody}, nil
			})
			assert.NoError(t, cli.DeleteObject(t.Context(), "key"))
		})

		for _, tt := range []struct {
			name         string
			status       int
			code         string
			wantNotFound bool
		}{
			{"NoSuchKey", http.StatusNotFound, "NoSuchKey", true},
			{"NoSuchBucket", http.StatusNotFound, "NoSuchBucket", false},
			{"AccessDenied", http.StatusForbidden, "AccessDenied", false},
		} {
			t.Run(tt.name, func(t *testing.T) {
				cli := newTestS3Client(t, staticS3Cfg("test-bucket"), func(*http.Request) (*http.Response, error) {
					return xmlResponse(tt.status, fmt.Sprintf(`<Error><Code>%s</Code><Message>msg</Message></Error>`, tt.code)), nil
				})
				err := cli.DeleteObject(t.Context(), "key")
				require.Error(t, err)
				if tt.wantNotFound {
					assert.ErrorIs(t, err, ErrObjectNotFound)
				} else {
					assert.NotErrorIs(t, err, ErrObjectNotFound)
				}
			})
		}
	})
}

func TestS3Copier_SplitParts(t *testing.T) {
	t.Run("RejectsInvalidSizes", func(t *testing.T) {
		var cp s3Copier
		_, err := cp.splitParts(0)
		assert.Error(t, err)

		_, err = cp.splitParts(-1)
		assert.Error(t, err)

		_, err = cp.splitParts(_s3MaxObjectSize + 1)
		assert.Error(t, err)
	})

	t.Run("SmallSizeUsesSinglePart", func(t *testing.T) {
		var cp s3Copier
		for _, size := range []int64{1, 1024, _s3MinPartSize} {
			parts, err := cp.splitParts(size)
			require.NoError(t, err)
			assert.Equal(t, []s3Part{{Number: 1, Offset: 0, Size: size}}, parts)
		}
	})

	t.Run("SplitsLowThresholdAndLargeObjectsWithinS3Limits", func(t *testing.T) {
		tests := []struct {
			name            string
			size            int64
			desiredPartSize int64
			minExpected     int
		}{
			{"MinPlusOne", _s3MinPartSize + 1, 0, 2},
			{"EightMiB", 8 * _MiB, 0, 2},
			{"TenMiB", 10 * _MiB, 0, 2},
			{"ElevenMiB", 11 * _MiB, 0, 2},
			{"SixtyFourMiB", 64 * _MiB, 0, 2},
			{"FiveHundredMiB", 500 * _MiB, 0, 8},
			{"TenGiB", 10 * _GiB, 0, 160},
			{"SixHundredFortyGiB", 640 * _GiB, 0, 9000},
			{"OneTiB", 1 * _TiB, 0, 9000},
			{"FiveTiB", _s3MaxObjectSize, 0, 9000},
			{"CustomPartSize16MiB", 50 * _MiB, 16 * _MiB, 4},
			{"DesiredBelowMinClampedTo5MiB", 20 * _MiB, 1 * _MiB, 4},
			{"DesiredAboveMaxClampedTo5GiB", 12 * _GiB, 10 * _GiB, 3},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				cp := &s3Copier{partSize: tt.desiredPartSize}
				parts, err := cp.splitParts(tt.size)
				require.NoError(t, err)
				assert.GreaterOrEqual(t, len(parts), tt.minExpected)
				assert.LessOrEqual(t, int64(len(parts)), _s3MaxParts)

				var offset int64
				for idx, p := range parts {
					assert.Equal(t, int32(idx+1), p.Number)
					assert.Equal(t, offset, p.Offset)
					assert.Positive(t, p.Size)
					assert.LessOrEqual(t, p.Size, _s3MaxPartSize)
					if idx < len(parts)-1 {
						assert.GreaterOrEqual(t, p.Size, _s3MinPartSize)
					}
					offset += p.Size
				}
				assert.Equal(t, tt.size, offset)
			})
		}
	})
}

func TestS3Copier_Execute(t *testing.T) {
	const copyResultXML = `<?xml version="1.0" encoding="UTF-8"?>
<CopyObjectResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <LastModified>2026-09-14T01:00:00.000Z</LastModified>
  <ETag>"9dd7d2e2f0a63a6e6f8e8c0a2b3c4d5e"</ETag>
</CopyObjectResult>`

	initMultipartXML := func(key, uploadID string) string {
		return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>dest-bucket</Bucket>
  <Key>%s</Key>
  <UploadId>%s</UploadId>
</InitiateMultipartUploadResult>`, key, uploadID)
	}

	completeMultipartXML := func(key string) string {
		return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Location>https://dest-bucket.example.com/%s</Location>
  <Bucket>dest-bucket</Bucket>
  <Key>%s</Key>
  <ETag>"done"</ETag>
</CompleteMultipartUploadResult>`, key, key)
	}

	copyPartXML := func(partNum string) string {
		return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<CopyPartResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <ETag>"etag-%s"</ETag>
</CopyPartResult>`, partNum)
	}

	t.Run("SinglePartCopyEscapesSourceSkipsDirPlaceholderAndTracksBytes", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		var copySourceHeader string
		var copyCount atomic.Int32
		dest := newTestS3Client(t, staticS3Cfg("dest-bucket"), func(r *http.Request) (*http.Response, error) {
			copyCount.Add(1)
			copySourceHeader = r.Header.Get("x-amz-copy-source")
			return xmlResponse(http.StatusOK, copyResultXML), nil
		})

		cp := newS3Copier(src, dest, staticCopyAttrs(
			CopyAttr{Src: ObjectAttr{Key: "src/dir/", Length: 0}, DestKey: "dest/dir/"},
			CopyAttr{Src: ObjectAttr{Key: "src key/with spaces", Length: 2048}, DestKey: "dest-key"},
		), semaphore.NewWeighted(2))

		require.NoError(t, cp.Execute(t.Context()))
		assert.EqualValues(t, 1, copyCount.Load())
		assert.Equal(t, "src-bucket/src%20key/with%20spaces", copySourceHeader)
		assert.EqualValues(t, 2048, cp.doneSize())

		// Re-running resets doneSize cleanly.
		require.NoError(t, cp.Execute(t.Context()))
		assert.EqualValues(t, 2048, cp.doneSize())
	})

	t.Run("SinglePartMissingSourceWrapsErrObjectNotFound", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		var attempts atomic.Int32
		dest := newTestS3Client(t, staticS3Cfg("dest-bucket"), func(*http.Request) (*http.Response, error) {
			attempts.Add(1)
			return xmlResponse(http.StatusNotFound, `<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`), nil
		})

		cp := newS3Copier(src, dest, staticCopyAttrs(CopyAttr{
			Src:     ObjectAttr{Key: "missing", Length: 128},
			DestKey: "dest-key",
		}), semaphore.NewWeighted(2))

		err := cp.Execute(t.Context())
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.EqualValues(t, 1, attempts.Load())
		assert.Zero(t, cp.doneSize())
	})

	t.Run("SinglePartRetriesEmbedded200Error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src := &s3Client{cfg: staticS3Cfg("src-bucket")}
			var attempts atomic.Int32
			dest := newTestS3Client(t, staticS3Cfg("dest-bucket"), func(*http.Request) (*http.Response, error) {
				if attempts.Add(1) < 3 {
					return xmlResponse(http.StatusOK, `<Error><Code>InternalError</Code><Message>retry me</Message></Error>`), nil
				}
				return xmlResponse(http.StatusOK, copyResultXML), nil
			})

			cp := newS3Copier(src, dest, staticCopyAttrs(CopyAttr{
				Src:     ObjectAttr{Key: "src-key", Length: 512},
				DestKey: "dest-key",
			}), semaphore.NewWeighted(2))

			require.NoError(t, cp.Execute(t.Context()))
			assert.EqualValues(t, 3, attempts.Load())
			assert.EqualValues(t, 512, cp.doneSize())
		})
	})

	t.Run("MultipartCopyTracksPerPartProgressAndCompletesInOrder", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		destCfg := staticS3Cfg("dest-bucket")
		destCfg.MultipartCopyThresholdMiB = 8 // below old 10 MiB ceiling

		var cp *s3Copier
		var mu sync.Mutex
		var ranges []string
		var completedOrder []int
		var sawMidProgress atomic.Bool

		// 16 MiB with 5 MiB part size -> 4 parts: 5, 5, 5, 1 MiB.
		const totalSize = 16 * _MiB
		dest := newTestS3Client(t, destCfg, func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("uploads"):
				return xmlResponse(http.StatusOK, initMultipartXML("dest-key", _multipartUploadID)), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPut:
				assert.Equal(t, "src-bucket/src-key", r.Header.Get("x-amz-copy-source"))
				mu.Lock()
				ranges = append(ranges, r.Header.Get("x-amz-copy-source-range"))
				mu.Unlock()
				if done := cp.doneSize(); done > 0 && done < totalSize {
					sawMidProgress.Store(true)
				}
				return xmlResponse(http.StatusOK, copyPartXML(q.Get("partNumber"))), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPost:
				body, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				var req struct {
					Parts []struct {
						PartNumber int    `xml:"PartNumber"`
						ETag       string `xml:"ETag"`
					} `xml:"Part"`
				}
				require.NoError(t, xml.Unmarshal(body, &req))
				for _, p := range req.Parts {
					completedOrder = append(completedOrder, p.PartNumber)
					assert.Equal(t, fmt.Sprintf(`"etag-%d"`, p.PartNumber), p.ETag)
				}
				return xmlResponse(http.StatusOK, completeMultipartXML("dest-key")), nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp = newS3Copier(src, dest, staticCopyAttrs(CopyAttr{
			Src:     ObjectAttr{Key: "src-key", Length: totalSize},
			DestKey: "dest-key",
		}), semaphore.NewWeighted(1)) // Sem=1 serializes parts so later parts observe earlier progress
		cp.partSize = _s3MinPartSize

		require.NoError(t, cp.Execute(t.Context()))
		assert.True(t, sawMidProgress.Load(), "multipart copy must report per-part progress before completion")
		assert.Equal(t, []int{1, 2, 3, 4}, completedOrder)
		assert.ElementsMatch(t, []string{
			fmt.Sprintf("bytes=0-%d", 5*_MiB-1),
			fmt.Sprintf("bytes=%d-%d", 5*_MiB, 10*_MiB-1),
			fmt.Sprintf("bytes=%d-%d", 10*_MiB, 15*_MiB-1),
			fmt.Sprintf("bytes=%d-%d", 15*_MiB, 16*_MiB-1),
		}, ranges)
		assert.EqualValues(t, totalSize, cp.doneSize())
	})

	t.Run("ThresholdBoundariesAnd5GiBSingleCopyCeiling", func(t *testing.T) {
		lowCfg := staticS3Cfg("dest-bucket")
		lowCfg.MultipartCopyThresholdMiB = 8
		lowCopier := newS3Copier(&s3Client{cfg: staticS3Cfg("src")}, &s3Client{cfg: lowCfg}, nil, nil)
		assert.False(t, lowCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: _s3MinPartSize}}))
		assert.True(t, lowCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: 8 * _MiB}}))

		highCfg := staticS3Cfg("dest-bucket")
		highCfg.MultipartCopyThresholdMiB = 10 * 1024 // 10 GiB > S3 5 GiB single-copy max
		highCopier := newS3Copier(&s3Client{cfg: staticS3Cfg("src")}, &s3Client{cfg: highCfg}, nil, nil)
		assert.False(t, highCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: 4 * _GiB}}))
		assert.True(t, highCopier.shouldMultipart(CopyAttr{Src: ObjectAttr{Length: _s3MaxSingleCopy + 1}}))
	})

	t.Run("MultipartCopyBoundsPartConcurrencyWithSem", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		destCfg := staticS3Cfg("dest-bucket")
		destCfg.MultipartCopyThresholdMiB = 8

		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		bothEntered := make(chan struct{})
		var arrived atomic.Int32

		dest := newTestS3Client(t, destCfg, func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("uploads"):
				return xmlResponse(http.StatusOK, initMultipartXML("dest-key", _multipartUploadID)), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPut:
				cur := inFlight.Add(1)
				for prev := maxInFlight.Load(); cur > prev && !maxInFlight.CompareAndSwap(prev, cur); prev = maxInFlight.Load() {
				}
				if arrived.Add(1) == 2 {
					close(bothEntered)
				}
				<-bothEntered
				inFlight.Add(-1)
				return xmlResponse(http.StatusOK, copyPartXML(q.Get("partNumber"))), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPost:
				return xmlResponse(http.StatusOK, completeMultipartXML("dest-key")), nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		// 30 MiB / 5 MiB = 6 parts with Sem=2: must run 2 parts concurrently and never exceed 2.
		cp := newS3Copier(src, dest, staticCopyAttrs(CopyAttr{
			Src:     ObjectAttr{Key: "src-key", Length: 30 * _MiB},
			DestKey: "dest-key",
		}), semaphore.NewWeighted(2))
		cp.partSize = _s3MinPartSize

		require.NoError(t, cp.Execute(t.Context()))
		assert.EqualValues(t, 2, maxInFlight.Load())
		assert.EqualValues(t, 30*_MiB, cp.doneSize())
	})

	t.Run("SemOneMixedSmallAndLargeObjectsNoDeadlock", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		destCfg := staticS3Cfg("dest-bucket")
		destCfg.MultipartCopyThresholdMiB = 8

		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		var uploadSeq atomic.Int32
		dest := newTestS3Client(t, destCfg, func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("uploads"):
				id := fmt.Sprintf("upload-%d", uploadSeq.Add(1))
				return xmlResponse(http.StatusOK, initMultipartXML(strings.TrimPrefix(r.URL.Path, "/dest-bucket/"), id)), nil
			case q.Has("uploadId") && r.Method == http.MethodPut:
				cur := inFlight.Add(1)
				for prev := maxInFlight.Load(); cur > prev && !maxInFlight.CompareAndSwap(prev, cur); prev = maxInFlight.Load() {
				}
				defer inFlight.Add(-1)
				return xmlResponse(http.StatusOK, copyPartXML(q.Get("partNumber"))), nil
			case q.Has("uploadId") && r.Method == http.MethodPost:
				return xmlResponse(http.StatusOK, completeMultipartXML(strings.TrimPrefix(r.URL.Path, "/dest-bucket/"))), nil
			default:
				cur := inFlight.Add(1)
				for prev := maxInFlight.Load(); cur > prev && !maxInFlight.CompareAndSwap(prev, cur); prev = maxInFlight.Load() {
				}
				defer inFlight.Add(-1)
				return xmlResponse(http.StatusOK, copyResultXML), nil
			}
		})

		attrs := []CopyAttr{
			{Src: ObjectAttr{Key: "large-1", Length: 15 * _MiB}, DestKey: "large-1"},
			{Src: ObjectAttr{Key: "small-1", Length: 1 * _MiB}, DestKey: "small-1"},
			{Src: ObjectAttr{Key: "large-2", Length: 12 * _MiB}, DestKey: "large-2"},
			{Src: ObjectAttr{Key: "small-2", Length: 2 * _MiB}, DestKey: "small-2"},
		}
		cp := newS3Copier(src, dest, staticCopyAttrs(attrs...), semaphore.NewWeighted(1))
		cp.partSize = _s3MinPartSize

		require.NoError(t, cp.Execute(t.Context()))
		assert.EqualValues(t, 1, maxInFlight.Load(), "Sem=1 must serialize all S3 RPCs without deadlocking")
		assert.EqualValues(t, 30*_MiB, cp.doneSize())
	})

	t.Run("PipelinesMultipleMultipartObjectsWithinSingleSem", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		destCfg := staticS3Cfg("dest-bucket")
		destCfg.MultipartCopyThresholdMiB = 8

		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		var uploadSeq atomic.Int32
		fourInFlight := make(chan struct{})
		var arrived atomic.Int32

		dest := newTestS3Client(t, destCfg, func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("uploads"):
				id := fmt.Sprintf("upload-%d", uploadSeq.Add(1))
				return xmlResponse(http.StatusOK, initMultipartXML(strings.TrimPrefix(r.URL.Path, "/dest-bucket/"), id)), nil
			case q.Has("uploadId") && r.Method == http.MethodPut:
				cur := inFlight.Add(1)
				for prev := maxInFlight.Load(); cur > prev && !maxInFlight.CompareAndSwap(prev, cur); prev = maxInFlight.Load() {
				}
				defer inFlight.Add(-1)
				if arrived.Add(1) == 4 {
					close(fourInFlight)
				}
				<-fourInFlight
				return xmlResponse(http.StatusOK, copyPartXML(q.Get("partNumber"))), nil
			case q.Has("uploadId") && r.Method == http.MethodPost:
				return xmlResponse(http.StatusOK, completeMultipartXML(strings.TrimPrefix(r.URL.Path, "/dest-bucket/"))), nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		// 5 objects of 12 MiB (3 parts each with 5 MiB part size) and Sem=4:
		// parts across objects must saturate Sem=4 without exceeding it.
		attrs := make([]CopyAttr, 5)
		for i := range attrs {
			key := fmt.Sprintf("obj-%d", i)
			attrs[i] = CopyAttr{Src: ObjectAttr{Key: key, Length: 12 * _MiB}, DestKey: key}
		}
		cp := newS3Copier(src, dest, staticCopyAttrs(attrs...), semaphore.NewWeighted(4))
		cp.partSize = _s3MinPartSize

		require.NoError(t, cp.Execute(t.Context()))
		assert.EqualValues(t, 4, maxInFlight.Load())
		assert.EqualValues(t, 60*_MiB, cp.doneSize())
	})

	t.Run("MultipartPartFailureRollsBackBytesAndAbortsUpload", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		destCfg := staticS3Cfg("dest-bucket")
		destCfg.MultipartCopyThresholdMiB = 8

		var abortCount atomic.Int32
		dest := newTestS3Client(t, destCfg, func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("uploads"):
				return xmlResponse(http.StatusOK, initMultipartXML("dest-key", _multipartUploadID)), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPut:
				if q.Get("partNumber") == "2" {
					return xmlResponse(http.StatusNotFound, `<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`), nil
				}
				return xmlResponse(http.StatusOK, copyPartXML(q.Get("partNumber"))), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodDelete:
				abortCount.Add(1)
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp := newS3Copier(src, dest, staticCopyAttrs(CopyAttr{
			Src:     ObjectAttr{Key: "src-key", Length: 15 * _MiB},
			DestKey: "dest-key",
		}), semaphore.NewWeighted(1))
		cp.partSize = _s3MinPartSize

		err := cp.Execute(t.Context())
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.EqualValues(t, 1, abortCount.Load())
		assert.Zero(t, cp.doneSize())
	})

	t.Run("MultipartEmbedded200ErrorRetriesViaSDK", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src := &s3Client{cfg: staticS3Cfg("src-bucket")}
			destCfg := staticS3Cfg("dest-bucket")
			destCfg.MultipartCopyThresholdMiB = 8

			var part1Reqs atomic.Int32
			dest := newTestS3Client(t, destCfg, func(r *http.Request) (*http.Response, error) {
				q := r.URL.Query()
				switch {
				case q.Has("uploads"):
					return xmlResponse(http.StatusOK, initMultipartXML("dest-key", _multipartUploadID)), nil
				case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPut:
					if q.Get("partNumber") == "1" && part1Reqs.Add(1) < 3 {
						return xmlResponse(http.StatusOK, `<Error><Code>InternalError</Code><Message>embedded 200 failure</Message></Error>`), nil
					}
					return xmlResponse(http.StatusOK, copyPartXML(q.Get("partNumber"))), nil
				case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPost:
					return xmlResponse(http.StatusOK, completeMultipartXML("dest-key")), nil
				default:
					return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
			})

			cp := newS3Copier(src, dest, staticCopyAttrs(CopyAttr{
				Src:     ObjectAttr{Key: "src-key", Length: 12 * _MiB},
				DestKey: "dest-key",
			}), semaphore.NewWeighted(2))
			cp.partSize = _s3MinPartSize

			require.NoError(t, cp.Execute(t.Context()))
			assert.EqualValues(t, 3, part1Reqs.Load())
			assert.EqualValues(t, 12*_MiB, cp.doneSize())
		})
	})

	t.Run("MultipartCompleteFailureRollsBackBytesAndAbortsUpload", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		destCfg := staticS3Cfg("dest-bucket")
		destCfg.MultipartCopyThresholdMiB = 8

		var abortReqs atomic.Int32
		dest := newTestS3Client(t, destCfg, func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("uploads"):
				return xmlResponse(http.StatusOK, initMultipartXML("dest-key", _multipartUploadID)), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPut:
				return xmlResponse(http.StatusOK, copyPartXML(q.Get("partNumber"))), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPost:
				return xmlResponse(http.StatusForbidden, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodDelete:
				abortReqs.Add(1)
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp := newS3Copier(src, dest, staticCopyAttrs(CopyAttr{
			Src:     ObjectAttr{Key: "src-key", Length: 12 * _MiB},
			DestKey: "dest-key",
		}), semaphore.NewWeighted(2))
		cp.partSize = _s3MinPartSize

		err := cp.Execute(t.Context())
		require.Error(t, err)
		assert.EqualValues(t, 1, abortReqs.Load())
		assert.Zero(t, cp.doneSize())
	})

	t.Run("MultipartCancelAbortsWithDetachedContextAndRollsBack", func(t *testing.T) {
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		destCfg := staticS3Cfg("dest-bucket")
		destCfg.MultipartCopyThresholdMiB = 8

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var abortReqs atomic.Int32
		var abortCtxAlive atomic.Bool
		dest := newTestS3Client(t, destCfg, func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			switch {
			case q.Has("uploads"):
				return xmlResponse(http.StatusOK, initMultipartXML("dest-key", _multipartUploadID)), nil
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodPut:
				partNum, _ := strconv.Atoi(q.Get("partNumber"))
				if partNum == 1 {
					return xmlResponse(http.StatusOK, copyPartXML("1")), nil
				}
				cancel()
				return nil, r.Context().Err()
			case q.Get("uploadId") == _multipartUploadID && r.Method == http.MethodDelete:
				abortReqs.Add(1)
				abortCtxAlive.Store(r.Context().Err() == nil)
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
			default:
				return nil, fmt.Errorf("unexpected request %s %s", r.Method, r.URL)
			}
		})

		cp := newS3Copier(src, dest, staticCopyAttrs(CopyAttr{
			Src:     ObjectAttr{Key: "src-key", Length: 15 * _MiB},
			DestKey: "dest-key",
		}), semaphore.NewWeighted(1))
		cp.partSize = _s3MinPartSize

		err := cp.Execute(ctx)
		assert.ErrorIs(t, err, context.Canceled)
		assert.EqualValues(t, 1, abortReqs.Load())
		assert.True(t, abortCtxAlive.Load(), "abort must use a context detached from caller cancellation")
		assert.Zero(t, cp.doneSize())
	})

	t.Run("CancelsInflightCopyOnIterError", func(t *testing.T) {
		iterErr := errors.New("list failed")
		src := &s3Client{cfg: staticS3Cfg("src-bucket")}
		started := make(chan struct{})
		released := make(chan struct{})
		dest := newTestS3Client(t, staticS3Cfg("dest-bucket"), func(r *http.Request) (*http.Response, error) {
			close(started)
			<-r.Context().Done()
			close(released)
			return nil, r.Context().Err()
		})

		attrs := func(yield func(CopyAttr, error) bool) {
			if !yield(CopyAttr{Src: ObjectAttr{Key: "a", Length: 100}, DestKey: "a"}, nil) {
				return
			}
			<-started
			yield(CopyAttr{}, iterErr)
		}
		cp := newS3Copier(src, dest, attrs, semaphore.NewWeighted(2))
		err := cp.Execute(t.Context())
		assert.ErrorIs(t, err, iterErr)
		select {
		case <-released:
		default:
			assert.Fail(t, "Execute returned without canceling in-flight copy")
		}
	})
}
