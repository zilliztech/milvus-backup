package storage

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

type stubTokenSource struct {
	calls  int
	tokens []*oauth2.Token
}

func (s *stubTokenSource) Token() (*oauth2.Token, error) {
	tk := s.tokens[s.calls]
	s.calls++
	return tk, nil
}

func TestGCPTransportRoundTrip(t *testing.T) {
	ts := &stubTokenSource{
		tokens: []*oauth2.Token{
			{AccessToken: "first-token", Expiry: time.Now().Add(time.Hour)},
			{AccessToken: "refreshed-token", Expiry: time.Now().Add(time.Hour)},
		},
	}

	var gotHeader http.Header
	tr := &gcpTransport{
		tokenSrc: ts,
		backend: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			gotHeader = r.Header.Clone()
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}),
	}

	send := func() {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, "https://storage.googleapis.com/bucket/key", nil)
		require.NoError(t, err)
		req.Header.Set("X-Amz-Copy-Source", "/src/key")
		req.Header.Set("Content-Type", "application/octet-stream")
		resp, err := tr.RoundTrip(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}

	// First request rewrites X-Amz-* headers to X-Goog-* and fetches a token.
	send()
	assert.Equal(t, 1, ts.calls)
	assert.Empty(t, gotHeader.Get("X-Amz-Copy-Source"))
	assert.Equal(t, "/src/key", gotHeader.Get("X-Goog-Copy-Source"))
	assert.Equal(t, "application/octet-stream", gotHeader.Get("Content-Type"))
	assert.Equal(t, "Bearer first-token", gotHeader.Get("Authorization"))

	// Second request reuses the cached valid token without hitting TokenSource.
	send()
	assert.Equal(t, 1, ts.calls)
	assert.Equal(t, "Bearer first-token", gotHeader.Get("Authorization"))

	// An expired cached token triggers a refresh.
	tr.currentToken.Store(&oauth2.Token{AccessToken: "stale", Expiry: time.Now().Add(-time.Minute)})
	send()
	assert.Equal(t, 2, ts.calls)
	assert.Equal(t, "Bearer refreshed-token", gotHeader.Get("Authorization"))
}

func newTestMinioGCPClient(t *testing.T, tr roundTripperFunc) Client {
	t.Helper()
	cli, err := newInternalMinio(
		Config{Provider: "gcp", Endpoint: "localhost:9000", Bucket: "test-bucket"},
		&minio.Options{
			Region:    "auto",
			Creds:     credentials.NewStaticV2("ak", "sk", ""),
			Transport: tr,
		},
	)
	require.NoError(t, err)
	return &gcpClient{Client: cli}
}

func TestMinioClientObjectNotFound(t *testing.T) {
	t.Run("HeadObject", func(t *testing.T) {
		cli := newTestMinioGCPClient(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
		})
		_, err := cli.HeadObject(t.Context(), "missing")
		assert.ErrorIs(t, err, ErrObjectNotFound)

		deniedCli := newTestMinioGCPClient(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{}, Body: http.NoBody}, nil
		})
		_, err = deniedCli.HeadObject(t.Context(), "denied")
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrObjectNotFound)
	})

	t.Run("GetObject", func(t *testing.T) {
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
				cli := newTestMinioGCPClient(t, func(*http.Request) (*http.Response, error) {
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
		t.Run("NoSuchKeyFailsFastWithErrObjectNotFound", func(t *testing.T) {
			var attempts atomic.Int32
			cli := newTestMinioGCPClient(t, func(*http.Request) (*http.Response, error) {
				attempts.Add(1)
				return xmlResponse(http.StatusNotFound, `<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`), nil
			})
			err := cli.DeleteObject(t.Context(), "missing")
			assert.ErrorIs(t, err, ErrObjectNotFound)
			assert.EqualValues(t, 1, attempts.Load())
		})

		t.Run("AccessDeniedIsNotErrObjectNotFound", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cli := newTestMinioGCPClient(t, func(*http.Request) (*http.Response, error) {
					return xmlResponse(http.StatusForbidden, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`), nil
				})
				err := cli.DeleteObject(t.Context(), "denied")
				require.Error(t, err)
				assert.NotErrorIs(t, err, ErrObjectNotFound)
			})
		})
	})
}

func TestUnwrapMinioClient(t *testing.T) {
	raw, err := newInternalMinio(
		Config{Provider: "gcp", Endpoint: "localhost:9000", Bucket: "bkt"},
		&minio.Options{Region: "auto", Creds: credentials.NewStaticV2("ak", "sk", "")},
	)
	require.NoError(t, err)

	got, ok := unwrapMinioClient(raw)
	assert.True(t, ok)
	assert.Same(t, raw, got)

	wrapped := &gcpClient{Client: raw}
	got, ok = unwrapMinioClient(wrapped)
	assert.True(t, ok)
	assert.Same(t, raw, got)

	var nilMinio *minioClient
	_, ok = unwrapMinioClient(nilMinio)
	assert.False(t, ok)

	var nilGCP *gcpClient
	_, ok = unwrapMinioClient(nilGCP)
	assert.False(t, ok)

	_, ok = unwrapMinioClient(&gcpClient{Client: &localClient{}})
	assert.False(t, ok)

	_, ok = unwrapMinioClient(&localClient{})
	assert.False(t, ok)
}

func TestMinioCopier_Copy(t *testing.T) {
	const copyResultXML = `<CopyObjectResult><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>"deadbeef"</ETag></CopyObjectResult>`

	newWrappedGCPClient := func(t *testing.T, bucket string, tr http.RoundTripper) Client {
		t.Helper()
		cli, err := newInternalMinio(
			Config{Provider: "gcp", Endpoint: "localhost:9000", Bucket: bucket},
			&minio.Options{
				Region:    "auto",
				Creds:     credentials.NewStaticV2("", "", ""),
				Transport: tr,
			},
		)
		require.NoError(t, err)
		return &gcpClient{Client: cli}
	}

	t.Run("CopiesAcrossGCPWrappedClientsAndTracksBytes", func(t *testing.T) {
		var gotMethod, gotPath, gotCopySource, gotAuth string
		destTransport := &gcpTransport{
			tokenSrc: &stubTokenSource{
				tokens: []*oauth2.Token{{AccessToken: "gcp-token", Expiry: time.Now().Add(time.Hour)}},
			},
			backend: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				gotMethod = r.Method
				gotPath = r.URL.Path
				gotCopySource = r.Header.Get("X-Goog-Copy-Source")
				gotAuth = r.Header.Get("Authorization")
				return xmlResponse(http.StatusOK, copyResultXML), nil
			}),
		}

		srcWrap := newWrappedGCPClient(t, "src-bucket", roundTripperFunc(func(*http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("unexpected request on src client")
		}))
		destWrap := newWrappedGCPClient(t, "dest-bucket", destTransport)

		src, ok := unwrapMinioClient(srcWrap)
		require.True(t, ok)
		dest, ok := unwrapMinioClient(destWrap)
		require.True(t, ok)

		cp := newMinioCopier(src, dest, 2)
		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src/file.bin", Length: 512},
			DestKey: "dest/file.bin",
		}}, WithCopied(&copied))
		require.NoError(t, err)
		assert.Equal(t, http.MethodPut, gotMethod)
		assert.Equal(t, "/dest-bucket/dest/file.bin", gotPath)
		assert.Contains(t, gotCopySource, "src-bucket/src/file.bin")
		assert.Equal(t, "Bearer gcp-token", gotAuth)
		assert.EqualValues(t, 512, copied.Load())
	})

	t.Run("CopyPrefixSkipsDirPlaceholderAndCopiesObjects", func(t *testing.T) {
		listXML := `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>src-bucket</Name>
  <Prefix>src/</Prefix>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>src/dir/</Key><Size>0</Size></Contents>
  <Contents><Key>src/obj.bin</Key><Size>128</Size></Contents>
</ListBucketResult>`
		var copiedKeys []string
		srcWrap := newWrappedGCPClient(t, "src-bucket", roundTripperFunc(func(*http.Request) (*http.Response, error) {
			return xmlResponse(http.StatusOK, listXML), nil
		}))
		destWrap := newWrappedGCPClient(t, "dest-bucket", roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			copiedKeys = append(copiedKeys, r.URL.Path)
			return xmlResponse(http.StatusOK, copyResultXML), nil
		}))

		src, ok := unwrapMinioClient(srcWrap)
		require.True(t, ok)
		dest, ok := unwrapMinioClient(destWrap)
		require.True(t, ok)

		var copied atomic.Int64
		require.NoError(t, newMinioCopier(src, dest, 1).CopyPrefix(t.Context(), "src/", "dest/", WithCopied(&copied)))
		assert.Equal(t, []string{"/dest-bucket/dest/obj.bin"}, copiedKeys)
		assert.EqualValues(t, 128, copied.Load())
	})

	t.Run("RetriesEmbedded200ErrorAndTransient503", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var attempts atomic.Int32
			tr := roundTripperFunc(func(*http.Request) (*http.Response, error) {
				switch attempts.Add(1) {
				case 1:
					return xmlResponse(http.StatusOK, `<Error><Code>InternalError</Code><Message>embedded 200 failure</Message></Error>`), nil
				case 2:
					return xmlResponse(http.StatusServiceUnavailable, `<Error><Code>SlowDown</Code><Message>slow down</Message></Error>`), nil
				default:
					return xmlResponse(http.StatusOK, copyResultXML), nil
				}
			})

			src, ok := unwrapMinioClient(newTestMinioGCPClient(t, tr))
			require.True(t, ok)
			dest, ok := unwrapMinioClient(newTestMinioGCPClient(t, tr))
			require.True(t, ok)

			cp := newMinioCopier(src, dest, 2)
			var copied atomic.Int64
			err := cp.CopyObjects(t.Context(), []CopyAttr{{
				Src:     ObjectAttr{Key: "src/key", Length: 256},
				DestKey: "dest/key",
			}}, WithCopied(&copied))
			require.NoError(t, err)
			assert.GreaterOrEqual(t, attempts.Load(), int32(3))
			assert.EqualValues(t, 256, copied.Load())
		})
	})

	t.Run("MissingSourceFailsFastWithErrObjectNotFound", func(t *testing.T) {
		var attempts atomic.Int32
		tr := roundTripperFunc(func(*http.Request) (*http.Response, error) {
			attempts.Add(1)
			return xmlResponse(http.StatusNotFound, `<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`), nil
		})

		src, ok := unwrapMinioClient(newTestMinioGCPClient(t, tr))
		require.True(t, ok)
		dest, ok := unwrapMinioClient(newTestMinioGCPClient(t, tr))
		require.True(t, ok)

		cp := newMinioCopier(src, dest, 2)
		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "missing", Length: 128},
			DestKey: "dest/key",
		}}, WithCopied(&copied))
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.EqualValues(t, 1, attempts.Load())
		assert.Zero(t, copied.Load())
	})
}
