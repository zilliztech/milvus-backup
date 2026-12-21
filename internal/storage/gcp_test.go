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
