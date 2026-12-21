package storage

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	gcs "cloud.google.com/go/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

// TestIsStandardGCSEndpoint locks the behavior that drives whether
// newGCPNativeClient sets option.WithEndpoint: standard Google Cloud Storage
// hosts must be reported as standard (so WithEndpoint is skipped), while
// custom / emulator hosts must not be (so WithEndpoint is set). See the doc
// comment on isStandardGCSEndpoint for why a wrong answer here breaks client
// init with "multiple credential options provided".
func TestIsStandardGCSEndpoint(t *testing.T) {
	cases := []struct {
		name     string
		endpoint string
		want     bool
	}{
		// Standard GCS — WithEndpoint must be skipped.
		{"EmptyEndpoint", "", true},
		{"GCSHostWithPort", "storage.googleapis.com:443", true},
		{"GCSHostWithoutPort", "storage.googleapis.com", true},
		{"GCSVirtualHostedBucketHost", "mybucket.storage.googleapis.com:443", true},
		{"WWWGoogleapisHost", "www.googleapis.com:443", true},
		{"BareGoogleapisHost", "googleapis.com:443", true},
		{"PortOnlyNoHost", ":443", true},

		// Custom / emulator hosts — WithEndpoint must be set.
		{"LocalhostEmulator", "localhost:4443", false},
		{"FakeGCSServerEmulator", "fake-gcs-server:4443", false},
		{"LoopbackIPWithPort", "127.0.0.1:9000", false},
		{"CustomHostWithPort", "minio.example.com:9000", false},
		{"CustomHostWithoutPort", "localhost", false},
		{"IPv6EmulatorHost", "[::1]:4443", false},
		{"LookalikeDomainIsNotGCS", "storage.googleapis.com.evil.example:443", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isStandardGCSEndpoint(tc.endpoint),
				"endpoint %q", tc.endpoint)
		})
	}
}

func TestGCPNativeUploadReturnsCommitFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "access denied", http.StatusForbidden)
	}))
	defer server.Close()
	client, err := gcs.NewClient(t.Context(), option.WithEndpoint(server.URL), option.WithoutAuthentication())
	require.NoError(t, err)
	defer client.Close()
	store := gcpNativeClient{client: client, cfg: Config{Bucket: "state"}}
	err = store.UploadObject(t.Context(), UploadObjectInput{Key: "task", Body: strings.NewReader("stain"), Size: 5})
	require.ErrorContains(t, err, "403")
}

func TestGCPNativeObjectNotFound(t *testing.T) {
	newStubGCSClient := func(t *testing.T, tr roundTripperFunc) gcpNativeClient {
		t.Helper()
		client, err := gcs.NewClient(
			t.Context(),
			option.WithEndpoint("http://gcs.example/storage/v1/"),
			option.WithoutAuthentication(),
			option.WithHTTPClient(&http.Client{Transport: tr}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })
		return gcpNativeClient{client: client, cfg: Config{Bucket: "state"}}
	}

	jsonResp := func(status int, body string) *http.Response {
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}
	}

	t.Run("MissingObject404WrapsErrObjectNotFound", func(t *testing.T) {
		var deleteAttempts atomic.Int32
		store := newStubGCSClient(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodDelete {
				deleteAttempts.Add(1)
			}
			return jsonResp(http.StatusNotFound, `{"error":{"code":404,"message":"No such object"}}`), nil
		})

		_, err := store.HeadObject(t.Context(), "missing")
		assert.ErrorIs(t, err, ErrObjectNotFound)

		_, err = store.GetObject(t.Context(), "missing")
		assert.ErrorIs(t, err, ErrObjectNotFound)

		err = store.DeleteObject(t.Context(), "missing")
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.EqualValues(t, 1, deleteAttempts.Load())
	})

	t.Run("Forbidden403IsNotErrObjectNotFound", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newStubGCSClient(t, func(*http.Request) (*http.Response, error) {
				return jsonResp(http.StatusForbidden, `{"error":{"code":403,"message":"Forbidden"}}`), nil
			})

			_, err := store.HeadObject(t.Context(), "denied")
			require.Error(t, err)
			assert.NotErrorIs(t, err, ErrObjectNotFound)

			_, err = store.GetObject(t.Context(), "denied")
			require.Error(t, err)
			assert.NotErrorIs(t, err, ErrObjectNotFound)

			err = store.DeleteObject(t.Context(), "denied")
			require.Error(t, err)
			assert.NotErrorIs(t, err, ErrObjectNotFound)
		})
	})
}
