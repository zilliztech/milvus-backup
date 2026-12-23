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

func TestGCPNativeCopier(t *testing.T) {
	newStubPair := func(t *testing.T, tr roundTripperFunc) *gcpNativeCopier {
		t.Helper()
		client, err := gcs.NewClient(
			t.Context(),
			option.WithEndpoint("http://gcs.example/storage/v1/"),
			option.WithoutAuthentication(),
			option.WithHTTPClient(&http.Client{Transport: tr}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		src := &gcpNativeClient{client: client, cfg: Config{Bucket: "src-bkt"}}
		dest := &gcpNativeClient{client: client, cfg: Config{Bucket: "dest-bkt"}}
		return newGCPNativeCopier(src, dest, 2)
	}

	jsonResp := func(status int, body string) *http.Response {
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}
	}

	t.Run("MultiStepRewriteTracksIncrementalProgress", func(t *testing.T) {
		var calls atomic.Int32
		var copied atomic.Int64
		var midCopied int64

		cp := newStubPair(t, func(r *http.Request) (*http.Response, error) {
			assert.Equal(t, http.MethodPost, r.Method)
			assert.Contains(t, r.URL.EscapedPath(), "/b/src-bkt/o/src%2Fobj/rewriteTo/b/dest-bkt/o/dst%2Fobj")

			switch calls.Add(1) {
			case 1:
				assert.Empty(t, r.URL.Query().Get("rewriteToken"))
				return jsonResp(http.StatusOK, `{"kind":"storage#rewriteResponse","totalBytesRewritten":"400","objectSize":"1000","done":false,"rewriteToken":"tok-1"}`), nil
			case 2:
				assert.Equal(t, "tok-1", r.URL.Query().Get("rewriteToken"))
				midCopied = copied.Load()
				return jsonResp(http.StatusOK, `{"kind":"storage#rewriteResponse","totalBytesRewritten":"1000","objectSize":"1000","done":true,"resource":{"bucket":"dest-bkt","name":"dst/obj","size":"1000"}}`), nil
			default:
				return jsonResp(http.StatusInternalServerError, `{"error":{"code":500,"message":"unexpected call"}}`), nil
			}
		})

		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src/obj", Length: 1000},
			DestKey: "dst/obj",
		}}, WithCopied(&copied))
		require.NoError(t, err)
		assert.EqualValues(t, 2, calls.Load())
		assert.EqualValues(t, 400, midCopied)
		assert.EqualValues(t, 1000, copied.Load())
	})

	t.Run("SingleStepRewriteWithoutReportedBytesReconcilesLength", func(t *testing.T) {
		cp := newStubPair(t, func(*http.Request) (*http.Response, error) {
			return jsonResp(http.StatusOK, `{"kind":"storage#rewriteResponse","done":true,"resource":{"bucket":"dest-bkt","name":"dst/obj"}}`), nil
		})

		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src/obj", Length: 256},
			DestKey: "dst/obj",
		}}, WithCopied(&copied))
		require.NoError(t, err)
		assert.EqualValues(t, 256, copied.Load())
	})

	t.Run("CopyPrefixListsAndRewritesObjects", func(t *testing.T) {
		cp := newStubPair(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet {
				return jsonResp(http.StatusOK, `{"kind":"storage#objects","items":[{"name":"src/dir/","size":"0"},{"name":"src/file.bin","size":"300"}]}`), nil
			}
			assert.Contains(t, r.URL.EscapedPath(), "/b/src-bkt/o/src%2Ffile.bin/rewriteTo/b/dest-bkt/o/dst%2Ffile.bin")
			return jsonResp(http.StatusOK, `{"kind":"storage#rewriteResponse","done":true,"resource":{"bucket":"dest-bkt","name":"dst/file.bin"}}`), nil
		})

		var copied atomic.Int64
		require.NoError(t, cp.CopyPrefix(t.Context(), "src/", "dst/", WithCopied(&copied)))
		assert.EqualValues(t, 300, copied.Load())
	})

	t.Run("RetriesTransientStepFailureWithoutDoubleCounting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			cp := newStubPair(t, func(r *http.Request) (*http.Response, error) {
				switch calls.Add(1) {
				case 1:
					assert.Empty(t, r.URL.Query().Get("rewriteToken"))
					return jsonResp(http.StatusOK, `{"kind":"storage#rewriteResponse","totalBytesRewritten":"400","objectSize":"1000","done":false,"rewriteToken":"tok-1"}`), nil
				case 2:
					assert.Equal(t, "tok-1", r.URL.Query().Get("rewriteToken"))
					return jsonResp(http.StatusServiceUnavailable, `{"error":{"code":503,"message":"backend unavailable"}}`), nil
				case 3:
					assert.Equal(t, "tok-1", r.URL.Query().Get("rewriteToken"))
					return jsonResp(http.StatusOK, `{"kind":"storage#rewriteResponse","totalBytesRewritten":"1000","objectSize":"1000","done":true,"resource":{"bucket":"dest-bkt","name":"dst/obj","size":"1000"}}`), nil
				default:
					return jsonResp(http.StatusInternalServerError, `{"error":{"code":500,"message":"unexpected call"}}`), nil
				}
			})

			var copied atomic.Int64
			err := cp.CopyObjects(t.Context(), []CopyAttr{{
				Src:     ObjectAttr{Key: "src/obj", Length: 1000},
				DestKey: "dst/obj",
			}}, WithCopied(&copied))
			require.NoError(t, err)
			assert.EqualValues(t, 3, calls.Load())
			assert.EqualValues(t, 1000, copied.Load())
		})
	})

	t.Run("RollsBackProgressWhenLaterRewriteStepFails", func(t *testing.T) {
		var calls atomic.Int32
		cp := newStubPair(t, func(r *http.Request) (*http.Response, error) {
			switch calls.Add(1) {
			case 1:
				return jsonResp(http.StatusOK, `{"kind":"storage#rewriteResponse","totalBytesRewritten":"400","objectSize":"1000","done":false,"rewriteToken":"tok-1"}`), nil
			default:
				assert.Equal(t, "tok-1", r.URL.Query().Get("rewriteToken"))
				return jsonResp(http.StatusForbidden, `{"error":{"code":403,"message":"permission denied"}}`), nil
			}
		})

		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "src/obj", Length: 1000},
			DestKey: "dst/obj",
		}}, WithCopied(&copied))
		require.Error(t, err)
		assert.EqualValues(t, 2, calls.Load())
		assert.Zero(t, copied.Load())
	})

	t.Run("MissingSourceWrapsErrObjectNotFound", func(t *testing.T) {
		var calls atomic.Int32
		cp := newStubPair(t, func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			return jsonResp(http.StatusNotFound, `{"error":{"code":404,"message":"No such object"}}`), nil
		})

		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "missing", Length: 100},
			DestKey: "dst/obj",
		}}, WithCopied(&copied))
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.EqualValues(t, 1, calls.Load())
		assert.Zero(t, copied.Load())
	})
}
