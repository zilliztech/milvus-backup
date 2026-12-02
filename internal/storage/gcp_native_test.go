package storage

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
	store := GCPNativeClient{client: client, cfg: Config{Bucket: "state"}}
	err = store.UploadObject(t.Context(), UploadObjectInput{Key: "task", Body: strings.NewReader("stain"), Size: 5})
	require.ErrorContains(t, err, "403")
}
