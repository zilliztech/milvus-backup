package cloud

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type capturedRequest struct {
	method string
	path   string
	auth   string
	body   []byte
	err    error
}

func captureRequest(r *http.Request) *capturedRequest {
	body, err := io.ReadAll(r.Body)
	return &capturedRequest{
		method: r.Method,
		path:   r.URL.Path,
		auth:   r.Header.Get("Authorization"),
		body:   body,
		err:    err,
	}
}

func TestApplyVolume(t *testing.T) {
	t.Run("SendsBearerAuthAndParsesResponse", func(t *testing.T) {
		var got atomic.Pointer[capturedRequest]
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got.Store(captureRequest(r))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"code": 0,
				"data": {
					"bucketName": "stage-bucket",
					"cloud": "aws",
					"condition": {"maxContentLength": 1048576},
					"credentials": {
						"expireTime": "2027-01-15T09:00:00Z",
						"sessionToken": "sess-tok",
						"tmpAK": "tmp-ak",
						"tmpSK": "tmp-sk"
					},
					"endpoint": "s3.amazonaws.com",
					"region": "us-west-2",
					"uploadPath": "volumes/vol-1/task-1/",
					"volumeName": "vol-1"
				}
			}`))
		}))
		t.Cleanup(srv.Close)

		cli := NewClient(srv.URL, "api-key-123")
		resp, err := cli.ApplyVolume(t.Context(), "in01-cluster", "task-1")
		require.NoError(t, err)

		req := got.Load()
		require.NotNil(t, req)
		require.NoError(t, req.err)
		assert.Equal(t, http.MethodPost, req.method)
		assert.Equal(t, "/v2/volumes/apply", req.path)
		assert.Equal(t, "Bearer api-key-123", req.auth)
		assert.JSONEq(t, `{"clusterId":"in01-cluster","path":"task-1"}`, string(req.body))
		assert.Equal(t, &ApplyVolumeResp{
			BucketName: "stage-bucket",
			Cloud:      "aws",
			Condition:  Condition{MaxContentLength: 1048576},
			Credentials: Credentials{
				ExpireTime:   "2027-01-15T09:00:00Z",
				SessionToken: "sess-tok",
				TmpAK:        "tmp-ak",
				TmpSK:        "tmp-sk",
			},
			Endpoint:   "s3.amazonaws.com",
			Region:     "us-west-2",
			UploadPath: "volumes/vol-1/task-1/",
			VolumeName: "vol-1",
		}, resp)
	})

	t.Run("ReturnsErrorOnHTTPErrorStatus", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "gateway timeout", http.StatusGatewayTimeout)
		}))
		t.Cleanup(srv.Close)

		_, err := NewClient(srv.URL, "api-key").ApplyVolume(t.Context(), "in01-cluster", "task-1")
		require.Error(t, err)
		assert.ErrorContains(t, err, "cloud: apply volume")
		assert.ErrorContains(t, err, "http resp code is error")
	})

	t.Run("ReturnsErrorOnNonZeroInnerCodeWithoutLeakingData", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"code": 63273,
				"message": "external volume is read-only",
				"data": {
					"bucketName": "secret-bucket",
					"uploadPath": "secret/upload/path",
					"credentials": {
						"sessionToken": "secret-token",
						"tmpAK": "secret-ak",
						"tmpSK": "secret-sk"
					}
				}
			}`))
		}))
		t.Cleanup(srv.Close)

		_, err := NewClient(srv.URL, "api-key").ApplyVolume(t.Context(), "in01-cluster", "task-1")
		require.Error(t, err)
		assert.ErrorContains(t, err, "code=63273")
		assert.ErrorContains(t, err, "external volume is read-only")
		for _, secret := range []string{"secret-bucket", "secret/upload/path", "secret-token", "secret-ak", "secret-sk"} {
			assert.NotContains(t, err.Error(), secret)
		}
	})

	t.Run("ReturnsErrorOnTransportFailure", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		srv.Close()

		_, err := NewClient(srv.URL, "api-key").ApplyVolume(t.Context(), "in01-cluster", "task-1")
		require.Error(t, err)
		assert.ErrorContains(t, err, "cloud: send request failed")
	})
}

func TestMigrate(t *testing.T) {
	t.Run("TriggersRemoteMigrationAndReturnsJobID", func(t *testing.T) {
		var got atomic.Pointer[capturedRequest]
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got.Store(captureRequest(r))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code": 0, "data": {"jobId": "job-42"}}`))
		}))
		t.Cleanup(srv.Close)

		src := Source{StageName: "vol-1", DataPath: "task-1"}
		dest := Destination{ClusterID: "in01-cluster"}
		jobID, err := NewClient(srv.URL, "api-key-123").Migrate(t.Context(), src, dest)
		require.NoError(t, err)

		req := got.Load()
		require.NotNil(t, req)
		require.NoError(t, req.err)
		assert.Equal(t, http.MethodPost, req.method)
		assert.Equal(t, "/v2/migrations/startByRemote", req.path)
		assert.Equal(t, "Bearer api-key-123", req.auth)
		assert.JSONEq(t, `{"source":{"stageName":"vol-1","dataPath":"task-1"},"destination":{"clusterId":"in01-cluster"}}`, string(req.body))
		assert.Equal(t, "job-42", jobID)
	})

	t.Run("ReturnsErrorOnNonZeroInnerCode", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code": 1, "message": "permission denied"}`))
		}))
		t.Cleanup(srv.Close)

		_, err := NewClient(srv.URL, "api-key").Migrate(
			t.Context(),
			Source{StageName: "vol-1", DataPath: "task-1"},
			Destination{ClusterID: "in01-cluster"},
		)
		require.Error(t, err)
		assert.ErrorContains(t, err, "cloud: start migrate job")
		assert.ErrorContains(t, err, "code=1")
		assert.ErrorContains(t, err, "permission denied")
	})
}

func TestApplyVolumeRespString(t *testing.T) {
	t.Run("MasksAllSecretsByValueAndPointer", func(t *testing.T) {
		resp := ApplyVolumeResp{
			BucketName: "secret-bucket",
			Cloud:      "aws",
			Condition:  Condition{MaxContentLength: 100},
			Credentials: Credentials{
				ExpireTime:   "2027-01-15T09:00:00Z",
				SessionToken: "secret-token",
				TmpAK:        "secret-ak",
				TmpSK:        "secret-sk",
			},
			Endpoint:   "s3.amazonaws.com",
			Region:     "us-west-2",
			UploadPath: "secret/upload/path",
			VolumeName: "vol-1",
		}

		for _, rendered := range []string{fmt.Sprint(resp), fmt.Sprint(&resp)} {
			for _, secret := range []string{"secret-bucket", "secret/upload/path", "secret-token", "secret-ak", "secret-sk"} {
				assert.NotContains(t, rendered, secret)
			}
			assert.Contains(t, rendered, "bucketName: ****")
			assert.Contains(t, rendered, "sessionToken: ****")
			assert.Contains(t, rendered, "tmpAK: ****")
			assert.Contains(t, rendered, "tmpSK: ****")
			assert.Contains(t, rendered, "uploadPath: ****")
			assert.Contains(t, rendered, "volumeName: vol-1")
		}
	})

	t.Run("LeavesUnsetSecretsEmpty", func(t *testing.T) {
		creds := Credentials{ExpireTime: "2027-01-15T09:00:00Z"}
		assert.Equal(t, "expireTime: 2027-01-15T09:00:00Z, sessionToken: , tmpAK: , tmpSK: ", fmt.Sprint(creds))
	})
}
