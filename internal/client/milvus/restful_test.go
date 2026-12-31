package milvus

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/imroc/req/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cfg/param"
	"github.com/zilliztech/milvus-backup/internal/collref"
)

func TestRestfulAuth(t *testing.T) {
	got := restfulAuth("username", "password")
	assert.Equal(t, "username:password", got)

	got = restfulAuth("", "")
	assert.Equal(t, "", got)
}

func TestGetBulkInsertStateDiscardsPartialResponseOnRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		client := req.C().SetBaseURL("http://milvus.test")
		client.Transport.WrapRoundTripFunc(func(_ http.RoundTripper) req.HttpRoundTripFunc {
			return func(request *http.Request) (*http.Response, error) {
				calls++
				body := `{"code":0}`
				switch calls {
				case 1:
					// JSON can populate message before reporting a type error on another field.
					body = `{"message":"import job does not exist, jobID=42","code":"invalid"}`
				case 2:
					body = `{"code":2100}`
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(body)),
					Request:    request,
				}, nil
			}
		})

		cli := &RestfulClient{cli: client}
		resp, err := cli.GetBulkInsertState(t.Context(), "db", "42")
		require.NoError(t, err)
		assert.Equal(t, 3, calls)
		assert.Zero(t, resp.Code)
		assert.Empty(t, resp.Message)
		assert.NotErrorIs(t, ImportLookupError("42", resp.Code, resp.Message), ErrImportJobNotFound)
	})
}

func TestGetBulkInsertStateQueryRetries(t *testing.T) {
	for _, tc := range []struct {
		name              string
		first, next       string
		calls             int
		wantError, cancel bool
	}{
		{"TransientBusinessError", `{"code":1,"message":"temporarily unavailable"}`, `{"code":0,"data":{"state":"Completed"}}`, 2, false, false},
		{"RetryLimit", `{"code":1,"message":"temporarily unavailable"}`, `{"code":1,"message":"temporarily unavailable"}`, 10, true, false},
		{"TaskFailedIsNotQueryFailure", `{"code":0,"data":{"state":"Failed","reason":"s3 read failed"}}`, "", 1, false, false},
		{"MissingJobIsNotRetriedHere", `{"code":2100,"message":"import job does not exist, jobID=42"}`, "", 1, false, false},
		{"MissingJobInFailureReason", `{"code":0,"data":{"state":"Failed","reason":"import job does not exist, jobID=42"}}`, "", 1, false, false},
		{"InvalidEnvelope", `{}`, "", 1, true, false},
		{"CanceledQuery", `{"code":1}`, "", 1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var calls int
				client := req.C().SetBaseURL("http://milvus.test")
				client.Transport.WrapRoundTripFunc(func(_ http.RoundTripper) req.HttpRoundTripFunc {
					return func(request *http.Request) (*http.Response, error) {
						calls++
						body := tc.first
						if calls > 1 {
							body = tc.next
						}
						if tc.cancel {
							cancel()
						}
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
					}
				})
				cli := &RestfulClient{cli: client}
				resp, err := cli.GetBulkInsertState(ctx, "db", "42")
				if tc.wantError {
					assert.Error(t, err)
					assert.Nil(t, resp)
				} else {
					require.NoError(t, err)
					require.NotNil(t, resp)
					var expected GetProcessResp
					body := tc.first
					if tc.calls > 1 {
						body = tc.next
					}
					require.NoError(t, json.Unmarshal([]byte(body), &expected))
					assert.Equal(t, expected, *resp)
				}
				assert.Equal(t, tc.calls, calls)
				if tc.cancel {
					assert.ErrorIs(t, err, context.Canceled)
				}
			})
		})
	}
}

func TestRestfulClient_BulkInsertSendsCollRef(t *testing.T) {
	var got createImportReq
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v2/vectordb/jobs/import/create", r.URL.Path)
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"data":{"jobId":"job-1"}}`))
	}))
	defer srv.Close()

	cli := &RestfulClient{cli: req.C().SetBaseURL(srv.URL)}
	jobID, err := cli.BulkInsert(t.Context(), BulkInsertV2Input{
		CollRef:       collref.New("db1", "coll1"),
		PartitionName: "p1",
		Paths:         [][]string{{"a"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "job-1", jobID)
	assert.Equal(t, "db1", got.DbName)
	assert.Equal(t, "coll1", got.CollectionName)
	assert.Equal(t, "p1", got.PartitionName)
}

func TestBulkInsertV2InputOpts(t *testing.T) {
	t.Run("Defaults", func(t *testing.T) {
		opts := (&BulkInsertV2Input{}).opts()
		assert.NotContains(t, opts, "auto_commit")
		assert.NotContains(t, opts, "source_type")
		assert.NotContains(t, opts, "external_spec")
		assert.NotContains(t, opts, "partition_mapping")
	})

	// The snapshot source contract composes with manual commit: source_type
	// alongside backup and auto_commit=false, with the external spec and
	// partition mapping; the binlog-only knobs stay out.
	t.Run("SnapshotWithManualCommit", func(t *testing.T) {
		opts := (&BulkInsertV2Input{
			SourceType:       SourceTypeSnapshot,
			ExternalSpec:     `{"extfs":{"access_key_id":"ak"}}`,
			PartitionMapping: `{"p1":"p1"}`,
			ManualCommit:     true,
		}).opts()
		assert.Equal(t, "snapshot", opts["source_type"])
		assert.Equal(t, "true", opts["backup"])
		assert.Equal(t, "false", opts["auto_commit"])
		assert.Equal(t, `{"extfs":{"access_key_id":"ak"}}`, opts["external_spec"])
		assert.Equal(t, `{"p1":"p1"}`, opts["partition_mapping"])
		assert.NotContains(t, opts, "storage_version")
		assert.NotContains(t, opts, "l0_import")
		assert.NotContains(t, opts, "end_ts")
	})
}

// The create request carries the source credentials and the ezk in its options;
// the logged view masks both rather than writing them into the log.
func TestCreateImportReqRedacted(t *testing.T) {
	req := createImportReq{Options: map[string]string{
		"backup":            "true",
		"source_type":       "snapshot",
		"external_spec":     `{"extfs":{"access_key_id":"ak","access_key_value":"sk"}}`,
		"ezk":               "secret-key",
		"partition_mapping": `{"p1":"p1"}`,
	}}

	masked := req.redacted()
	assert.Equal(t, "****", masked.Options["external_spec"])
	assert.Equal(t, "****", masked.Options["ezk"])
	assert.Equal(t, "snapshot", masked.Options["source_type"])
	// the request that goes on the wire keeps the real values
	assert.Contains(t, req.Options["external_spec"], "ak")
	assert.Equal(t, "secret-key", req.Options["ezk"])
}

// TestPostImportJobAction drives CommitImport and AbortImport against a real
// HTTP server: both post the db and job id to their endpoint and take a
// non-zero code as a definitive refusal, not something to retry.
func TestPostImportJobAction(t *testing.T) {
	t.Run("CommitAndAbortPostJobToTheirEndpoint", func(t *testing.T) {
		var gotPath atomic.Value
		var gotBody atomic.Value
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotPath.Store(r.URL.Path)
			var body GetProgressReq
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			gotBody.Store(body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0}`))
		}))
		defer srv.Close()

		cli := &RestfulClient{cli: req.C().SetBaseURL(srv.URL)}

		require.NoError(t, cli.CommitImport(context.Background(), "db1", "job1"))
		assert.Equal(t, "/v2/vectordb/jobs/import/commit", gotPath.Load())
		assert.Equal(t, GetProgressReq{DBName: "db1", JobId: "job1"}, gotBody.Load())

		require.NoError(t, cli.AbortImport(context.Background(), "db1", "job1"))
		assert.Equal(t, "/v2/vectordb/jobs/import/abort", gotPath.Load())
		assert.Equal(t, GetProgressReq{DBName: "db1", JobId: "job1"}, gotBody.Load())
	})

	// A non-zero code is the server refusing this job (say, already aborted):
	// retrying cannot change the answer, so the call must fail at once.
	t.Run("NonZeroCodeFailsWithoutRetry", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":1,"message":"import job is not uncommitted"}`))
		}))
		defer srv.Close()

		cli := &RestfulClient{cli: req.C().SetBaseURL(srv.URL)}

		err := cli.CommitImport(context.Background(), "db1", "job1")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "import job is not uncommitted")
		assert.Equal(t, int32(1), calls.Load())
	})
}

type testPKIPaths struct {
	caCert     string
	serverCert tls.Certificate
	clientCert string
	clientKey  string
}

// serverIPs are added as IP SANs of the server certificate, so a test can reach
// the loopback listener by IP and fail on the CA check instead of the hostname check.
func generateTestPKI(t *testing.T, serverDNS string, serverIPs ...net.IP) testPKIPaths {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	caPath := filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600))

	signLeaf := func(serial int64, dns []string, ips []net.IP, usage x509.ExtKeyUsage) ([]byte, []byte) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: "leaf"},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{usage},
			DNSNames:     dns,
			IPAddresses:  ips,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		require.NoError(t, err)
		keyDER, err := x509.MarshalECPrivateKey(key)
		require.NoError(t, err)
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	}

	srvCertPEM, srvKeyPEM := signLeaf(2, []string{serverDNS}, serverIPs, x509.ExtKeyUsageServerAuth)
	srvTLS, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	require.NoError(t, err)

	cliCertPEM, cliKeyPEM := signLeaf(3, nil, nil, x509.ExtKeyUsageClientAuth)
	cliCertPath := filepath.Join(dir, "client.pem")
	cliKeyPath := filepath.Join(dir, "client-key.pem")
	require.NoError(t, os.WriteFile(cliCertPath, cliCertPEM, 0o600))
	require.NoError(t, os.WriteFile(cliKeyPath, cliKeyPEM, 0o600))

	return testPKIPaths{
		caCert:     caPath,
		serverCert: srvTLS,
		clientCert: cliCertPath,
		clientKey:  cliKeyPath,
	}
}

func newTestRestServer(t *testing.T, pki testPKIPaths, mutual bool, peerCount *atomic.Int32) *httptest.Server {
	t.Helper()

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS != nil && peerCount != nil {
			peerCount.Store(int32(len(r.TLS.PeerCertificates)))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"data":{"segmentInfos":[{"segmentID":1}]}}`))
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{pki.serverCert}}
	if mutual {
		caBytes, err := os.ReadFile(pki.caCert)
		require.NoError(t, err)
		pool := x509.NewCertPool()
		require.True(t, pool.AppendCertsFromPEM(caBytes))
		srv.TLS.ClientCAs = pool
		srv.TLS.ClientAuth = tls.RequireAndVerifyClientCert
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	return srv
}

// The REST client takes its TLS settings from milvus.rest, not from gRPC, so
// REST can sit behind a different proxy than gRPC, or behind https while gRPC
// stays in plaintext.
func TestNewRestfulTLS(t *testing.T) {
	pki := generateTestPKI(t, "milvus.internal")

	t.Run("ServerTLSWithPrivateCAAndServerName", func(t *testing.T) {
		srv := newTestRestServer(t, pki, false, nil)

		c := &cfg.MilvusConfig{
			Rest: cfg.MilvusRestConfig{
				Endpoint:   param.Value[string]{Val: srv.URL},
				CACertPath: param.Value[string]{Val: pki.caCert},
				ServerName: param.Value[string]{Val: "milvus.internal"},
			},
		}
		cli, err := NewRestful(c)
		require.NoError(t, err)
		assert.NoError(t, cli.CommitImport(t.Context(), "db1", "job1"))

		// Without ServerName, verification against the loopback IP fails because the cert SAN is milvus.internal.
		cNoSAN := &cfg.MilvusConfig{
			Rest: cfg.MilvusRestConfig{
				Endpoint:   param.Value[string]{Val: srv.URL},
				CACertPath: param.Value[string]{Val: pki.caCert},
			},
		}
		cliNoSAN, err := NewRestful(cNoSAN)
		require.NoError(t, err)
		_, err = cliNoSAN.GetSegmentInfo(t.Context(), "db1", 1, 1)
		var hostErr x509.HostnameError
		assert.ErrorAs(t, err, &hostErr)
	})

	t.Run("MutualTLSPresentsClientCert", func(t *testing.T) {
		var peerCount atomic.Int32
		srv := newTestRestServer(t, pki, true, &peerCount)

		c := &cfg.MilvusConfig{
			Rest: cfg.MilvusRestConfig{
				Endpoint:     param.Value[string]{Val: srv.URL},
				CACertPath:   param.Value[string]{Val: pki.caCert},
				ServerName:   param.Value[string]{Val: "milvus.internal"},
				MTLSCertPath: param.Value[string]{Val: pki.clientCert},
				MTLSKeyPath:  param.Value[string]{Val: pki.clientKey},
			},
		}
		cli, err := NewRestful(c)
		require.NoError(t, err)
		require.NoError(t, cli.CommitImport(t.Context(), "db1", "job1"))
		assert.Equal(t, int32(1), peerCount.Load())

		// Without a client certificate, mTLS handshake is rejected before the handler runs.
		peerCount.Store(-1)
		cServerOnly := &cfg.MilvusConfig{
			Rest: cfg.MilvusRestConfig{
				Endpoint:   param.Value[string]{Val: srv.URL},
				CACertPath: param.Value[string]{Val: pki.caCert},
				ServerName: param.Value[string]{Val: "milvus.internal"},
			},
		}
		cliServerOnly, err := NewRestful(cServerOnly)
		require.NoError(t, err)
		_, err = cliServerOnly.GetSegmentInfo(t.Context(), "db1", 1, 1)
		assert.Error(t, err)
		assert.Equal(t, int32(-1), peerCount.Load())
	})

	// REST behind https with gRPC in plaintext: the gRPC section says nothing
	// about the REST connection, and must not switch its TLS off or on.
	t.Run("HTTPSRestWithPlaintextGrpc", func(t *testing.T) {
		srv := newTestRestServer(t, pki, false, nil)

		c := &cfg.MilvusConfig{
			Grpc: cfg.MilvusGrpcConfig{
				TLSMode: param.Value[string]{Val: cfg.TLSDisabled},
			},
			Rest: cfg.MilvusRestConfig{
				Endpoint:   param.Value[string]{Val: srv.URL},
				CACertPath: param.Value[string]{Val: pki.caCert},
				ServerName: param.Value[string]{Val: "milvus.internal"},
			},
		}
		cli, err := NewRestful(c)
		require.NoError(t, err)
		assert.NoError(t, cli.CommitImport(t.Context(), "db1", "job1"))
	})

	// The gRPC TLS settings are not read here: they reach REST only through the
	// inheritance in the config package.
	t.Run("GrpcTLSSettingsAreNotRead", func(t *testing.T) {
		// The server certificate also covers 127.0.0.1, so the only failure left
		// is the unknown CA: REST did not pick up the gRPC CA bundle.
		pkiIP := generateTestPKI(t, "milvus.internal", net.ParseIP("127.0.0.1"))
		srv := newTestRestServer(t, pkiIP, false, nil)

		c := &cfg.MilvusConfig{
			Grpc: cfg.MilvusGrpcConfig{
				TLSMode:    param.Value[string]{Val: cfg.TLSServer},
				CACertPath: param.Value[string]{Val: pkiIP.caCert},
				ServerName: param.Value[string]{Val: "milvus.internal"},
			},
			Rest: cfg.MilvusRestConfig{
				Endpoint: param.Value[string]{Val: srv.URL},
			},
		}
		cli, err := NewRestful(c)
		require.NoError(t, err)
		_, err = cli.GetSegmentInfo(t.Context(), "db1", 1, 1)
		var certErr *tls.CertificateVerificationError
		assert.ErrorAs(t, err, &certErr)
	})

	t.Run("MutualTLSMissingKeyPairReturnsError", func(t *testing.T) {
		c := &cfg.MilvusConfig{
			Rest: cfg.MilvusRestConfig{
				Endpoint:     param.Value[string]{Val: "https://milvus.internal:19530"},
				CACertPath:   param.Value[string]{Val: pki.caCert},
				MTLSCertPath: param.Value[string]{Val: "/no/such/cert.pem"},
				MTLSKeyPath:  param.Value[string]{Val: "/no/such/key.pem"},
			},
		}
		_, err := NewRestful(c)
		assert.Error(t, err)
	})

	t.Run("InvalidCACertReturnsError", func(t *testing.T) {
		badCA := filepath.Join(t.TempDir(), "bad-ca.pem")
		require.NoError(t, os.WriteFile(badCA, []byte("not-a-valid-pem"), 0o600))

		c := &cfg.MilvusConfig{
			Rest: cfg.MilvusRestConfig{
				Endpoint:   param.Value[string]{Val: "https://milvus.internal:19530"},
				CACertPath: param.Value[string]{Val: badCA},
			},
		}
		_, err := NewRestful(c)
		assert.ErrorContains(t, err, "append ca certificates")
	})

	t.Run("PlaintextEndpointSkipsTLSConfig", func(t *testing.T) {
		c := &cfg.MilvusConfig{
			Rest: cfg.MilvusRestConfig{
				Endpoint:     param.Value[string]{Val: "http://127.0.0.1:19530"},
				CACertPath:   param.Value[string]{Val: "/no/such/ca.pem"},
				MTLSCertPath: param.Value[string]{Val: "/no/such/cert.pem"},
				MTLSKeyPath:  param.Value[string]{Val: "/no/such/key.pem"},
			},
		}
		cli, err := NewRestful(c)
		require.NoError(t, err)
		assert.NotNil(t, cli)
	})
}
