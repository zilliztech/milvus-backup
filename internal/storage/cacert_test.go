package storage

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestCA generates a self-signed CA certificate and returns its PEM
// encoding along with the parsed certificate and private key, so tests can
// sign further certificates with it.
func newTestCA(t *testing.T) ([]byte, *x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "backup-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	require.NoError(t, err)
	ca, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), ca, key
}

func writeTestCA(t *testing.T) string {
	t.Helper()

	caPEM, _, _ := newTestCA(t)
	path := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(path, caPEM, 0o600))

	return path
}

func TestTLSTransport(t *testing.T) {
	t.Run("MissingFile", func(t *testing.T) {
		_, err := tlsTransport(filepath.Join(t.TempDir(), "no-such-ca.pem"))
		assert.ErrorContains(t, err, "read ca cert")
	})

	t.Run("NotACertificate", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(path, []byte("not a pem"), 0o600))

		_, err := tlsTransport(path)
		assert.ErrorContains(t, err, "failed to append ca certificates")
	})

	t.Run("TrustsCertificatesSignedByTheCA", func(t *testing.T) {
		caPEM, ca, caKey := newTestCA(t)
		path := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(path, caPEM, 0o600))

		tr, err := tlsTransport(path)
		require.NoError(t, err)

		// minio's default transport enforces TLS 1.2, and the CA transport
		// must keep that floor rather than resetting the TLS config.
		assert.Equal(t, uint16(tls.VersionTLS12), tr.TLSClientConfig.MinVersion)

		leafDER, err := x509.CreateCertificate(rand.Reader,
			&x509.Certificate{
				SerialNumber: big.NewInt(2),
				Subject:      pkix.Name{CommonName: "backup-test-leaf"},
				NotBefore:    time.Now().Add(-time.Hour),
				NotAfter:     time.Now().Add(time.Hour),
				KeyUsage:     x509.KeyUsageDigitalSignature,
				ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			},
			ca, &caKey.PublicKey, caKey)
		require.NoError(t, err)
		leaf, err := x509.ParseCertificate(leafDER)
		require.NoError(t, err)

		_, err = leaf.Verify(x509.VerifyOptions{
			Roots:     tr.TLSClientConfig.RootCAs,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
		assert.NoError(t, err)
	})
}

func TestNewInternalMinioAppliesCACert(t *testing.T) {
	cfg := Config{
		Provider:   "minio",
		Endpoint:   "localhost:9000",
		UseSSL:     true,
		Bucket:     "test-bucket",
		CACertPath: writeTestCA(t),
		Credential: Credential{Type: Static, AK: "ak", SK: "sk"},
	}

	t.Run("SetsTheTransport", func(t *testing.T) {
		opts := &minio.Options{Secure: true, Creds: credentials.NewStaticV4("ak", "sk", "")}

		_, err := newInternalMinio(cfg, opts)
		require.NoError(t, err)
		assert.NotNil(t, opts.Transport)
	})

	t.Run("MissingFileFailsTheClient", func(t *testing.T) {
		bad := cfg
		bad.CACertPath = filepath.Join(t.TempDir(), "no-such-ca.pem")

		_, err := newInternalMinio(bad, &minio.Options{Secure: true, Creds: credentials.NewStaticV4("ak", "sk", "")})
		assert.ErrorContains(t, err, "read ca cert")
	})
}
