package storage

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
)

// loadRootCAs returns a cert pool containing the system roots plus the PEM
// certificates in caCertPath. The file is read at client construction so a
// missing or malformed file fails loudly instead of surfacing as an opaque x509
// error on the first request.
func loadRootCAs(caCertPath string) (*x509.CertPool, error) {
	pool, err := x509.SystemCertPool()
	if err != nil {
		pool = x509.NewCertPool()
	}

	b, err := os.ReadFile(caCertPath)
	if err != nil {
		return nil, fmt.Errorf("storage: read ca cert %w", err)
	}
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("storage: failed to append ca certificates from %s", caCertPath)
	}

	return pool, nil
}

// tlsTransport returns a transport whose TLS configuration trusts the CA
// certificates in the file at caCertPath in addition to the system pool.
func tlsTransport(caCertPath string) (*http.Transport, error) {
	pool, err := loadRootCAs(caCertPath)
	if err != nil {
		return nil, err
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	if tr.TLSClientConfig == nil {
		tr.TLSClientConfig = &tls.Config{}
	}
	if tr.TLSClientConfig.MinVersion == 0 {
		tr.TLSClientConfig.MinVersion = tls.VersionTLS12
	}
	tr.TLSClientConfig.RootCAs = pool

	return tr, nil
}
