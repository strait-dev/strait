package worker

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// poolFor returns a root pool that trusts the certificate of an httptest TLS
// server.
func poolFor(srv *httptest.Server) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	return pool
}

// certSpec describes a throwaway self-signed server certificate.
type certSpec struct {
	notBefore time.Time
	notAfter  time.Time
	dns       string
	ip        net.IP
}

// newTLSServerWithCert starts a TLS server whose certificate follows spec. The
// certificate is its own root, so a client that trusts it (poolFor) still
// rejects it for the reason spec encodes: expired, or not for the name used.
func newTLSServerWithCert(t *testing.T, handler http.Handler, spec certSpec) *httptest.Server {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: "strait-test"},
		NotBefore:             spec.notBefore,
		NotAfter:              spec.notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	if spec.dns != "" {
		tmpl.DNSNames = []string{spec.dns}
	}
	if spec.ip != nil {
		tmpl.IPAddresses = []net.IP{spec.ip}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// tlsConfigMaxVersion returns a server config that offers nothing newer than
// version.
func tlsConfigMaxVersion(version uint16) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS10, MaxVersion: version} //nolint:gosec // the fixture serves an old TLS version on purpose
}
