// Package spiffetls provides shared SPIFFE Workload API mTLS client setup and
// PEM CA bundle helpers for internal protocol7 packages.
package spiffetls

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"github.com/spiffe/go-spiffe/v2/workloadapi"
)

// MTLSConfig builds a TLS 1.3 mutual-TLS client config using svid and bundle,
// accepting only a server that presents serverID.
func MTLSConfig(svid x509svid.Source, bundle x509bundle.Source, serverID spiffeid.ID) *tls.Config {
	cfg := tlsconfig.MTLSClientConfig(svid, bundle, tlsconfig.AuthorizeID(serverID))
	cfg.MinVersion = tls.VersionTLS13
	return cfg
}

// NewSource opens a SPIFFE Workload API X.509 source and waits for the
// workload's first SVID. Empty socket uses SPIFFE_ENDPOINT_SOCKET.
func NewSource(ctx context.Context, socket string) (*workloadapi.X509Source, error) {
	var opts []workloadapi.X509SourceOption
	if socket != "" {
		opts = append(opts, workloadapi.WithClientOptions(workloadapi.WithAddr(socket)))
	}
	source, err := workloadapi.NewX509Source(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("get an SVID from the SPIFFE Workload API: %w", err)
	}
	return source, nil
}

// ClientConfig parses serverID, opens a SPIFFE Workload API X.509 source, and
// returns a TLS 1.3 mTLS client config authorizing only serverID along with a
// close function that releases the source. Empty socket uses
// SPIFFE_ENDPOINT_SOCKET.
func ClientConfig(ctx context.Context, socket, serverID string) (*tls.Config, func() error, error) {
	id, err := spiffeid.FromString(serverID)
	if err != nil {
		return nil, nil, fmt.Errorf("SPIFFE ID %q: %w", serverID, err)
	}
	source, err := NewSource(ctx, socket)
	if err != nil {
		return nil, nil, err
	}
	return MTLSConfig(source, source, id), source.Close, nil
}

// LoadCAPool returns the system root certificate pool, with certificates from
// caPath appended when caPath is non-empty.
func LoadCAPool(caPath string) (*x509.CertPool, error) {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if caPath != "" {
		pemData, err := os.ReadFile(caPath)
		if err != nil {
			return nil, err
		}
		if !roots.AppendCertsFromPEM(pemData) {
			return nil, fmt.Errorf("%s holds no certificate", caPath)
		}
	}
	return roots, nil
}

// TrustingTransport returns a cloned http.DefaultTransport that trusts caPath
// on top of the system roots and uses no proxy.
func TrustingTransport(caPath string) (*http.Transport, error) {
	roots, err := LoadCAPool(caPath)
	if err != nil {
		return nil, err
	}
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.Proxy = nil
	base.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	return base, nil
}
