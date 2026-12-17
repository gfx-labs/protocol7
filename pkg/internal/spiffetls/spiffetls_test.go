package spiffetls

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
)

func writeTestCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadCAPoolAndTrustingTransport(t *testing.T) {
	if pool, err := LoadCAPool(""); err != nil || pool == nil {
		t.Fatalf("empty caPath: pool=%v err=%v", pool, err)
	}
	caPath := writeTestCA(t)
	tr, err := TrustingTransport(caPath)
	if err != nil {
		t.Fatalf("TrustingTransport: %v", err)
	}
	if tr.Proxy != nil {
		t.Error("expected Proxy to be nil")
	}
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 || tr.TLSClientConfig.RootCAs == nil {
		t.Errorf("unexpected TLSClientConfig: %+v", tr.TLSClientConfig)
	}

	if _, err := LoadCAPool(filepath.Join(t.TempDir(), "missing.pem")); err == nil {
		t.Error("expected error for missing CA file")
	}
	empty := filepath.Join(t.TempDir(), "empty.pem")
	if err := os.WriteFile(empty, []byte("not a cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCAPool(empty); err == nil {
		t.Error("expected error for non-PEM CA file")
	}
}

func TestClientConfigRejectsBadSPIFFEID(t *testing.T) {
	if _, _, err := ClientConfig(t.Context(), "", "not-a-spiffe-id"); err == nil {
		t.Error("expected error for invalid SPIFFE ID")
	}
}
