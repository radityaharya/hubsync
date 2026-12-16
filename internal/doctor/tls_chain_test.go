package doctor

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// issued returns a CA-signed leaf (DER) and its issuer (DER).
func issued(t *testing.T) (leafDER, caDER []byte) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test root"},
		NotBefore: tlsNow.Add(-time.Hour), NotAfter: tlsNow.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
	}
	caDER, err = x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "hub"},
		NotBefore: tlsNow.Add(-time.Hour), NotAfter: tlsNow.Add(24 * time.Hour),
		DNSNames: []string{"hub"},
	}
	leafDER, err = x509.CreateCertificate(rand.Reader, leafTpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	return leafDER, caDER
}

func TestTLSDoctor_Chain(t *testing.T) {
	leafDER, caDER := issued(t)
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatal(err)
	}
	selfDER, _ := selfSigned(t, certSpec{})
	self, err := x509.ParseCertificate(selfDER)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	tests := []struct {
		name       string
		file       string
		leaf       *x509.Certificate
		wantStatus Status
		wantDetail string
	}{
		{name: "leaf only, issued by a CA", file: write("leaf.pem", certPEM(leafDER)), leaf: leaf, wantStatus: StatusOK, wantDetail: "holds only the leaf"},
		{name: "leaf plus issuer", file: write("full.pem", append(certPEM(leafDER), certPEM(caDER)...)), leaf: leaf, wantStatus: StatusOK, wantDetail: "2 certificates"},
		{name: "self-signed single certificate", file: write("self.pem", certPEM(selfDER)), leaf: self, wantStatus: StatusOK, wantDetail: "1 certificate"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := CheckTLSChain(tc.file, tc.leaf)
			if c.Name != "tls_chain" {
				t.Errorf("name = %q, want tls_chain", c.Name)
			}
			if c.Status != tc.wantStatus || !strings.Contains(c.Detail, tc.wantDetail) {
				t.Errorf("got %+v, want status %q detail containing %q", c, tc.wantStatus, tc.wantDetail)
			}
			oneLine(t, c)
			if tc.wantDetail == "holds only the leaf" && !strings.Contains(c.Fix, "append it after the leaf") {
				t.Errorf("fix %q must say to append the intermediate", c.Fix)
			}
		})
	}
}
