//go:build integration

// Package tlscheck verifies hubsync TLS behaviour end to end: a real hub
// handler served over TLS (in-process and as a real `hubsync hub` process), the
// real agent HTTP client and agent loop, and certificates generated at test
// time with crypto/x509 (no certificate files live in the repository).
package tlscheck

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// authority is a CA (root or intermediate) that can issue certificates.
type authority struct {
	cert *x509.Certificate
	der  []byte
	key  crypto.Signer
	// chain is this authority's certificate followed by its issuers' certificates
	// below the root (an intermediate includes itself; a root is just itself).
	chain [][]byte
}

// leafSpec describes a server certificate. Zero values mean the default: a
// certificate valid from one hour ago for 24 hours with SANs localhost,
// 127.0.0.1 and ::1.
type leafSpec struct {
	cn        string
	dns       []string
	ips       []net.IP
	uris      []*url.URL
	client    bool // issue an mTLS client-auth certificate instead of server-auth
	noSAN     bool
	notBefore time.Time
	notAfter  time.Time
	rsa       bool
}

func (s leafSpec) withDefaults() leafSpec {
	if s.cn == "" {
		s.cn = "hub"
	}
	if !s.noSAN && s.dns == nil && s.ips == nil {
		s.dns = []string{"localhost"}
		s.ips = []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}
	}
	if s.notBefore.IsZero() {
		s.notBefore = time.Now().Add(-time.Hour)
	}
	if s.notAfter.IsZero() {
		s.notAfter = time.Now().Add(24 * time.Hour)
	}
	return s
}

func newKey(t testing.TB, useRSA bool) crypto.Signer {
	t.Helper()
	if useRSA {
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func serial(t testing.TB) *big.Int {
	t.Helper()
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func newRoot(t testing.TB, cn string) *authority {
	t.Helper()
	key := newKey(t, false)
	tpl := &x509.Certificate{
		SerialNumber:          serial(t),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &authority{cert: cert, der: der, key: key, chain: [][]byte{der}}
}

func (a *authority) newIntermediate(t testing.TB, cn string) *authority {
	t.Helper()
	key := newKey(t, false)
	tpl := &x509.Certificate{
		SerialNumber:          serial(t),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(180 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, a.cert, key.Public(), a.key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &authority{cert: cert, der: der, key: key, chain: append([][]byte{der}, a.chain[:len(a.chain)-1]...)}
}

// bundle is a server certificate chain (leaf first) and its private key.
type bundle struct {
	leaf   *x509.Certificate
	chain  [][]byte // leaf first, then the issuing intermediates (never the root)
	key    crypto.Signer
	serial *big.Int
}

func leafTemplate(t testing.TB, s leafSpec) *x509.Certificate {
	t.Helper()
	eku := x509.ExtKeyUsageServerAuth
	if s.client {
		eku = x509.ExtKeyUsageClientAuth
	}
	tpl := &x509.Certificate{
		SerialNumber: serial(t),
		Subject:      pkix.Name{CommonName: s.cn},
		NotBefore:    s.notBefore,
		NotAfter:     s.notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{eku},
		DNSNames:     s.dns,
		IPAddresses:  s.ips,
		URIs:         s.uris,
	}
	if s.rsa {
		tpl.KeyUsage |= x509.KeyUsageKeyEncipherment
	}
	return tpl
}

// issue signs a leaf with a. The bundle's chain contains the leaf and the
// intermediates between it and the root, so a server that serves the whole
// bundle sends everything except the root.
func (a *authority) issue(t testing.TB, s leafSpec) *bundle {
	t.Helper()
	s = s.withDefaults()
	key := newKey(t, s.rsa)
	tpl := leafTemplate(t, s)
	der, err := x509.CreateCertificate(rand.Reader, tpl, a.cert, key.Public(), a.key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	chain := [][]byte{der}
	if a.cert.Subject.CommonName != a.cert.Issuer.CommonName { // an intermediate
		chain = append(chain, a.chain...)
	}
	return &bundle{leaf: leaf, chain: chain, key: key, serial: tpl.SerialNumber}
}

// selfSigned makes a leaf that is its own issuer (what `openssl req -x509` makes).
func selfSigned(t testing.TB, s leafSpec) *bundle {
	t.Helper()
	s = s.withDefaults()
	key := newKey(t, s.rsa)
	tpl := leafTemplate(t, s)
	tpl.IsCA = true
	tpl.BasicConstraintsValid = true
	tpl.KeyUsage |= x509.KeyUsageCertSign
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &bundle{leaf: leaf, chain: [][]byte{der}, key: key, serial: tpl.SerialNumber}
}

// tlsCert returns the server tls.Certificate. withChain=false serves only the
// leaf (a hub whose tls_cert_file holds just the leaf).
func (b *bundle) tlsCert(withChain bool) tls.Certificate {
	c := tls.Certificate{PrivateKey: b.key, Leaf: b.leaf}
	if withChain {
		c.Certificate = b.chain
	} else {
		c.Certificate = b.chain[:1]
	}
	return c
}

func (b *bundle) certPEM(withChain bool) []byte {
	var out []byte
	n := 1
	if withChain {
		n = len(b.chain)
	}
	for _, der := range b.chain[:n] {
		out = append(out, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	return out
}

func (b *bundle) keyPEM(t testing.TB) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(b.key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func (a *authority) certPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.der})
}

func writeFile(t testing.TB, dir, name string, data []byte, mode os.FileMode) string {
	t.Helper()
	p := filepath.Join(dir, name)
	_ = os.Remove(p) // a previous 0400 file cannot be overwritten in place
	if err := os.WriteFile(p, data, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
	return p
}

// writeBundle writes tls.crt (0644) and tls.key (0600) into dir.
func writeBundle(t testing.TB, dir string, b *bundle, withChain bool) (certFile, keyFile string) {
	t.Helper()
	return writeFile(t, dir, "tls.crt", b.certPEM(withChain), 0o644), writeFile(t, dir, "tls.key", b.keyPEM(t), 0o600)
}

// serverConfig mirrors the hub's own TLS configuration (cmd/hubsync
// buildTLSConfig plus internal/hub tlsConfigFor; there the certificate comes
// from GetCertificate, here it is fixed): the given certificate and
// MinVersion TLS 1.2, everything else default.
func serverConfig(b *bundle, withChain bool) *tls.Config {
	return &tls.Config{Certificates: []tls.Certificate{b.tlsCert(withChain)}, MinVersion: tls.VersionTLS12}
}
