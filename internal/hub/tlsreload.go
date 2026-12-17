package hub

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// CertReloader serves the hub's TLS certificate from an atomic pointer so it
// can be replaced while the process runs (D-037 item 5). New handshakes ask it
// for the certificate through GetCertificate; connections already established
// are not touched. A reload that fails (unreadable file, not PEM, key that does
// not belong to the certificate, torn write of the two files) is refused and
// the previous pair keeps serving.
type CertReloader struct {
	certFile, keyFile string
	logger            *slog.Logger
	cur               atomic.Pointer[tls.Certificate]
	reloadMu          sync.Mutex // one reload at a time
}

// NewCertReloader loads the pair once. The error is the raw load error: the
// caller decides the wording at start (a bad pair at start stops the hub).
func NewCertReloader(certFile, keyFile string, logger *slog.Logger) (*CertReloader, error) {
	if logger == nil {
		logger = slog.Default()
	}
	r := &CertReloader{certFile: certFile, keyFile: keyFile, logger: logger}
	cert, err := loadCertPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	r.cur.Store(cert)
	logger.Info("hub: TLS certificate loaded", certAttrs(cert.Leaf)...)
	return r, nil
}

// GetCertificate is the tls.Config.GetCertificate callback.
func (r *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.cur.Load(), nil
}

// Config returns a server tls.Config that serves the reloadable certificate.
func (r *CertReloader) Config() *tls.Config {
	return &tls.Config{
		GetCertificate: r.GetCertificate,
		MinVersion:     tls.VersionTLS12,
	}
}

// Serial returns the serial number (hex) of the certificate currently served.
func (r *CertReloader) Serial() string {
	return r.cur.Load().Leaf.SerialNumber.Text(16)
}

// Reload re-reads both files. On success the new pair is served to new
// handshakes and an INFO line carries the leaf serial, NotAfter and SANs. On
// failure an ERROR line names the cause, the old pair keeps serving and the
// error is returned.
func (r *CertReloader) Reload() error {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()
	cert, err := loadCertPair(r.certFile, r.keyFile)
	if err != nil {
		err = fmt.Errorf("hub: reload TLS key pair: %w", err)
		r.logger.Error("hub: TLS certificate reload refused, the previous certificate keeps serving",
			"error", err.Error(), "cert_file", r.certFile, "key_file", r.keyFile,
			"serving_serial", r.Serial())
		return err
	}
	r.cur.Store(cert)
	r.logger.Info("hub: TLS certificate reloaded", certAttrs(cert.Leaf)...)
	return nil
}

// ReloadOnSignal reloads on every value received from sigs (SIGHUP) until ctx
// is done. It never returns an error and never stops the process.
func (r *CertReloader) ReloadOnSignal(ctx context.Context, sigs <-chan os.Signal) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-sigs:
			r.logger.Info("hub: SIGHUP received, reloading the TLS certificate")
			_ = r.Reload()
		}
	}
}

func loadCertPair(certFile, keyFile string) (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	if cert.Leaf == nil {
		if len(cert.Certificate) == 0 {
			return nil, errors.New("tls: no certificate in file")
		}
		if cert.Leaf, err = x509.ParseCertificate(cert.Certificate[0]); err != nil {
			return nil, fmt.Errorf("tls: parse leaf: %w", err)
		}
	}
	return &cert, nil
}

func certAttrs(leaf *x509.Certificate) []any {
	sans := make([]string, 0, len(leaf.DNSNames)+len(leaf.IPAddresses)+len(leaf.EmailAddresses)+len(leaf.URIs))
	sans = append(sans, leaf.DNSNames...)
	for _, ip := range leaf.IPAddresses {
		sans = append(sans, ip.String())
	}
	sans = append(sans, leaf.EmailAddresses...)
	for _, u := range leaf.URIs {
		sans = append(sans, u.String())
	}
	return []any{
		"serial", leaf.SerialNumber.Text(16),
		"not_after", leaf.NotAfter.UTC().Format(time.RFC3339),
		"sans", sans,
	}
}
