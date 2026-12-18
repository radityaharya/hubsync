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

// ConfigWithClientCA returns a server tls.Config that serves the reloadable
// certificate and requires verified client certificates from the CA bundle
// behind ca. When ca is nil it is identical to r.Config().
func (r *CertReloader) ConfigWithClientCA(ca *ClientCAReloader) *tls.Config {
	cfg := r.Config()
	if ca == nil {
		return cfg
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.ClientCAs = ca.Pool()
	base := cfg
	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		cc := base.Clone()
		cc.GetConfigForClient = nil
		cc.ClientAuth = tls.RequireAndVerifyClientCert
		cc.ClientCAs = ca.Pool()
		return cc, nil
	}
	return cfg
}

// ClientCAReloader holds the hub mTLS client CA bundle behind an atomic
// pointer so SIGHUP can replace it without a restart. An unreadable or invalid
// file is refused with an ERROR log and the previous pool keeps serving.
type ClientCAReloader struct {
	caFile   string
	logger   *slog.Logger
	cur      atomic.Pointer[x509.CertPool]
	reloadMu sync.Mutex
}

// NewClientCAReloader loads caFile once. It fails when the file cannot be read
// or contains no PEM certificate.
func NewClientCAReloader(caFile string, logger *slog.Logger) (*ClientCAReloader, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if caFile == "" {
		return nil, errors.New("hub: tls_client_ca_file is empty")
	}
	pool, err := loadClientCAPool(caFile)
	if err != nil {
		return nil, err
	}
	r := &ClientCAReloader{caFile: caFile, logger: logger}
	r.cur.Store(pool)
	logger.Info("hub: TLS client CA loaded", "ca_file", caFile)
	return r, nil
}

// Pool returns the client CA pool currently in use.
func (r *ClientCAReloader) Pool() *x509.CertPool {
	if r == nil {
		return nil
	}
	return r.cur.Load()
}

// Reload re-reads the client CA file. On success new handshakes use the new
// pool (the returned config reads Pool() per handshake); on failure an ERROR
// is logged and the previous pool stays.
func (r *ClientCAReloader) Reload() error {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()
	pool, err := loadClientCAPool(r.caFile)
	if err != nil {
		err = fmt.Errorf("hub: reload TLS client CA: %w", err)
		r.logger.Error("hub: TLS client CA reload refused, the previous CA pool keeps serving",
			"error", err.Error(), "ca_file", r.caFile)
		return err
	}
	r.cur.Store(pool)
	r.logger.Info("hub: TLS client CA reloaded", "ca_file", r.caFile)
	return nil
}

// ReloadOnSignal reloads on every value received from sigs until ctx is done.
func (r *ClientCAReloader) ReloadOnSignal(ctx context.Context, sigs <-chan os.Signal) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-sigs:
			_ = r.Reload()
		}
	}
}

func loadClientCAPool(caFile string) (*x509.CertPool, error) {
	pemData, err := os.ReadFile(caFile) //nolint:gosec // path comes from operator config (hub.tls_client_ca_file)
	if err != nil {
		return nil, fmt.Errorf("hub: read client CA file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, errors.New("hub: parse client CA file " + caFile + ": no certificates found")
	}
	return pool, nil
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
