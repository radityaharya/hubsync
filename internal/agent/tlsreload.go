package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// CAReloader holds the agent's trusted root pool and optional client
// certificate behind atomic pointers. Reload re-reads agent.tls_ca_file and
// agent.tls_client_cert_file/key_file and, only when the configured files parse,
// swaps the values used by NEW TLS connections and closes the client's idle
// connections so the next request handshakes again (D-037 item 5). An
// unreadable or invalid file is refused with an ERROR log and the previous
// values stay.
type CAReloader struct {
	caFile   string
	certFile string
	keyFile  string
	pool     atomic.Pointer[x509.CertPool]
	curCert  atomic.Pointer[tls.Certificate]
	closer   interface{ CloseIdleConnections() }
	logger   *slog.Logger
	reloadMu sync.Mutex
}

// NewHTTPClientReloadable is NewHTTPClient plus the handle that re-reads the
// CA file. With an empty caFile only the system roots are used and Reload has
// nothing to re-read.
func NewHTTPClientReloadable(caFile string, logger *slog.Logger) (*http.Client, *CAReloader, error) {
	return NewHTTPClientReloadableWithClientCert(caFile, "", "", logger)
}

// NewHTTPClientReloadableWithClientCert is NewHTTPClientReloadable plus an
// optional client certificate/key pair for hub mTLS. certFile and keyFile must
// be set together.
func NewHTTPClientReloadableWithClientCert(caFile, certFile, keyFile string, logger *slog.Logger) (*http.Client, *CAReloader, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if (certFile == "") != (keyFile == "") {
		return nil, nil, errors.New("agent: tls_client_cert_file and tls_client_key_file must both be set")
	}
	r := &CAReloader{caFile: caFile, certFile: certFile, keyFile: keyFile, logger: logger}
	tlsConf := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pool, err := loadCAPool(caFile)
		if err != nil {
			return nil, nil, err
		}
		r.pool.Store(pool)
		tlsConf.RootCAs = pool
	}
	if certFile != "" {
		cert, err := loadClientCertPair(certFile, keyFile)
		if err != nil {
			return nil, nil, err
		}
		r.curCert.Store(cert)
		tlsConf.Certificates = []tls.Certificate{*cert}
	}

	dialer := &net.Dialer{Timeout: 10 * time.Second}
	tr := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		TLSClientConfig:       tlsConf,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ResponseHeaderTimeout: responseHeaderTimeout,
		IdleConnTimeout:       90 * time.Second,
		ForceAttemptHTTP2:     true,
	}
	if caFile != "" || certFile != "" {
		// The pool and client certificate are looked up at dial time so a
		// reload reaches new connections. DialTLSContext with ForceAttemptHTTP2
		// still negotiates HTTP/2 (the transport reads the negotiated protocol
		// from the conn).
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return r.dialTLS(ctx, dialer, tlsConf, network, addr)
		}
	}
	r.closer = tr
	// No Client.Timeout: batch bodies are streamed with no overall limit.
	return &http.Client{Transport: tr, CheckRedirect: refuseSchemeDowngrade}, r, nil
}

func (r *CAReloader) dialTLS(ctx context.Context, dialer *net.Dialer, base *tls.Config, network, addr string) (net.Conn, error) {
	raw, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	cfg := base.Clone()
	if r.caFile != "" {
		cfg.RootCAs = r.pool.Load()
	}
	if r.certFile != "" {
		if cert := r.curCert.Load(); cert != nil {
			cfg.Certificates = []tls.Certificate{*cert}
		}
	}
	cfg.ServerName = host
	cfg.NextProtos = []string{"h2", "http/1.1"}
	conn := tls.Client(raw, cfg)
	hctx, cancel := context.WithTimeout(ctx, tlsHandshakeTimeout)
	defer cancel()
	if err := conn.HandshakeContext(hctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return conn, nil
}

// tlsHandshakeTimeout matches Transport.TLSHandshakeTimeout, which the
// transport does not apply to a custom DialTLSContext.
const tlsHandshakeTimeout = 10 * time.Second

// Reload re-reads the CA file and/or client certificate pair. See the type
// comment for the semantics.
func (r *CAReloader) Reload() error {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()
	if r.caFile == "" && r.certFile == "" {
		r.logger.Info("agent: SIGHUP received, no agent.tls_ca_file or client certificate is configured, nothing to reload")
		return nil
	}
	var newPool *x509.CertPool
	if r.caFile != "" {
		pool, err := loadCAPool(r.caFile)
		if err != nil {
			r.logger.Error("agent: tls_ca_file reload refused, the previous CA pool keeps serving",
				"error", err.Error(), "ca_file", r.caFile)
			return fmt.Errorf("agent: reload CA file: %w", err)
		}
		newPool = pool
	}
	var newCert *tls.Certificate
	if r.certFile != "" {
		cert, err := loadClientCertPair(r.certFile, r.keyFile)
		if err != nil {
			r.logger.Error("agent: tls_client_cert reload refused, the previous client certificate keeps serving",
				"error", err.Error(), "cert_file", r.certFile, "key_file", r.keyFile)
			return fmt.Errorf("agent: reload client certificate: %w", err)
		}
		newCert = cert
	}
	if newPool != nil {
		r.pool.Store(newPool)
	}
	if newCert != nil {
		r.curCert.Store(newCert)
	}
	r.closer.CloseIdleConnections()
	if newPool != nil {
		r.logger.Info("agent: tls_ca_file reloaded, new connections use the new CA pool", "ca_file", r.caFile)
	}
	if newCert != nil {
		r.logger.Info("agent: tls_client_cert reloaded, new connections use the new client certificate", "cert_file", r.certFile)
	}
	return nil
}

// ReloadOnSignal reloads on every value received from sigs (SIGHUP) until ctx
// is done. It never stops the process.
func (r *CAReloader) ReloadOnSignal(ctx context.Context, sigs <-chan os.Signal) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-sigs:
			_ = r.Reload()
		}
	}
}

// loadCAPool returns the system roots plus the PEM certificates in caFile.
func loadCAPool(caFile string) (*x509.CertPool, error) {
	pemData, err := os.ReadFile(caFile) //nolint:gosec // path comes from operator config (agent.tls_ca_file)
	if err != nil {
		return nil, fmt.Errorf("agent: read CA file: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if !roots.AppendCertsFromPEM(pemData) {
		return nil, errors.New("agent: parse CA file " + caFile + ": no certificates found")
	}
	return roots, nil
}

func loadClientCertPair(certFile, keyFile string) (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("agent: load client certificate: %w", err)
	}
	if cert.Leaf == nil && len(cert.Certificate) > 0 {
		if leaf, perr := x509.ParseCertificate(cert.Certificate[0]); perr == nil {
			cert.Leaf = leaf
		}
	}
	return &cert, nil
}
