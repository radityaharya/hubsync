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
	"sync/atomic"
	"time"
)

// CAReloader holds the agent's trusted root pool behind an atomic pointer.
// Reload re-reads agent.tls_ca_file and, only when the file parses to at least
// one certificate, swaps the pool used by NEW TLS connections and closes the
// client's idle connections so the next request handshakes again against the
// new pool (D-037 item 5). Connections that are carrying a request finish on
// the pool they were verified with. An unreadable or invalid file is refused
// with an ERROR log and the previous pool stays.
type CAReloader struct {
	caFile string
	pool   atomic.Pointer[x509.CertPool]
	closer interface{ CloseIdleConnections() }
	logger *slog.Logger
}

// NewHTTPClientReloadable is NewHTTPClient plus the handle that re-reads the
// CA file. With an empty caFile only the system roots are used and Reload has
// nothing to re-read.
func NewHTTPClientReloadable(caFile string, logger *slog.Logger) (*http.Client, *CAReloader, error) {
	if logger == nil {
		logger = slog.Default()
	}
	r := &CAReloader{caFile: caFile, logger: logger}
	tlsConf := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pool, err := loadCAPool(caFile)
		if err != nil {
			return nil, nil, err
		}
		r.pool.Store(pool)
		tlsConf.RootCAs = pool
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
	if caFile != "" {
		// The pool is looked up at dial time so a reload reaches new
		// connections. DialTLSContext with ForceAttemptHTTP2 still negotiates
		// HTTP/2 (the transport reads the negotiated protocol from the conn).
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
	cfg.RootCAs = r.pool.Load()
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

// Reload re-reads the CA file. See the type comment for the semantics.
func (r *CAReloader) Reload() error {
	if r.caFile == "" {
		r.logger.Info("agent: SIGHUP received, no agent.tls_ca_file is configured (system roots only), nothing to reload")
		return nil
	}
	pool, err := loadCAPool(r.caFile)
	if err != nil {
		r.logger.Error("agent: tls_ca_file reload refused, the previous CA pool keeps serving",
			"error", err.Error(), "ca_file", r.caFile)
		return fmt.Errorf("agent: reload CA file: %w", err)
	}
	r.pool.Store(pool)
	r.closer.CloseIdleConnections()
	r.logger.Info("agent: tls_ca_file reloaded, new connections use the new CA pool", "ca_file", r.caFile)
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
