package agent

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

// responseHeaderTimeout bounds the wait for the hub's response after the whole
// batch body is sent. The hub answers only after it has applied the batch, and
// the sequential applier does about 1,200 rows/s, so a 100,000-row transaction
// needs roughly 80 s. The spec text says "60 s idle read"; a 60 s limit made
// such a batch impossible to push (the agent cancelled, the hub rolled back,
// the retry timed out again). See DECISIONS.md D-021. Revisit when the
// set-based fast path (M2) lands.
const responseHeaderTimeout = 10 * time.Minute

// NewHTTPClient builds the agent's HTTP client. When caFile is non-empty its
// PEM certificates are added to the system root pool. Use
// NewHTTPClientReloadable to also get the handle that re-reads the file on
// SIGHUP (tlsreload.go).
func NewHTTPClient(caFile string) (*http.Client, error) {
	return NewHTTPClientWithClientCert(caFile, "", "")
}

// NewHTTPClientWithClientCert is NewHTTPClient plus an optional client
// certificate/key pair for hub mTLS. certFile and keyFile must be set
// together.
func NewHTTPClientWithClientCert(caFile, certFile, keyFile string) (*http.Client, error) {
	c, _, err := NewHTTPClientReloadableWithClientCert(caFile, certFile, keyFile, nil)
	return c, err
}

// refuseSchemeDowngrade stops the client from following a redirect from https
// to http: Go would resend the request, bearer token included, in plaintext
// when only the port differs. TLS is never disabled for the hub connection.
func refuseSchemeDowngrade(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("agent: stopped after 10 redirects")
	}
	if len(via) > 0 && via[0].URL.Scheme == "https" && req.URL.Scheme != "https" {
		return fmt.Errorf("agent: refusing redirect from https to %s://%s: TLS is never disabled for the hub connection", req.URL.Scheme, req.URL.Host)
	}
	return nil
}
