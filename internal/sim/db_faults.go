package sim

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
)

type faultMode int

const (
	faultModeDropResponse faultMode = iota + 1
	faultModeDuplicateRequest
	faultModeCutResponse
)

var errSimDrop = errors.New("sim: injected dropped HTTP response")

type armedFault struct {
	mode       faultMode
	method     string
	pathPrefix string
	cutBytes   int64
}

// faultTransport wraps an http.RoundTripper to inject drop, duplicate and
// cut-response faults at deterministic points armed by the simulator. Only one
// fault is armed at a time.
type faultTransport struct {
	base http.RoundTripper

	mu      sync.Mutex
	pending *armedFault
	signal  chan struct{}
}

func newFaultTransport(base http.RoundTripper) *faultTransport {
	if base == nil {
		base = http.DefaultTransport
	}
	return &faultTransport{base: base}
}

// arm installs a one-shot fault matching method and pathPrefix (empty matches
// anything) and returns a channel that receives one signal after the fault has
// been applied.
func (t *faultTransport) arm(a armedFault) <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	cp := a
	t.pending = &cp
	ch := make(chan struct{}, 1)
	t.signal = ch
	return ch
}

func (t *faultTransport) disarm() {
	t.mu.Lock()
	t.pending = nil
	t.signal = nil
	t.mu.Unlock()
}

func matchesFault(a *armedFault, req *http.Request) bool {
	if a.method != "" && req.Method != a.method {
		return false
	}
	if a.pathPrefix != "" && !strings.HasPrefix(req.URL.Path, a.pathPrefix) {
		return false
	}
	return true
}

func (t *faultTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.Lock()
	var armed *armedFault
	var sig chan struct{}
	if t.pending != nil && matchesFault(t.pending, req) {
		cp := *t.pending
		armed = &cp
		sig = t.signal
		t.pending = nil
		t.signal = nil
	}
	t.mu.Unlock()

	if armed == nil {
		return t.base.RoundTrip(req)
	}
	resp, err := t.doFault(req, *armed)
	if sig != nil {
		select {
		case sig <- struct{}{}:
		default:
		}
	}
	return resp, err
}

func (t *faultTransport) doFault(req *http.Request, a armedFault) (*http.Response, error) {
	switch a.mode {
	case faultModeDropResponse:
		resp, err := t.base.RoundTrip(req)
		if err != nil {
			return nil, err
		}
		if resp != nil && resp.Body != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		return nil, errSimDrop

	case faultModeDuplicateRequest:
		var body []byte
		hasBody := req.Body != nil && req.Body != http.NoBody
		if hasBody {
			b, err := io.ReadAll(req.Body)
			if err != nil {
				_ = req.Body.Close()
				return nil, err
			}
			body = b
			_ = req.Body.Close()
		}
		makeReq := func() *http.Request {
			r := req.Clone(req.Context())
			if hasBody {
				r.Body = io.NopCloser(bytes.NewReader(body))
				r.ContentLength = int64(len(body))
				r.GetBody = func() (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(body)), nil
				}
			} else {
				r.Body = nil
			}
			return r
		}
		first, err := t.base.RoundTrip(makeReq())
		if err != nil {
			return nil, err
		}
		if first != nil && first.Body != nil {
			_, _ = io.Copy(io.Discard, first.Body)
			_ = first.Body.Close()
		}
		return t.base.RoundTrip(makeReq())

	case faultModeCutResponse:
		resp, err := t.base.RoundTrip(req)
		if err != nil {
			return nil, err
		}
		if resp != nil && resp.Body != nil {
			resp.Body = &cutResponseBody{rc: resp.Body, left: a.cutBytes}
		}
		return resp, nil

	default:
		return t.base.RoundTrip(req)
	}
}

func (t *faultTransport) CloseIdleConnections() {
	if ci, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

type cutResponseBody struct {
	rc   io.ReadCloser
	left int64
}

func (b *cutResponseBody) Read(p []byte) (int, error) {
	if b.left <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.rc.Read(p)
	b.left -= int64(n)
	if n > 0 {
		return n, nil
	}
	if errors.Is(err, io.EOF) {
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

func (b *cutResponseBody) Close() error {
	return b.rc.Close()
}
