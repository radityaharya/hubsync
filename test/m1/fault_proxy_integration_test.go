//go:build integration

package m1_test

import (
	"fmt"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// chaosProxy is a TCP proxy in front of the hub for the fault test. It can
// reset all open connections abruptly, arm a byte budget that resets the
// connection once that many bytes have passed through, and drop new
// connections while paused.
type chaosProxy struct {
	ln         net.Listener
	target     string
	acceptDone chan struct{}
	connWG     sync.WaitGroup
	closeOnce  sync.Once

	mu    sync.Mutex
	conns map[net.Conn]struct{}

	paused atomic.Bool
	budget atomic.Int64 // remaining bytes before CutAll; <= 0 means disarmed
}

func newChaosProxy(t testing.TB, targetURL string) *chaosProxy {
	t.Helper()
	u, err := url.Parse(targetURL)
	if err != nil {
		t.Fatalf("chaos proxy: parse hub URL %q: %v", targetURL, err)
	}
	if u.Host == "" {
		t.Fatalf("chaos proxy: hub URL %q has no host", targetURL)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("chaos proxy: listen: %v", err)
	}
	p := &chaosProxy{
		ln:         ln,
		target:     u.Host,
		acceptDone: make(chan struct{}),
		conns:      make(map[net.Conn]struct{}),
	}
	go p.serve()
	t.Cleanup(p.Close)
	return p
}

func (p *chaosProxy) URL() string {
	return "http://" + p.ln.Addr().String()
}

func resetConn(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = c.Close()
}

func (p *chaosProxy) serve() {
	defer close(p.acceptDone)
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		tc, ok := c.(*net.TCPConn)
		if !ok {
			_ = c.Close()
			continue
		}
		if p.paused.Load() {
			resetConn(tc)
			continue
		}
		p.connWG.Add(1)
		go func() {
			defer p.connWG.Done()
			p.handle(tc)
		}()
	}
}

func (p *chaosProxy) handle(client *net.TCPConn) {
	upstreamConn, err := net.DialTimeout("tcp", p.target, 5*time.Second)
	if err != nil {
		resetConn(client)
		return
	}
	upstream, ok := upstreamConn.(*net.TCPConn)
	if !ok {
		_ = upstreamConn.Close()
		resetConn(client)
		return
	}
	p.track(client, true)
	p.track(upstream, true)
	defer p.track(client, false)
	defer p.track(upstream, false)

	first := make(chan struct{}, 2)
	go func() {
		p.pipe(upstream, client)
		first <- struct{}{}
	}()
	go func() {
		p.pipe(client, upstream)
		first <- struct{}{}
	}()
	<-first
	resetConn(client)
	resetConn(upstream)
	<-first
}

func (p *chaosProxy) pipe(dst, src net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, rerr := src.Read(buf)
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
			if p.consumeBudget(int64(n)) {
				return
			}
		}
		if rerr != nil {
			return
		}
	}
}

func (p *chaosProxy) track(c net.Conn, add bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if add {
		p.conns[c] = struct{}{}
	} else {
		delete(p.conns, c)
	}
}

// CutAll resets every currently open connection (SetLinger(0) then Close) so
// both peers see a connection reset without a graceful shutdown.
func (p *chaosProxy) CutAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		resetConn(c)
	}
}

// CutAfterBytes arms an abrupt cut after roughly n more bytes have passed
// through the proxy in either direction. Zero or negative disarms it.
func (p *chaosProxy) CutAfterBytes(n int64) {
	if n <= 0 {
		p.DisarmCut()
		return
	}
	p.budget.Store(n)
}

func (p *chaosProxy) DisarmCut() {
	p.budget.Store(0)
}

func (p *chaosProxy) consumeBudget(n int64) bool {
	for {
		cur := p.budget.Load()
		if cur <= 0 {
			return false
		}
		if n >= cur {
			if p.budget.CompareAndSwap(cur, 0) {
				p.CutAll()
				return true
			}
			continue
		}
		if p.budget.CompareAndSwap(cur, cur-n) {
			return false
		}
	}
}

func (p *chaosProxy) Pause() {
	p.paused.Store(true)
}

func (p *chaosProxy) Unpause() {
	p.paused.Store(false)
}

func (p *chaosProxy) Close() {
	p.closeOnce.Do(func() {
		_ = p.ln.Close()
		<-p.acceptDone
		p.DisarmCut()
		p.Unpause()
		p.CutAll()
		p.connWG.Wait()
	})
}

func (p *chaosProxy) String() string {
	return fmt.Sprintf("chaosProxy(%s->%s)", p.ln.Addr(), p.target)
}
