package main

import (
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"runtime"
	"time"
)

// startPprof serves the Go runtime profiling endpoints when PPROF_ADDR is set
// to a loopback address such as 127.0.0.1:6060. It is off by default and
// refuses non-loopback addresses, because the endpoints expose process
// internals without authentication. Block and mutex profiling are enabled
// only while it is on. (The variable is deliberately not HUBSYNC_*: the config
// loader rejects unknown HUBSYNC_ variables.)
func startPprof() {
	addr := os.Getenv("PPROF_ADDR")
	if addr == "" {
		return
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || (host != "127.0.0.1" && host != "localhost" && host != "::1") {
		slog.Warn("pprof disabled: PPROF_ADDR must be a loopback host:port", "addr", addr)
		return
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		slog.Warn("pprof disabled: cannot listen", "addr", addr, "error", err)
		return
	}
	runtime.SetBlockProfileRate(1000)    // sample blocking events of 1 microsecond or more
	runtime.SetMutexProfileFraction(100) // sample 1 in 100 contended mutex events

	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	slog.Info("pprof listening", "addr", ln.Addr().String())
	go func() { _ = srv.Serve(ln) }()
}
