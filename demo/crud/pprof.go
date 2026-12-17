package main

import (
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"runtime"
	"time"
)

// startPprof serves the runtime profiling endpoints on a loopback address
// when PPROF_ADDR is set. Off by default.
func startPprof() {
	addr := os.Getenv("PPROF_ADDR")
	if addr == "" {
		return
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || (host != "127.0.0.1" && host != "localhost" && host != "::1") {
		// The value is not echoed: it comes from the environment and would let
		// a caller inject text into the log (gosec G706).
		log.Print("crud: pprof disabled: PPROF_ADDR must be a loopback host:port")
		return
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Printf("crud: pprof disabled: %v", err)
		return
	}
	runtime.SetBlockProfileRate(1000)
	runtime.SetMutexProfileFraction(100)
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Printf("crud: pprof on http://%s/debug/pprof/", ln.Addr())
	go func() { _ = srv.Serve(ln) }()
}
