// Package console is the HTTP layer of the Hubsync web console: JSON API,
// authentication wiring, security headers and serving of the embedded SPA.
package console

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/go-chi/chi/v5"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/console/webui"
)

const (
	defaultPrefix  = "/console"
	defaultMaxBody = 1 << 20
	contentSecPol  = "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'"
)

// Deps are the collaborators of the console HTTP layer.
type Deps struct {
	Reader dto.Reader
	Writer dto.Writer
	Auth   dto.Authenticator
	Log    *slog.Logger
	Clock  clock.Clock
}

// Options configures the console handler.
type Options struct {
	Prefix  string // URL prefix, default "/console"
	Assets  fs.FS  // dist subtree, default webui.FS()
	MaxBody int64  // request body limit in bytes, default 1 MiB
}

type server struct {
	deps    Deps
	prefix  string
	assets  fs.FS
	maxBody int64
	log     *slog.Logger
	clock   clock.Clock
	nextID  atomic.Uint64
}

// New builds the console HTTP handler serving everything under Prefix.
func New(d Deps, o Options) http.Handler {
	s := newServer(d, o)
	h := s.routes()
	h = s.logging(h)
	h = s.securityHeaders(h)
	return h
}

func newServer(d Deps, o Options) *server {
	if d.Log == nil {
		d.Log = slog.Default()
	}
	if d.Clock == nil {
		d.Clock = clock.Real{}
	}
	prefix := o.Prefix
	if prefix == "" {
		prefix = defaultPrefix
	}
	prefix = strings.TrimRight(prefix, "/")
	if prefix != "" && !strings.HasPrefix(prefix, "/") {
		prefix = "/" + prefix
	}
	assets := o.Assets
	if assets == nil {
		assets = webui.FS()
	}
	maxBody := o.MaxBody
	if maxBody <= 0 {
		maxBody = defaultMaxBody
	}
	return &server{
		deps:    d,
		prefix:  prefix,
		assets:  assets,
		maxBody: maxBody,
		log:     d.Log,
		clock:   d.Clock,
	}
}

func (s *server) routes() http.Handler {
	mux := chi.NewRouter()
	mux.NotFound(func(w http.ResponseWriter, r *http.Request) {
		s.writeError(w, r, dto.ErrNotFound)
	})
	if s.prefix != "" {
		mux.Get(s.prefix, s.redirectPrefix)
		mux.Head(s.prefix, s.redirectPrefix)
	}
	mux.Mount(s.prefix+"/api", s.apiRouter())
	mux.Handle(s.prefix+"/*", http.HandlerFunc(s.handleSPA))
	return mux
}

func (s *server) apiRouter() http.Handler {
	r := chi.NewRouter()
	r.NotFound(func(w http.ResponseWriter, req *http.Request) {
		s.writeError(w, req, dto.ErrNotFound)
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, req *http.Request) {
		s.writeErrorBody(w, req, http.StatusMethodNotAllowed, "bad_request", "method not allowed", 0)
	})
	r.Use(s.apiNoStore)
	r.With(s.requireCSRF).Post("/login", s.handleLogin)
	r.Group(func(r chi.Router) {
		r.Use(s.deps.Auth.Require)
		r.Use(s.recordUser)
		r.Post("/logout", s.handleLogout)
		r.Get("/me", s.handleMe)
		r.Post("/credentials", s.handleCredentials)
		r.Get("/overview", s.handleOverview)
		r.Get("/performance", s.handlePerformance)
		r.Get("/spokes", s.handleSpokes)
		r.Post("/spokes", s.handleCreateSpoke)
		r.Get("/spokes/{id}", s.handleSpokeDetail)
		r.Post("/spokes/{id}/pause", s.handleSpokeAction("pause"))
		r.Post("/spokes/{id}/resume", s.handleSpokeAction("resume"))
		r.Post("/spokes/{id}/reload", s.handleSpokeAction("reload"))
		r.Post("/spokes/{id}/rotate-token", s.handleRotateToken)
		r.Delete("/spokes/{id}", s.handleDeleteSpoke)
		r.Post("/batches/{batch_id}/retry", s.handleRetryBatch)
		r.Post("/batches/{batch_id}/skip", s.handleSkipBatch)
		r.Get("/errors", s.handleErrors)
		r.Get("/conflicts", s.handleConflicts)
		r.Get("/config", s.handleConfig)
		r.Post("/config/plan", s.handleConfigPlan)
		r.Post("/config/apply", s.handleConfigApply)
		r.Get("/settings", s.handleSettings)
	})
	return r
}

// csrfHeader is the same custom header Auth.Require demands on authenticated
// state-changing routes. /login has no session yet so Require never sees it;
// without the header a cross-site form post could make a victim's browser
// submit wrong passwords and lock the admin out through the throttle.
const csrfHeader = "X-Hubsync-Console"

func (s *server) requireCSRF(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(csrfHeader) != "1" {
			s.writeErrorBody(w, r, http.StatusForbidden, "forbidden", "forbidden", 0)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// apiNoStore marks every API answer uncacheable before any handler runs, so
// answers written by the authenticator (401, 403) carry it too.
func (s *server) apiNoStore(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func (s *server) redirectPrefix(w http.ResponseWriter, r *http.Request) {
	target := s.prefix + "/"
	if s.prefix == "" {
		target = "/"
	}
	http.Redirect(w, r, target, http.StatusMovedPermanently)
}

func (s *server) securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", contentSecPol)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

type requestInfo struct {
	id   string
	user string
}

type infoKey struct{}

func requestInfoFrom(r *http.Request) *requestInfo {
	info, _ := r.Context().Value(infoKey{}).(*requestInfo)
	return info
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (s *server) logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		info := &requestInfo{id: fmt.Sprintf("req-%d", s.nextID.Add(1))}
		r = r.WithContext(context.WithValue(r.Context(), infoKey{}, info))
		start := s.clock.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		s.log.Info("console request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", status,
			"duration", s.clock.Now().Sub(start),
			"user", info.user,
			"request_id", info.id,
		)
	})
}

func (s *server) recordUser(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if info := requestInfoFrom(r); info != nil {
			if user, _, ok := s.deps.Auth.Current(r); ok {
				info.user = user
			}
		}
		next.ServeHTTP(w, r)
	})
}
