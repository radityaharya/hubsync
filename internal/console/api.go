package console

import (
	"net/http"
	"regexp"

	"github.com/go-chi/chi/v5"

	"hubsync/internal/console/dto"
)

// hostPattern is hostname, IPv4 or [IPv6] with an optional numeric port. The
// Host header ends up in shell, systemd and PowerShell install snippets that
// also contain the node token, so nothing else may pass.
var hostPattern = regexp.MustCompile(`^(?:[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?|\[[0-9A-Fa-f:.]{2,45}\])(?::[0-9]{1,5})?$`)

// requestPublicURL returns https://<host> for a well-formed Host header and ""
// otherwise (the writer then falls back to hub.console.public_url or the
// placeholder).
func requestPublicURL(r *http.Request) string {
	host := r.Host
	if host == "" {
		host = r.URL.Host
	}
	if !hostPattern.MatchString(host) {
		return ""
	}
	return "https://" + host
}

func (s *server) requireActor(w http.ResponseWriter, r *http.Request) (string, bool) {
	user, _, ok := s.deps.Auth.Current(r)
	if !ok {
		s.writeError(w, r, dto.ErrUnauthorized)
		return "", false
	}
	return user, true
}

func (s *server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var req dto.LoginRequest
	if err := s.decodeJSON(w, r, &req, true); err != nil {
		s.writeError(w, r, err)
		return
	}
	if err := s.deps.Auth.Login(r.Context(), w, r, req); err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeNoContent(w)
}

func (s *server) handleLogout(w http.ResponseWriter, r *http.Request) {
	s.deps.Auth.Logout(w, r)
	s.writeNoContent(w)
}

func (s *server) handleMe(w http.ResponseWriter, r *http.Request) {
	user, mustChange, ok := s.deps.Auth.Current(r)
	if !ok {
		s.writeError(w, r, dto.ErrUnauthorized)
		return
	}
	build, err := s.deps.Reader.Build(r.Context())
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	health := s.deps.Reader.Health(r.Context())
	s.writeJSON(w, r, http.StatusOK, dto.Me{
		Username:   user,
		MustChange: mustChange,
		Build:      build,
		Health:     health,
	})
}

func (s *server) handleCredentials(w http.ResponseWriter, r *http.Request) {
	var req dto.CredentialsRequest
	if err := s.decodeJSON(w, r, &req, true); err != nil {
		s.writeError(w, r, err)
		return
	}
	if err := s.deps.Auth.ChangeCredentials(r.Context(), w, r, req); err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeNoContent(w)
}

func (s *server) handleOverview(w http.ResponseWriter, r *http.Request) {
	rng, err := parseRange(r.URL.Query().Get("range"))
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	ov, err := s.deps.Reader.Overview(r.Context(), rng)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, ov)
}

func (s *server) handlePerformance(w http.ResponseWriter, r *http.Request) {
	rng, err := parseRange(r.URL.Query().Get("range"))
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	perf, err := s.deps.Reader.Performance(r.Context(), rng)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, perf)
}

func (s *server) handleSpokes(w http.ResponseWriter, r *http.Request) {
	q, err := parseSpokeQuery(r.URL.Query())
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	page, err := s.deps.Reader.Spokes(r.Context(), q)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, page)
}

func (s *server) handleCreateSpoke(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.requireActor(w, r)
	if !ok {
		return
	}
	var req dto.NewSpokeRequest
	if err := s.decodeJSON(w, r, &req, true); err != nil {
		s.writeError(w, r, err)
		return
	}
	publicURL := requestPublicURL(r)
	res, err := s.deps.Writer.CreateSpoke(r.Context(), actor, req, publicURL)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusCreated, res)
}

func (s *server) handleSpokeDetail(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	detail, err := s.deps.Reader.SpokeDetail(r.Context(), id)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, detail)
}

func (s *server) handleSpokeAction(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		actor, ok := s.requireActor(w, r)
		if !ok {
			return
		}
		id := chi.URLParam(r, "id")
		var req dto.ActionRequest
		if err := s.decodeJSON(w, r, &req, false); err != nil {
			s.writeError(w, r, err)
			return
		}
		var err error
		switch kind {
		case "pause":
			err = s.deps.Writer.PauseSpoke(r.Context(), actor, id)
		case "resume":
			err = s.deps.Writer.ResumeSpoke(r.Context(), actor, id)
		case "reload":
			err = s.deps.Writer.ReloadSpoke(r.Context(), actor, id)
		}
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		s.writeNoContent(w)
	}
}

func (s *server) handleRotateToken(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.requireActor(w, r)
	if !ok {
		return
	}
	id := chi.URLParam(r, "id")
	res, err := s.deps.Writer.RotateToken(r.Context(), actor, id)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, res)
}

func (s *server) handleDeleteSpoke(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.requireActor(w, r)
	if !ok {
		return
	}
	id := chi.URLParam(r, "id")
	confirm, err := parseConfirmParam(r.URL.Query().Get("confirm"))
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	if err := s.deps.Writer.RemoveSpoke(r.Context(), actor, id, confirm); err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeNoContent(w)
}

func (s *server) handleRetryBatch(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.requireActor(w, r)
	if !ok {
		return
	}
	batchID := chi.URLParam(r, "batch_id")
	if err := s.deps.Writer.RetryBatch(r.Context(), actor, batchID); err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeNoContent(w)
}

func (s *server) handleSkipBatch(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.requireActor(w, r)
	if !ok {
		return
	}
	batchID := chi.URLParam(r, "batch_id")
	var req dto.ActionRequest
	if err := s.decodeJSON(w, r, &req, false); err != nil {
		s.writeError(w, r, err)
		return
	}
	if err := s.deps.Writer.SkipBatch(r.Context(), actor, batchID, req.Confirm); err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeNoContent(w)
}

func (s *server) handleErrors(w http.ResponseWriter, r *http.Request) {
	page, err := s.deps.Reader.Errors(r.Context())
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, page)
}

func (s *server) handleConflicts(w http.ResponseWriter, r *http.Request) {
	q, err := parseConflictQuery(r.URL.Query())
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	page, err := s.deps.Reader.Conflicts(r.Context(), q)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, page)
}

func (s *server) handleConfig(w http.ResponseWriter, r *http.Request) {
	cfg, err := s.deps.Reader.Config(r.Context())
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, cfg)
}

func (s *server) handleConfigPlan(w http.ResponseWriter, r *http.Request) {
	var req dto.PlanRequest
	if err := s.decodeJSON(w, r, &req, true); err != nil {
		s.writeError(w, r, err)
		return
	}
	res, err := s.deps.Writer.PlanConfig(r.Context(), req)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, res)
}

func (s *server) handleConfigApply(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.requireActor(w, r)
	if !ok {
		return
	}
	var req dto.PlanRequest
	if err := s.decodeJSON(w, r, &req, true); err != nil {
		s.writeError(w, r, err)
		return
	}
	res, err := s.deps.Writer.ApplyConfig(r.Context(), actor, req)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, res)
}

func (s *server) handleSettings(w http.ResponseWriter, r *http.Request) {
	view, err := s.deps.Reader.Settings(r.Context())
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, view)
}
