package hub

import "github.com/go-chi/chi/v5"

// registerLoadRoutes registers GET /v1/load/{table} (task M2-load owns this file).
func (s *Server) registerLoadRoutes(_ chi.Router) {}
