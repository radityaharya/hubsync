package hub

import "github.com/go-chi/chi/v5"

// registerPullRoutes registers GET /v1/pull and POST /v1/ack (task M2-pull owns this file).
func (s *Server) registerPullRoutes(r chi.Router) {
	r.Get("/pull", s.handlePull)
	r.Post("/ack", s.handleAck)
}
