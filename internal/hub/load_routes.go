package hub

import "github.com/go-chi/chi/v5"

// registerLoadRoutes registers the snapshot load endpoints: POST
// /v1/load/begin, POST /v1/load/finish and GET /v1/load/{table}.
func (s *Server) registerLoadRoutes(r chi.Router) {
	r.Post("/load/begin", s.handleLoadBegin)
	r.Post("/load/finish", s.handleLoadFinish)
	r.Get("/load/{table}", s.handleLoadTable)
}
