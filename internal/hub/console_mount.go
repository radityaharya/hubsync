package hub

import (
	"net/http"

	"github.com/go-chi/chi/v5"
)

// mountAdminExtra adds the optional console handler to the admin router at
// /console and /console/* and redirects GET / to /console/. Existing admin
// routes (/healthz, /readyz, /metrics) stay unchanged; when extra is nil the
// admin router is left exactly as before.
func mountAdminExtra(r chi.Router, extra http.Handler) {
	if extra == nil {
		return
	}
	r.Get("/", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/console/", http.StatusFound)
	})
	r.Handle("/console", extra)
	r.Handle("/console/*", extra)
}
