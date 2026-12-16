package console

import (
	"context"
	"fmt"
	"net/http"
	"sort"

	"github.com/go-chi/chi/v5"

	"hubsync/internal/console/dto"
)

// Route is one method and URL pattern registered by the console router.
type Route struct {
	Method  string
	Pattern string // chi pattern, e.g. /console/api/spokes/{id}
}

// Routes lists every method and pattern the console router serves, read from
// the router itself (not from a hand-kept table). Security tests build their
// attack table from it so a newly added route cannot escape the checks.
func Routes(o Options) ([]Route, error) {
	s := newServer(Deps{Auth: walkAuth{}}, o)
	var out []Route
	err := chi.Walk(s.routes().(chi.Routes), func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		out = append(out, Route{Method: method, Pattern: route})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("console: walk routes: %w", err)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Pattern != out[j].Pattern {
			return out[i].Pattern < out[j].Pattern
		}
		return out[i].Method < out[j].Method
	})
	return out, nil
}

// walkAuth only exists so the router can be built for Routes.
type walkAuth struct{}

func (walkAuth) Login(context.Context, http.ResponseWriter, *http.Request, dto.LoginRequest) error {
	return nil
}
func (walkAuth) Logout(http.ResponseWriter, *http.Request)  {}
func (walkAuth) Require(next http.Handler) http.Handler     { return next }
func (walkAuth) Current(*http.Request) (string, bool, bool) { return "", false, false }
func (walkAuth) ChangeCredentials(context.Context, http.ResponseWriter, *http.Request, dto.CredentialsRequest) error {
	return nil
}
