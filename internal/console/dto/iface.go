package dto

import (
	"context"
	"net/http"
	"time"
)

// Reader produces every read-only view of the console. The implementation is
// internal/console/store (Reader). Methods must be safe for concurrent use and
// must never return secrets or row values other than ColumnCompare.
type Reader interface {
	Overview(ctx context.Context, r Range) (Overview, error)
	Performance(ctx context.Context, r Range) (Performance, error)
	Spokes(ctx context.Context, q SpokeQuery) (SpokesPage, error)
	SpokeDetail(ctx context.Context, id string) (SpokeDetail, error) // ErrNotFound when unknown
	Errors(ctx context.Context) (ErrorsPage, error)
	Conflicts(ctx context.Context, q ConflictQuery) (ConflictsPage, error)
	Config(ctx context.Context) (ConfigState, error)
	Settings(ctx context.Context) (SettingsView, error)
	Build(ctx context.Context) (Build, error)
	Health(ctx context.Context) Health
}

// Writer performs every change the console can make. The implementation is
// internal/console/store (Writer) and delegates to internal/admin so the
// console and the CLI share one code path. actor is the console username and
// is recorded in logs and in hs_meta where the CLI records "by".
type Writer interface {
	CreateSpoke(ctx context.Context, actor string, req NewSpokeRequest, publicURL string) (NewSpokeResult, error)
	PauseSpoke(ctx context.Context, actor, id string) error  // status disabled
	ResumeSpoke(ctx context.Context, actor, id string) error // status active, or needs_load if it never loaded
	ReloadSpoke(ctx context.Context, actor, id string) error // admin node reload
	RotateToken(ctx context.Context, actor, id string) (RotateResult, error)
	RemoveSpoke(ctx context.Context, actor, id string, confirm bool) error // disables and deletes hub-side state; needs confirm
	RetryBatch(ctx context.Context, actor, batchID string) error
	SkipBatch(ctx context.Context, actor, batchID string, confirm bool) error // needs confirm
	PlanConfig(ctx context.Context, req PlanRequest) (PlanResult, error)
	ApplyConfig(ctx context.Context, actor string, req PlanRequest) (PlanResult, error)
}

// SpokeQuery filters the spoke list.
type SpokeQuery struct {
	Filter string // all | failing | behind | disconnected | old_agent
	Search string // matches id, zone or tag, case-insensitive
	Zone   string
	Limit  int // default 50, max 500
	Offset int
}

// ConflictQuery filters the conflict list.
type ConflictQuery struct {
	Table  string
	Origin string
	Limit  int   // default 50, max 200
	Before int64 // keyset: ids below this
	Range  Range
}

// Sentinel errors the HTTP layer maps to status codes.
var (
	ErrNotFound = errorString("not found")             // 404 not_found
	ErrInvalid  = errorString("invalid input")         // 400 bad_request
	ErrConflict = errorString("conflict")              // 409 conflict
	ErrConfirm  = errorString("confirmation required") // 409 conflict with message "confirm"
)

type errorString string

func (e errorString) Error() string { return string(e) }

// Authenticator is the console login system (internal/console/auth). Sessions
// are signed cookies; every state-changing request must carry the header
// X-Hubsync-Console: 1 (CSRF guard on top of SameSite=Strict).
type Authenticator interface {
	// Login checks the credentials and, on success, sets the session cookie.
	// Errors: ErrUnauthorized (wrong username or password, same message for
	// both), ErrThrottled (too many attempts; the HTTP layer sends Retry-After).
	Login(ctx context.Context, w http.ResponseWriter, r *http.Request, req LoginRequest) error
	// Logout clears the cookie.
	Logout(w http.ResponseWriter, r *http.Request)
	// Require wraps a handler: 401 without a valid session, 403 when a
	// state-changing method lacks the CSRF header. Handlers read the user with Current.
	Require(next http.Handler) http.Handler
	// Current returns the logged-in user of a request that passed Require.
	Current(r *http.Request) (username string, mustChange bool, ok bool)
	// ChangeCredentials verifies CurrentPassword, stores the new credentials,
	// invalidates every other session and sets a fresh cookie on w.
	ChangeCredentials(ctx context.Context, w http.ResponseWriter, r *http.Request, req CredentialsRequest) error
}

// FleetSnapshot is one sample of the whole fleet, produced by the Reader and
// kept by the History (internal/console/sampler).
type FleetSnapshot struct {
	At            time.Time
	ConfigVersion int64
	Spokes        []SpokeSample
}

// SpokeSample is one spoke inside a FleetSnapshot.
type SpokeSample struct {
	ID                string
	Zone              string
	State             string
	LagSeconds        float64  // worst of the two directions
	LagSendSeconds    *float64 // spoke to hub; nil when unknown
	LagReceiveSeconds float64  // hub to spoke
	WaitingToHub      *int64
	WaitingToSpoke    int64
}

// History keeps the time series the hub does not store in Postgres. It is in
// memory, bounded (7 days at coarser resolution for older data) and restarts
// empty with the hub; Since says how far back it really goes.
type History interface {
	Record(s FleetSnapshot)
	Since() time.Time // zero when empty
	// Lag is the fleet median and p99 lag per bucket.
	Lag(r Range) (median, p99 []Point)
	// Counts is the number of failing and of behind spokes per bucket.
	Counts(r Range) (failing, behind []Point)
	// SpokeLag is one spoke: total (worst direction), send and receive series.
	SpokeLag(id string, r Range) (total, send, receive []Point)
	// Annotations are config version changes and spokes that started failing.
	Annotations(r Range) []Annotation
}

// ErrUnauthorized and ErrThrottled are the login failures.
var (
	ErrUnauthorized = errorString("unauthorized")      // 401 unauthorized
	ErrThrottled    = errorString("too many attempts") // 429 busy
)
