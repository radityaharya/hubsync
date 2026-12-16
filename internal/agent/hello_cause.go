package agent

import (
	"errors"
	"time"

	"hubsync/internal/wire"
)

// helloBodyRejectedMsg is the message a hub sends when it cannot decode the
// hello body (internal/hub/hello.go). A hub from before D-027 decodes strictly
// and rejects the agent's telemetry object with exactly this 400.
const helloBodyRejectedMsg = "invalid hello body"

// causeLogInterval is the minimum time between WARN lines for one distinct
// cause of hello failures.
const causeLogInterval = time.Minute

// ErrHubRejectedHello marks a hello the hub refused because it cannot read the
// body this agent sends.
var ErrHubRejectedHello = errors.New("hub rejected hello")

// helloRejectedError is the operator-facing form of a rejected hello body. It
// still matches wire.ErrBadBatch through Unwrap.
type helloRejectedError struct{ cause error }

func (e *helloRejectedError) Error() string {
	return "hub rejected hello: it does not accept this agent's hello body; " +
		"the hub is probably older than this agent, upgrade the hub first (docs/runbooks/upgrade.md)"
}

func (e *helloRejectedError) Unwrap() []error { return []error{ErrHubRejectedHello, e.cause} }

// helloRejectedError turns a 400 "invalid hello body" into an error that names
// the cause and the fix. Every other error is returned unchanged. The message
// never includes the request body or the token.
func helloRejectedErrorFor(err error) error {
	var we *wire.Error
	if errors.As(err, &we) && errors.Is(err, wire.ErrBadBatch) && we.Msg == helloBodyRejectedMsg {
		return &helloRejectedError{cause: err}
	}
	return err
}

// allowCauseLog reports whether a WARN for cause may be written now: at most
// one per cause per causeLogInterval. Only the Run goroutine calls it.
func (a *Agent) allowCauseLog(cause string) bool {
	now := a.clock.Now()
	if last, ok := a.causeLogged[cause]; ok && now.Sub(last) < causeLogInterval {
		return false
	}
	if a.causeLogged == nil {
		a.causeLogged = make(map[string]time.Time)
	}
	a.causeLogged[cause] = now
	return true
}
