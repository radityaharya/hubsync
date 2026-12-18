// Package nodestate defines the lifecycle state machine for hub nodes.
//
// The stored states are the hs_node.status values allowed by the schema. A
// decommissioned node is not stored: decommissioning removes its hs_node row
// and all hub-side state (console RemoveSpoke), which leaves it in the
// terminal Decommissioned state.
package nodestate

import (
	"errors"
	"fmt"
)

// State is one hs_node lifecycle state.
type State string

const (
	// NeedsLoad means the node must complete a snapshot load before syncing.
	NeedsLoad State = "needs_load"
	// Loading means a snapshot load is in progress.
	Loading State = "loading"
	// Active means the node is syncing normally.
	Active State = "active"
	// Blocked means an operator or failed batch has blocked the node.
	Blocked State = "blocked"
	// Disabled means an operator paused the node.
	Disabled State = "disabled"
	// Decommissioned is the terminal state after its hub rows are removed.
	// It is not a stored hs_node.status value.
	Decommissioned State = "decommissioned"
)

// ErrInvalidState is returned for a value that is not a known state.
var ErrInvalidState = errors.New("nodestate: invalid state")

// ErrInvalidTransition is returned when a transition is not allowed.
var ErrInvalidTransition = errors.New("nodestate: invalid transition")

// Parse validates a stored status and returns its State.
func Parse(s string) (State, error) {
	st := State(s)
	if !st.Stored() {
		return "", fmt.Errorf("%w: %q", ErrInvalidState, s)
	}
	return st, nil
}

// Stored reports whether s is a state that may be written to hs_node.status.
func (s State) Stored() bool {
	switch s {
	case NeedsLoad, Loading, Active, Blocked, Disabled:
		return true
	default:
		return false
	}
}

// Valid reports whether s is any known state, including the conceptual
// terminal Decommissioned state.
func (s State) Valid() bool {
	return s.Stored() || s == Decommissioned
}

// CanTransition reports whether moving from -> to is allowed by the lifecycle
// state machine. Same-state transitions are idempotent for stored states;
// Decommissioned is terminal.
func CanTransition(from, to State) bool {
	if !from.Valid() || !to.Valid() {
		return false
	}
	if from == Decommissioned {
		return to == Decommissioned
	}
	if from == to {
		return true
	}
	switch from {
	case NeedsLoad:
		return to == Loading || to == Disabled || to == Decommissioned
	case Loading:
		return to == Active || to == NeedsLoad || to == Blocked
	case Active:
		return to == NeedsLoad || to == Disabled || to == Blocked || to == Decommissioned
	case Blocked:
		return to == NeedsLoad || to == Disabled || to == Decommissioned
	case Disabled:
		return to == NeedsLoad || to == Active || to == Decommissioned
	default:
		return false
	}
}

// Transition validates the move from -> to.
func Transition(from, to State) error {
	if !CanTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return nil
}
