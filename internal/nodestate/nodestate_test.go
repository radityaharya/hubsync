package nodestate

import (
	"errors"
	"testing"
)

func TestParse(t *testing.T) {
	for _, want := range []State{NeedsLoad, Loading, Active, Blocked, Disabled} {
		got, err := Parse(string(want))
		if err != nil {
			t.Fatalf("Parse(%q): %v", want, err)
		}
		if got != want {
			t.Fatalf("Parse(%q) = %q", want, got)
		}
	}
	for _, bad := range []string{"", "paused", "decommissioned", "Active"} {
		if _, err := Parse(bad); !errors.Is(err, ErrInvalidState) {
			t.Errorf("Parse(%q) err = %v, want ErrInvalidState", bad, err)
		}
	}
}

func TestCanTransition(t *testing.T) {
	allowed := [][2]State{
		{NeedsLoad, Loading},
		{NeedsLoad, Disabled},
		{NeedsLoad, Decommissioned},
		{Loading, Active},
		{Loading, NeedsLoad},
		{Active, NeedsLoad},
		{Active, Disabled},
		{Active, Blocked},
		{Active, Decommissioned},
		{Blocked, NeedsLoad},
		{Blocked, Disabled},
		{Blocked, Decommissioned},
		{Disabled, NeedsLoad},
		{Disabled, Active},
		{Disabled, Decommissioned},
		{Active, Active},
		{Disabled, Disabled},
		{Decommissioned, Decommissioned},
	}
	for _, pair := range allowed {
		if err := Transition(pair[0], pair[1]); err != nil {
			t.Errorf("Transition(%s, %s) = %v, want nil", pair[0], pair[1], err)
		}
	}

	denied := [][2]State{
		{Disabled, Blocked},
		{Disabled, Loading},
		{Loading, Disabled},
		{Loading, Decommissioned},
		{Blocked, Active},
		{Active, Loading},
		{NeedsLoad, Active},
		{Decommissioned, Active},
		{Decommissioned, Disabled},
		{State("bogus"), NeedsLoad},
	}
	for _, pair := range denied {
		if err := Transition(pair[0], pair[1]); !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("Transition(%s, %s) err = %v, want ErrInvalidTransition", pair[0], pair[1], err)
		}
	}
}
