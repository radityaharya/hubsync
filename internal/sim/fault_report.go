package sim

import (
	"fmt"
	"sort"
	"strings"
)

// DefaultMinFiredRatio is the default minimum fraction of planned faults that
// must actually fire for a seed to pass. A single missed request fault is
// tolerated when the overall ratio is still at or above it.
const DefaultMinFiredRatio = 0.75

// FaultRecord is one planned fault and whether it had its intended effect.
type FaultRecord struct {
	Kind   faultKind
	AtOp   int
	Target int
	Fired  bool
	Detail string
}

// FaultReport is the per-seed record of every planned fault.
type FaultReport struct {
	Records []FaultRecord
}

// Planned returns the number of planned faults.
func (r *FaultReport) Planned() int {
	if r == nil {
		return 0
	}
	return len(r.Records)
}

// Fired returns the number of planned faults that had their intended effect.
func (r *FaultReport) Fired() int {
	if r == nil {
		return 0
	}
	n := 0
	for _, rec := range r.Records {
		if rec.Fired {
			n++
		}
	}
	return n
}

// MissedKinds returns the unique missed fault kinds in sorted order.
func (r *FaultReport) MissedKinds() []string {
	if r == nil {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	for _, rec := range r.Records {
		if rec.Fired {
			continue
		}
		k := string(rec.Kind)
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// CoverageViolations returns an F0_fault_coverage violation when the ratio of
// fired faults to planned faults is below minRatio. The detail carries only
// counts and missed kinds, never row contents.
func (r *FaultReport) CoverageViolations(minRatio float64) []Violation {
	planned := r.Planned()
	if planned == 0 || minRatio <= 0 {
		return nil
	}
	fired := r.Fired()
	ratio := float64(fired) / float64(planned)
	if ratio >= minRatio {
		return nil
	}
	return []Violation{{
		Invariant: "F0_fault_coverage",
		Detail: fmt.Sprintf("fired %d/%d (ratio %.2f) below minimum %.2f; missed kinds: [%s]",
			fired, planned, ratio, minRatio, strings.Join(r.MissedKinds(), ",")),
	}}
}

// SummaryLine renders the per-seed fault summary without row contents.
func (r *FaultReport) SummaryLine(seed Seed) string {
	return fmt.Sprintf("seed=%d faults fired=%d/%d missed=[%s]",
		seed, r.Fired(), r.Planned(), strings.Join(r.MissedKinds(), ","))
}
