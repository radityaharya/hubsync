package sim

import (
	"strings"
	"testing"
)

func TestSimDB_FaultReportRatioPolicy(t *testing.T) {
	filled := func(n int) []FaultRecord {
		out := make([]FaultRecord, n)
		for i := range out {
			out[i] = FaultRecord{Kind: faultDropResponse, AtOp: i, Fired: true, Detail: "triggered"}
		}
		return out
	}
	withMissed := func(fired int, missed ...faultKind) []FaultRecord {
		out := filled(fired)
		for _, k := range missed {
			out = append(out, FaultRecord{Kind: k, AtOp: len(out), Fired: false, Detail: "missed"})
		}
		return out
	}

	tests := []struct {
		name          string
		records       []FaultRecord
		minRatio      float64
		wantViolation bool
		wantDetail    []string
	}{
		{
			name:          "below threshold fails with F0_fault_coverage",
			records:       withMissed(1, faultHoldTx, faultCutResponse, faultHoldTx),
			minRatio:      DefaultMinFiredRatio,
			wantViolation: true,
			wantDetail:    []string{"1/4", "ratio 0.25", "minimum 0.75", "missed kinds: [cut_response,hold_tx]"},
		},
		{
			name:          "at threshold passes",
			records:       withMissed(3, faultHoldTx),
			minRatio:      DefaultMinFiredRatio,
			wantViolation: false,
		},
		{
			name:          "single missed request fault is tolerated when ratio is fine",
			records:       withMissed(7, faultDropResponse),
			minRatio:      DefaultMinFiredRatio,
			wantViolation: false,
		},
		{
			name:          "all fired passes",
			records:       filled(4),
			minRatio:      DefaultMinFiredRatio,
			wantViolation: false,
		},
		{
			name:          "no planned faults passes",
			records:       nil,
			minRatio:      DefaultMinFiredRatio,
			wantViolation: false,
		},
		{
			name:          "ratio below custom threshold fails",
			records:       withMissed(3, faultPartition),
			minRatio:      0.9,
			wantViolation: true,
			wantDetail:    []string{"3/4", "minimum 0.90", "missed kinds: [partition]"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rep := &FaultReport{Records: tc.records}
			vs := rep.CoverageViolations(tc.minRatio)
			if !tc.wantViolation {
				if len(vs) != 0 {
					t.Fatalf("violations = %+v, want none", vs)
				}
				return
			}
			if len(vs) != 1 {
				t.Fatalf("violations = %+v, want 1", vs)
			}
			if vs[0].Invariant != "F0_fault_coverage" {
				t.Fatalf("violation invariant = %q, want F0_fault_coverage", vs[0].Invariant)
			}
			for _, want := range tc.wantDetail {
				if !strings.Contains(vs[0].Detail, want) {
					t.Errorf("violation detail %q does not contain %q", vs[0].Detail, want)
				}
			}
			// Detail carries counts and missed kinds only, never per-record text.
			if strings.Contains(vs[0].Detail, "Detail:") || strings.Contains(vs[0].Detail, "triggered") {
				t.Errorf("violation detail leaked record detail: %q", vs[0].Detail)
			}
		})
	}
}

func TestSimDB_FaultReportEnvPolicyAndSummary(t *testing.T) {
	records := []FaultRecord{
		{Kind: faultDropResponse, AtOp: 2, Target: 0, Fired: true, Detail: "armed drop_response POST /v1/push: triggered"},
		{Kind: faultHoldTx, AtOp: 5, Target: 1, Fired: false, Detail: "held tx opened at op 5 but not released"},
		{Kind: faultPartition, AtOp: 7, Target: 2, Fired: false, Detail: "partition: agent stopped"},
	}

	t.Run("below threshold", func(t *testing.T) {
		env := &dbEnv{
			cfg:    DBConfig{Seed: 11, MinFiredRatio: DefaultMinFiredRatio},
			faults: FaultReport{Records: records},
		}
		vs := env.faultViolations()
		if len(vs) != 1 || vs[0].Invariant != "F0_fault_coverage" {
			t.Fatalf("violations = %+v, want one F0_fault_coverage", vs)
		}
		for _, want := range []string{"1/3", "0.33", "0.75", "missed kinds: [hold_tx,partition]"} {
			if !strings.Contains(vs[0].Detail, want) {
				t.Errorf("detail %q does not contain %q", vs[0].Detail, want)
			}
		}
		for _, forbidden := range []string{"POST /v1/push", "held tx opened", "partition: agent"} {
			if strings.Contains(vs[0].Detail, forbidden) {
				t.Errorf("detail %q leaked record detail %q", vs[0].Detail, forbidden)
			}
		}
		res := Result{Seed: 11}
		env.fillFaultResult(&res)
		if res.FaultsFired != 1 || res.FaultsPlanned != 3 {
			t.Fatalf("fault counts = %d/%d, want 1/3", res.FaultsFired, res.FaultsPlanned)
		}
		if got := strings.Join(res.FaultsMissed, ","); got != "hold_tx,partition" {
			t.Fatalf("FaultsMissed = %v, want [hold_tx partition]", res.FaultsMissed)
		}
		if len(res.Faults) != 3 || !res.Faults[0].Fired || res.Faults[1].Fired {
			t.Fatalf("Faults = %+v, want copied per-record report", res.Faults)
		}
		if got, want := env.faultSummaryLine(), "seed=11 faults fired=1/3 missed=[hold_tx,partition]"; got != want {
			t.Fatalf("summary = %q, want %q", got, want)
		}
	})

	t.Run("at threshold", func(t *testing.T) {
		atThreshold := []FaultRecord{
			{Kind: faultDropResponse, AtOp: 1, Fired: true, Detail: "triggered"},
			{Kind: faultDuplicateRequest, AtOp: 2, Fired: true, Detail: "triggered"},
			{Kind: faultCutResponse, AtOp: 3, Fired: true, Detail: "triggered"},
			{Kind: faultHoldTx, AtOp: 4, Fired: false, Detail: "not released"},
		}
		env := &dbEnv{
			cfg:    DBConfig{Seed: 12, MinFiredRatio: DefaultMinFiredRatio},
			faults: FaultReport{Records: atThreshold},
		}
		if vs := env.faultViolations(); len(vs) != 0 {
			t.Fatalf("violations = %+v, want none at threshold", vs)
		}
		res := Result{}
		env.fillFaultResult(&res)
		if res.FaultsFired != 3 || res.FaultsPlanned != 4 {
			t.Fatalf("fault counts = %d/%d, want 3/4", res.FaultsFired, res.FaultsPlanned)
		}
		if got, want := env.faultSummaryLine(), "seed=12 faults fired=3/4 missed=[hold_tx]"; got != want {
			t.Fatalf("summary = %q, want %q", got, want)
		}
	})
}
