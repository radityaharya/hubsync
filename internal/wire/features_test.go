package wire

import "testing"

func TestHasFeature(t *testing.T) {
	for _, tc := range []struct {
		list string
		want bool
	}{
		{"", false}, {"epoch", true}, {"a, epoch", true}, {"a,epoch,b", true}, {"epochs", false}, {"xepoch", false},
	} {
		if got := HasFeature(tc.list, FeatureEpoch); got != tc.want {
			t.Errorf("HasFeature(%q) = %v, want %v", tc.list, got, tc.want)
		}
	}
}
