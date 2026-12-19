package wire

import "strings"

// HeaderFeatures is the request header in which a peer lists the optional wire
// features it understands, comma separated. A sender emits an optional header
// field only to a peer that listed it, so a fleet can be upgraded one node at a
// time (docs/runbooks/upgrade.md).
const HeaderFeatures = "X-Hubsync-Features"

// FeatureEpoch: the peer accepts and enforces the batch header "epoch" field.
const FeatureEpoch = "epoch"

// HasFeature reports whether the comma separated list names feature.
func HasFeature(list, feature string) bool {
	for _, f := range strings.Split(list, ",") {
		if strings.TrimSpace(f) == feature {
			return true
		}
	}
	return false
}
