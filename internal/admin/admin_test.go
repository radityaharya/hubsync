package admin

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestAdmin_GenerateToken_Deterministic(t *testing.T) {
	src := make([]byte, 32)
	for i := range src {
		src[i] = byte(i)
	}

	token, hash, err := generateToken(bytes.NewReader(src))
	if err != nil {
		t.Fatalf("generateToken: %v", err)
	}
	const wantToken = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
	if token != wantToken {
		t.Errorf("token = %q, want %q", token, wantToken)
	}
	if len(token) != 43 {
		t.Errorf("token length = %d, want 43", len(token))
	}

	sum := sha256.Sum256([]byte(wantToken))
	const wantHash = "ea866a757e4c38babfa8127cbe9a409d3e1f93a00ff1488ff735fcf917afffd0"
	if got := hex.EncodeToString(hash); got != wantHash {
		t.Errorf("hash = %s, want %s", got, wantHash)
	}
	if !bytes.Equal(hash, sum[:]) {
		t.Errorf("hash does not match sha256(token)")
	}
}

func TestAdmin_GenerateToken_ShortReader(t *testing.T) {
	if _, _, err := generateToken(bytes.NewReader([]byte{1, 2, 3})); err == nil {
		t.Fatal("generateToken with short reader: want error")
	}
}

func TestAdmin_HashToken(t *testing.T) {
	const tok = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	got := hex.EncodeToString(hashToken(tok))
	const want = "a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e"
	if got != want {
		t.Errorf("hash = %s, want %s", got, want)
	}
}

func TestAdmin_ValidateNode(t *testing.T) {
	tests := []struct {
		name    string
		nodeID  string
		group   string
		wantErr bool
	}{
		{name: "hub node hub", nodeID: "hub", group: "hub", wantErr: false},
		{name: "store node", nodeID: "store1", group: "store", wantErr: false},
		{name: "store dash underscore", nodeID: "store-1_a", group: "store", wantErr: false},
		{name: "hub group wrong node", nodeID: "store1", group: "hub", wantErr: true},
		{name: "store group hub node", nodeID: "hub", group: "store", wantErr: true},
		{name: "unknown group", nodeID: "store1", group: "other", wantErr: true},
		{name: "empty node", nodeID: "", group: "store", wantErr: true},
		{name: "uppercase node", nodeID: "Store1", group: "store", wantErr: true},
		{name: "leading dash", nodeID: "-store", group: "store", wantErr: true},
		{name: "too long", nodeID: string(bytes.Repeat([]byte("a"), 64)), group: "store", wantErr: true},
		{name: "63 chars", nodeID: "a" + string(bytes.Repeat([]byte("b"), 62)), group: "store", wantErr: false},
		{name: "bad char", nodeID: "store.1", group: "store", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateNode(tc.nodeID, tc.group)
			if tc.wantErr && err == nil {
				t.Fatalf("validateNode(%q, %q) = nil, want error", tc.nodeID, tc.group)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("validateNode(%q, %q) = %v, want nil", tc.nodeID, tc.group, err)
			}
		})
	}
}
