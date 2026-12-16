package auth

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func seqReader(start byte) io.Reader {
	b := make([]byte, 32)
	for i := range b {
		b[i] = start + byte(i)
	}
	return bytes.NewReader(b)
}

func TestM4Security_NewToken_Shape(t *testing.T) {
	plain, hash, err := NewToken(seqReader(0))
	if err != nil {
		t.Fatalf("NewToken: %v", err)
	}
	if len(plain) != TokenLen {
		t.Fatalf("token length = %d, want %d", len(plain), TokenLen)
	}
	if strings.ContainsAny(plain, "+/=") {
		t.Fatalf("token %q is not URL-safe base64 without padding", plain)
	}
	const want = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
	if plain != want {
		t.Fatalf("token = %q, want %q", plain, want)
	}
	sum := sha256.Sum256([]byte(plain))
	if !bytes.Equal(hash, sum[:]) {
		t.Fatalf("hash = %x, want sha256(token) %x", hash, sum[:])
	}
	if !bytes.Equal(hash, HashToken(plain)) {
		t.Fatalf("NewToken hash differs from HashToken")
	}
}

func TestM4Security_NewToken_EntropySourceInjected(t *testing.T) {
	a, _, err := NewToken(seqReader(0))
	if err != nil {
		t.Fatalf("NewToken(a): %v", err)
	}
	b, _, err := NewToken(seqReader(64))
	if err != nil {
		t.Fatalf("NewToken(b): %v", err)
	}
	if a == b {
		t.Fatalf("different entropy produced the same token %q", a)
	}
	if _, _, err := NewToken(nil); err == nil {
		t.Fatal("NewToken(nil) = nil error, want error")
	}
	if _, _, err := NewToken(failingReader{}); err == nil {
		t.Fatal("NewToken(failingReader) = nil error, want error")
	}
	if _, _, err := NewToken(bytes.NewReader([]byte{1, 2, 3})); err == nil {
		t.Fatal("short entropy source = nil error, want error")
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("boom") }

func TestM4Security_HashToken_Compat(t *testing.T) {
	const token = "tok"
	got := HashToken(token)
	sum := sha256.Sum256([]byte(token))
	if !bytes.Equal(got, sum[:]) {
		t.Fatalf("HashToken = %x, want %x", got, sum[:])
	}
	if len(HashToken("")) != 32 {
		t.Fatalf("empty token hash length = %d, want 32", len(HashToken("")))
	}
}

func TestM4Security_PrevKey(t *testing.T) {
	if got := PrevKey("store-017"); got != "token_prev:store-017" {
		t.Fatalf("PrevKey = %q, want token_prev:store-017", got)
	}
}

func TestM4Security_PreviousFormatParse(t *testing.T) {
	hash := bytes.Repeat([]byte{0xab}, 32)
	utc := time.Date(2026, 12, 17, 10, 11, 12, 123456789, time.UTC)
	got := FormatPrevious(hash, utc)
	wantPrefix := hex.EncodeToString(hash) + "|2026-12-17T10:11:12.123456789Z"
	if got != wantPrefix {
		t.Fatalf("FormatPrevious = %q, want %q", got, wantPrefix)
	}

	// Non-UTC input is formatted in UTC.
	loc := time.FixedZone("x", 2*3600)
	got2 := FormatPrevious(hash, utc.In(loc))
	if got2 != got {
		t.Fatalf("FormatPrevious(non-UTC) = %q, want %q", got2, got)
	}

	entry, err := ParsePrevious(got)
	if err != nil {
		t.Fatalf("ParsePrevious: %v", err)
	}
	if !bytes.Equal(entry.Hash, hash) {
		t.Fatalf("parsed hash = %x, want %x", entry.Hash, hash)
	}
	if !entry.Expires.Equal(utc) {
		t.Fatalf("parsed expiry = %v, want %v", entry.Expires, utc)
	}
	if entry.Expires.Location() != time.UTC {
		t.Fatalf("parsed expiry location = %v, want UTC", entry.Expires.Location())
	}

	// RFC3339 without fractional seconds is also accepted.
	noFrac := hex.EncodeToString(hash) + "|2026-12-17T10:11:12Z"
	e2, err := ParsePrevious(noFrac)
	if err != nil {
		t.Fatalf("ParsePrevious no fraction: %v", err)
	}
	if !e2.Expires.Equal(time.Date(2026, 12, 17, 10, 11, 12, 0, time.UTC)) {
		t.Fatalf("no-fraction expiry = %v", e2.Expires)
	}
}

func TestM4Security_PreviousParse_Invalid(t *testing.T) {
	goodHash := strings.Repeat("ab", 32)
	cases := []struct {
		name  string
		value string
	}{
		{"empty", ""},
		{"no separator", goodHash},
		{"empty hash", "|2026-12-17T10:00:00Z"},
		{"empty expiry", goodHash + "|"},
		{"too many separators", goodHash + "|2026-12-17T10:00:00Z|x"},
		{"non-hex hash", strings.Repeat("zz", 32) + "|2026-12-17T10:00:00Z"},
		{"short hash", "abcd|2026-12-17T10:00:00Z"},
		{"long hash", goodHash + "ab|2026-12-17T10:00:00Z"},
		{"bad expiry", goodHash + "|not-a-time"},
		{"expiry without zone", goodHash + "|2026-12-17T10:00:00"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParsePrevious(tc.value); err == nil {
				t.Fatalf("ParsePrevious(%q) = nil error, want error", tc.value)
			}
		})
	}
}

func TestM4Security_PreviousValid(t *testing.T) {
	exp := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	entry := PreviousToken{Hash: bytes.Repeat([]byte{1}, 32), Expires: exp}
	cases := []struct {
		name string
		now  time.Time
		want bool
	}{
		{"before expiry", exp.Add(-time.Second), true},
		{"one nanosecond before", exp.Add(-time.Nanosecond), true},
		{"exactly at expiry", exp, false},
		{"after expiry", exp.Add(time.Second), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := entry.ValidAt(tc.now); got != tc.want {
				t.Fatalf("ValidAt(%v) = %v, want %v", tc.now, got, tc.want)
			}
		})
	}
}

// TestSec_TokenNotMalleable pins that the token is hashed as text and never
// base64-decoded: every one of the 64 possible last characters yields a
// different hash, so the unused trailing bits of the 43rd character cannot
// produce a second valid spelling of one token.
func TestSec_TokenNotMalleable(t *testing.T) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	plain, hash, err := NewToken(bytes.NewReader(bytes.Repeat([]byte{0x5a}, TokenBytes)))
	if err != nil {
		t.Fatalf("NewToken: %v", err)
	}
	for i := 0; i < len(alphabet); i++ {
		variant := plain[:len(plain)-1] + string(alphabet[i])
		same := bytes.Equal(HashToken(variant), hash)
		if (variant == plain) != same {
			t.Errorf("variant %q: hash equal = %v, want %v", variant, same, variant == plain)
		}
	}
}
