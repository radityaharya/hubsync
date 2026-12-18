// Package auth implements node API token generation, hashing and the
// previous-token grace encoding used by hub authentication and rotation.
package auth

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

const (
	// TokenLen is the length of a base64url-encoded 32-byte API token.
	TokenLen = 43
	// TokenBytes is the random entropy in a token.
	TokenBytes = 32
	// PrevKeyPrefix prefixes the hs_meta key holding a node's previous token.
	PrevKeyPrefix = "token_prev:"
	// RotatedKeyPrefix prefixes the hs_meta key recording the last rotation time.
	RotatedKeyPrefix = "token_rotated:"
	// LastUsedKeyPrefix prefixes the hs_meta key recording the last successful
	// token authentication time.
	LastUsedKeyPrefix = "token_last_used:"
)

// HashToken returns the sha256 of the token text. This is the value stored in
// hs_node.token_hash and in the previous-token hs_meta entry.
func HashToken(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

// NewToken reads TokenBytes from r and returns the URL-safe base64 token
// without padding and its sha256 hash. It never uses a non-injectable source.
func NewToken(r io.Reader) (plain string, hash []byte, err error) {
	if r == nil {
		return "", nil, errors.New("auth: nil random source")
	}
	var b [TokenBytes]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return "", nil, fmt.Errorf("auth: read token randomness: %w", err)
	}
	plain = base64.RawURLEncoding.EncodeToString(b[:])
	return plain, HashToken(plain), nil
}

// PrevKey returns the hs_meta key for nodeID's previous token grace entry.
func PrevKey(nodeID string) string {
	return PrevKeyPrefix + nodeID
}

// RotatedKey returns the hs_meta key holding nodeID's last token rotation time.
func RotatedKey(nodeID string) string {
	return RotatedKeyPrefix + nodeID
}

// LastUsedKey returns the hs_meta key holding nodeID's last token use time.
func LastUsedKey(nodeID string) string {
	return LastUsedKeyPrefix + nodeID
}

// PreviousToken is a parsed previous-token grace entry.
type PreviousToken struct {
	Hash    []byte
	Expires time.Time
}

// ValidAt reports whether the previous token is still inside its grace
// window. A token is valid exactly while now is before Expires.
func (p PreviousToken) ValidAt(now time.Time) bool {
	return now.Before(p.Expires)
}

// FormatPrevious encodes hash and expires as "<hex sha256>|<RFC3339 UTC>".
func FormatPrevious(hash []byte, expires time.Time) string {
	return hex.EncodeToString(hash) + "|" + expires.UTC().Format(time.RFC3339Nano)
}

// ParsePrevious decodes the hs_meta previous-token value.
func ParsePrevious(value string) (PreviousToken, error) {
	hashHex, expiryStr, ok := strings.Cut(value, "|")
	if !ok {
		return PreviousToken{}, errors.New("auth: previous token: missing separator")
	}
	if strings.Contains(expiryStr, "|") {
		return PreviousToken{}, errors.New("auth: previous token: extra separator")
	}
	hash, err := hex.DecodeString(hashHex)
	if err != nil {
		return PreviousToken{}, fmt.Errorf("auth: previous token hash: %w", err)
	}
	if len(hash) != sha256.Size {
		return PreviousToken{}, fmt.Errorf("auth: previous token hash: length %d, want %d", len(hash), sha256.Size)
	}
	expires, err := time.Parse(time.RFC3339Nano, expiryStr)
	if err != nil {
		return PreviousToken{}, fmt.Errorf("auth: previous token expiry: %w", err)
	}
	return PreviousToken{Hash: hash, Expires: expires.UTC()}, nil
}
