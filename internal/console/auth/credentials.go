package auth

import (
	"crypto/pbkdf2"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// passwordLength is the length of a generated first-run/reset password.
	passwordLength = 20
	// saltBytes is the size of the random PBKDF2 salt.
	saltBytes = 16
	// keyBytes is the size of the derived PBKDF2 key.
	keyBytes = 32
	// pbkdf2Iterations is the exact iteration count in the v1 hash format.
	pbkdf2Iterations = 600000
	// minPasswordRunes is the minimum length of a changed password.
	minPasswordRunes = 12
	// maxUsernameLen matches the stored credential username rule.
	maxUsernameLen = 32
)

// passwordAlphabet excludes look-alike characters 0, O, 1, l and I.
var passwordAlphabet = []byte("ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789")

// credentials is the parsed hs_meta console_admin value:
// v1|<username>|<salt hex 16 bytes>|<iterations>|<pbkdf2-sha256 hex 32 bytes>.
type credentials struct {
	Username string
	Salt     []byte
	Iter     int
	Hash     []byte
}

func newPassword(r io.Reader) (string, error) {
	if r == nil {
		return "", errors.New("console auth: nil random source")
	}
	limit := 256 - 256%len(passwordAlphabet)
	out := make([]byte, passwordLength)
	var one [1]byte
	for i := range out {
		for {
			if _, err := io.ReadFull(r, one[:]); err != nil {
				return "", fmt.Errorf("console auth: read password randomness: %w", err)
			}
			if int(one[0]) < limit {
				out[i] = passwordAlphabet[int(one[0])%len(passwordAlphabet)]
				break
			}
		}
	}
	return string(out), nil
}

func newSalt(r io.Reader) ([]byte, error) {
	if r == nil {
		return nil, errors.New("console auth: nil random source")
	}
	salt := make([]byte, saltBytes)
	if _, err := io.ReadFull(r, salt); err != nil {
		return nil, fmt.Errorf("console auth: read salt randomness: %w", err)
	}
	return salt, nil
}

func deriveKey(password string, salt []byte) ([]byte, error) {
	key, err := pbkdf2.Key(sha256.New, password, salt, pbkdf2Iterations, keyBytes)
	if err != nil {
		return nil, fmt.Errorf("console auth: derive key: %w", err)
	}
	return key, nil
}

func formatCredentials(username string, salt, hash []byte) string {
	return "v1|" + username + "|" + hex.EncodeToString(salt) + "|" + strconv.Itoa(pbkdf2Iterations) + "|" + hex.EncodeToString(hash)
}

func parseCredentials(value string) (credentials, error) {
	parts := strings.Split(value, "|")
	if len(parts) != 5 {
		return credentials{}, fmt.Errorf("console auth: credentials: %d fields, want 5", len(parts))
	}
	if parts[0] != "v1" {
		return credentials{}, fmt.Errorf("console auth: credentials: unsupported version %q", parts[0])
	}
	username := parts[1]
	if !validUsername(username) {
		return credentials{}, errors.New("console auth: credentials: invalid username")
	}
	salt, err := hex.DecodeString(parts[2])
	if err != nil {
		return credentials{}, fmt.Errorf("console auth: credentials: salt: %w", err)
	}
	if len(salt) != saltBytes {
		return credentials{}, fmt.Errorf("console auth: credentials: salt length %d, want %d", len(salt), saltBytes)
	}
	iter, err := strconv.Atoi(parts[3])
	if err != nil {
		return credentials{}, fmt.Errorf("console auth: credentials: iterations: %w", err)
	}
	if iter != pbkdf2Iterations {
		return credentials{}, fmt.Errorf("console auth: credentials: iterations %d, want %d", iter, pbkdf2Iterations)
	}
	hash, err := hex.DecodeString(parts[4])
	if err != nil {
		return credentials{}, fmt.Errorf("console auth: credentials: hash: %w", err)
	}
	if len(hash) != keyBytes {
		return credentials{}, fmt.Errorf("console auth: credentials: hash length %d, want %d", len(hash), keyBytes)
	}
	return credentials{Username: username, Salt: salt, Iter: iter, Hash: hash}, nil
}

// verifyCredentials derives the key with the stored salt and compares both the
// password and the username in constant time.
func verifyCredentials(c credentials, username, password string) bool {
	derived, err := deriveKey(password, c.Salt)
	if err != nil {
		return false
	}
	hashOK := subtle.ConstantTimeCompare(derived, c.Hash) == 1
	userOK := subtle.ConstantTimeCompare([]byte(username), []byte(c.Username)) == 1
	return hashOK && userOK
}

// burnPasswordCheck runs one full PBKDF2 derivation so an unknown username
// costs the same as a wrong password.
func burnPasswordCheck(password string) {
	salt := make([]byte, saltBytes)
	_, _ = pbkdf2.Key(sha256.New, password, salt, pbkdf2Iterations, keyBytes)
}

func validUsername(s string) bool {
	if len(s) == 0 || len(s) > maxUsernameLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

func validNewPassword(password, username string) bool {
	if utf8.RuneCountInString(password) < minPasswordRunes {
		return false
	}
	if password == username {
		return false
	}
	return true
}
