// Package auth is the Hubsync web console login system: generated first-run
// credentials, PBKDF2-SHA256 storage in hs_meta, signed session cookies with an
// epoch, the CSRF header guard and the in-memory login throttle.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"hubsync/internal/clock"
	"hubsync/internal/console/dto"
	"hubsync/internal/db"
	sqlfs "hubsync/sql"
)

const (
	metaKeyAdmin      = "console_admin"
	metaKeySessionKey = "console_session_key"
	metaKeyEpoch      = "console_session_epoch"
	metaKeyInitial    = "console_admin_initial"

	epochCacheTTL = 5 * time.Second
	csrfHeader    = "X-Hubsync-Console"
)

var (
	consoleAuthMetaGetSQL            = sqlfs.Must("console_auth_meta_get.sql")
	consoleAuthMetaInsertIfAbsentSQL = sqlfs.Must("console_auth_meta_insert_if_absent.sql")
	consoleAuthMetaUpsertSQL         = sqlfs.Must("console_auth_meta_upsert.sql")
	consoleAuthMetaDeleteSQL         = sqlfs.Must("console_auth_meta_delete.sql")
	consoleAuthEpochBumpSQL          = sqlfs.Must("console_auth_epoch_bump.sql")
)

// Options configures New. Zero fields use production defaults.
type Options struct {
	Clock        clock.Clock
	Rand         io.Reader
	Log          *slog.Logger
	SecureCookie func(*http.Request) bool
}

// Created is the result of EnsureCredentials. Password is set only when this
// call inserted the console_admin row.
type Created struct {
	Username string
	Password string
	Created  bool
}

// Auth implements dto.Authenticator.
type Auth struct {
	pool   *pgxpool.Pool
	clk    clock.Clock
	rand   io.Reader
	log    *slog.Logger
	secure func(*http.Request) bool

	throttle *throttle

	epochMu  sync.Mutex
	epochVal string
	epochAt  time.Time
	epochOK  bool
}

// New builds the console authenticator. Time, randomness, logging and the
// cookie Secure decision are injectable.
func New(pool *pgxpool.Pool, o Options) (*Auth, error) {
	if pool == nil {
		return nil, errors.New("console auth: nil pool")
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Rand == nil {
		o.Rand = rand.Reader
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Auth{
		pool:     pool,
		clk:      o.Clock,
		rand:     o.Rand,
		log:      o.Log,
		secure:   o.SecureCookie,
		throttle: newThrottle(),
	}, nil
}

func (a *Auth) now() time.Time { return a.clk.Now().UTC() }

func (a *Auth) getMeta(ctx context.Context, key string) (string, bool, error) {
	var value string
	err := a.pool.QueryRow(ctx, consoleAuthMetaGetSQL, key).Scan(&value)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("console auth: read hs_meta %s: %w", key, err)
	}
	return value, true, nil
}

func (a *Auth) randomHex(n int) (string, error) {
	if a.rand == nil {
		return "", errors.New("console auth: nil random source")
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(a.rand, b); err != nil {
		return "", fmt.Errorf("console auth: read randomness: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func decodeSessionKey(value string) ([]byte, error) {
	key, err := hex.DecodeString(strings.TrimSpace(value))
	if err != nil {
		return nil, fmt.Errorf("console auth: session key: %w", err)
	}
	if len(key) != keyBytes {
		return nil, fmt.Errorf("console auth: session key length %d, want %d", len(key), keyBytes)
	}
	return key, nil
}

func (a *Auth) sessionKey(ctx context.Context) ([]byte, error) {
	value, ok, err := a.getMeta(ctx, metaKeySessionKey)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("console auth: session key missing")
	}
	return decodeSessionKey(value)
}

func (a *Auth) freshEpoch(ctx context.Context) (string, error) {
	value, _, err := a.getMeta(ctx, metaKeyEpoch)
	if err != nil {
		return "", err
	}
	return value, nil
}

// cachedEpoch reads console_session_epoch with a 5 second in-memory cache.
func (a *Auth) cachedEpoch(ctx context.Context) (string, error) {
	now := a.now()
	a.epochMu.Lock()
	if a.epochOK {
		age := now.Sub(a.epochAt)
		if age >= 0 && age < epochCacheTTL {
			v := a.epochVal
			a.epochMu.Unlock()
			return v, nil
		}
	}
	a.epochMu.Unlock()

	value, err := a.freshEpoch(ctx)
	if err != nil {
		return "", err
	}
	a.epochMu.Lock()
	a.epochVal = value
	a.epochAt = now
	a.epochOK = true
	a.epochMu.Unlock()
	return value, nil
}

func (a *Auth) setCachedEpoch(value string) {
	a.epochMu.Lock()
	a.epochVal = value
	a.epochAt = a.now()
	a.epochOK = true
	a.epochMu.Unlock()
}

func (a *Auth) invalidateEpoch() {
	a.epochMu.Lock()
	a.epochOK = false
	a.epochMu.Unlock()
}

func (a *Auth) initialFlag(ctx context.Context) (bool, error) {
	value, ok, err := a.getMeta(ctx, metaKeyInitial)
	if err != nil {
		return false, err
	}
	return ok && value == "1", nil
}

// EnsureCredentials creates console_admin (user admin + generated password),
// console_session_key and console_session_epoch when absent. Only the call
// whose console_admin INSERT won returns Created.Created = true.
func (a *Auth) EnsureCredentials(ctx context.Context) (Created, error) {
	raw, found, err := a.getMeta(ctx, metaKeyAdmin)
	if err != nil {
		return Created{}, fmt.Errorf("console auth: ensure credentials: %w", err)
	}
	if found {
		if _, err := parseCredentials(raw); err != nil {
			return Created{}, fmt.Errorf("console auth: ensure credentials: stored credentials: %w", err)
		}
		keyVal, keyOK, err := a.getMeta(ctx, metaKeySessionKey)
		if err != nil {
			return Created{}, fmt.Errorf("console auth: ensure credentials: %w", err)
		}
		if keyOK {
			if _, err := decodeSessionKey(keyVal); err != nil {
				return Created{}, fmt.Errorf("console auth: ensure credentials: stored session key: %w", err)
			}
		}
		_, epochOK, err := a.getMeta(ctx, metaKeyEpoch)
		if err != nil {
			return Created{}, fmt.Errorf("console auth: ensure credentials: %w", err)
		}
		if keyOK && epochOK {
			return Created{}, nil
		}
		var keyHex string
		if !keyOK {
			keyHex, err = a.randomHex(keyBytes)
			if err != nil {
				return Created{}, fmt.Errorf("console auth: ensure credentials: %w", err)
			}
		}
		err = db.InTx(ctx, a.pool, func(tx pgx.Tx) error {
			if !keyOK {
				if _, err := tx.Exec(ctx, consoleAuthMetaInsertIfAbsentSQL, metaKeySessionKey, keyHex); err != nil {
					return fmt.Errorf("insert %s: %w", metaKeySessionKey, err)
				}
			}
			if !epochOK {
				if _, err := tx.Exec(ctx, consoleAuthMetaInsertIfAbsentSQL, metaKeyEpoch, "1"); err != nil {
					return fmt.Errorf("insert %s: %w", metaKeyEpoch, err)
				}
			}
			return nil
		})
		if err != nil {
			return Created{}, fmt.Errorf("console auth: ensure credentials: %w", err)
		}
		a.invalidateEpoch()
		return Created{}, nil
	}

	password, err := newPassword(a.rand)
	if err != nil {
		return Created{}, err
	}
	salt, err := newSalt(a.rand)
	if err != nil {
		return Created{}, err
	}
	hash, err := deriveKey(password, salt)
	if err != nil {
		return Created{}, err
	}
	value := formatCredentials("admin", salt, hash)
	keyHex, err := a.randomHex(keyBytes)
	if err != nil {
		return Created{}, fmt.Errorf("console auth: ensure credentials: %w", err)
	}

	created := false
	err = db.InTx(ctx, a.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, consoleAuthMetaInsertIfAbsentSQL, metaKeyAdmin, value)
		if err != nil {
			return fmt.Errorf("insert %s: %w", metaKeyAdmin, err)
		}
		if tag.RowsAffected() == 1 {
			created = true
			if _, err := tx.Exec(ctx, consoleAuthMetaInsertIfAbsentSQL, metaKeyInitial, "1"); err != nil {
				return fmt.Errorf("insert %s: %w", metaKeyInitial, err)
			}
		}
		if _, err := tx.Exec(ctx, consoleAuthMetaInsertIfAbsentSQL, metaKeySessionKey, keyHex); err != nil {
			return fmt.Errorf("insert %s: %w", metaKeySessionKey, err)
		}
		if _, err := tx.Exec(ctx, consoleAuthMetaInsertIfAbsentSQL, metaKeyEpoch, "1"); err != nil {
			return fmt.Errorf("insert %s: %w", metaKeyEpoch, err)
		}
		return nil
	})
	if err != nil {
		return Created{}, fmt.Errorf("console auth: ensure credentials: %w", err)
	}
	a.invalidateEpoch()
	if !created {
		return Created{}, nil
	}
	return Created{Username: "admin", Password: password, Created: true}, nil
}

// LogInitial logs the generated first-run credentials once at WARN and writes
// one plain-text line so the password survives JSON logging. It does nothing
// when c.Created is false.
func LogInitial(log *slog.Logger, w io.Writer, c Created) {
	if !c.Created {
		return
	}
	if log == nil {
		log = slog.Default()
	}
	log.Warn("console: initial credentials generated", "username", c.Username, "password", c.Password)
	if w != nil {
		_, _ = fmt.Fprintf(w, "hubsync console: initial login %s / %s (change it after first login)\n", c.Username, c.Password)
	}
}

// ResetPassword replaces the stored password with a new generated one for the
// existing username (or admin when none exists), sets console_admin_initial
// and bumps the session epoch. The caller prints the returned password once.
func (a *Auth) ResetPassword(ctx context.Context) (username, password string, err error) {
	username = "admin"
	raw, found, err := a.getMeta(ctx, metaKeyAdmin)
	if err != nil {
		return "", "", fmt.Errorf("console auth: reset password: %w", err)
	}
	if found {
		creds, err := parseCredentials(raw)
		if err != nil {
			return "", "", fmt.Errorf("console auth: reset password: stored credentials: %w", err)
		}
		username = creds.Username
	}

	password, err = newPassword(a.rand)
	if err != nil {
		return "", "", err
	}
	salt, err := newSalt(a.rand)
	if err != nil {
		return "", "", err
	}
	hash, err := deriveKey(password, salt)
	if err != nil {
		return "", "", err
	}
	value := formatCredentials(username, salt, hash)
	keyHex, err := a.randomHex(keyBytes)
	if err != nil {
		return "", "", fmt.Errorf("console auth: reset password: %w", err)
	}

	var newEpoch string
	err = db.InTx(ctx, a.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, consoleAuthMetaUpsertSQL, metaKeyAdmin, value); err != nil {
			return fmt.Errorf("upsert %s: %w", metaKeyAdmin, err)
		}
		if _, err := tx.Exec(ctx, consoleAuthMetaInsertIfAbsentSQL, metaKeySessionKey, keyHex); err != nil {
			return fmt.Errorf("insert %s: %w", metaKeySessionKey, err)
		}
		if _, err := tx.Exec(ctx, consoleAuthMetaUpsertSQL, metaKeyInitial, "1"); err != nil {
			return fmt.Errorf("upsert %s: %w", metaKeyInitial, err)
		}
		if err := tx.QueryRow(ctx, consoleAuthEpochBumpSQL).Scan(&newEpoch); err != nil {
			return fmt.Errorf("bump %s: %w", metaKeyEpoch, err)
		}
		return nil
	})
	if err != nil {
		return "", "", fmt.Errorf("console auth: reset password: %w", err)
	}
	a.setCachedEpoch(newEpoch)
	return username, password, nil
}

// RetryAfter returns how long the HTTP layer should advertise in Retry-After
// for the client IP of r, taking the longest active throttle bucket for that
// IP.
func (a *Auth) RetryAfter(r *http.Request) time.Duration {
	return a.throttle.retryAfter(a.now(), clientIP(r))
}

// Login verifies the credentials and sets the session cookie.
func (a *Auth) Login(ctx context.Context, w http.ResponseWriter, r *http.Request, req dto.LoginRequest) error {
	now := a.now()
	ip := clientIP(r)
	if a.throttle.blocked(now, ip, req.Username) {
		return dto.ErrThrottled
	}

	raw, found, err := a.getMeta(ctx, metaKeyAdmin)
	if err != nil {
		return fmt.Errorf("console auth: login: %w", err)
	}
	if !found {
		burnPasswordCheck(req.Password)
		a.throttle.fail(now, ip, req.Username)
		return dto.ErrUnauthorized
	}
	creds, err := parseCredentials(raw)
	if err != nil {
		return fmt.Errorf("console auth: login: stored credentials: %w", err)
	}
	if !verifyCredentials(creds, req.Username, req.Password) {
		a.throttle.fail(now, ip, req.Username)
		return dto.ErrUnauthorized
	}

	key, err := a.sessionKey(ctx)
	if err != nil {
		return fmt.Errorf("console auth: login: %w", err)
	}
	epoch, err := a.freshEpoch(ctx)
	if err != nil {
		return fmt.Errorf("console auth: login: %w", err)
	}
	a.setCachedEpoch(epoch)
	mustChange, err := a.initialFlag(ctx)
	if err != nil {
		return fmt.Errorf("console auth: login: %w", err)
	}
	payload := sessionPayload{
		U:   creds.Username,
		E:   epoch,
		Exp: now.Add(sessionLifetime).Unix(),
		MC:  mustChange,
	}
	value, err := signSession(key, payload)
	if err != nil {
		return err
	}
	a.setSessionCookie(w, r, value, now)
	a.throttle.succeed(now, ip, req.Username)
	return nil
}

// Logout clears the session cookie.
func (a *Auth) Logout(w http.ResponseWriter, r *http.Request) {
	a.clearSessionCookie(w, r)
}

type identity struct {
	username   string
	mustChange bool
}

type identityKey struct{}

func withIdentity(ctx context.Context, id identity) context.Context {
	return context.WithValue(ctx, identityKey{}, id)
}

// Current returns the identity placed in the request context by Require.
func (a *Auth) Current(r *http.Request) (username string, mustChange bool, ok bool) {
	id, ok := r.Context().Value(identityKey{}).(identity)
	if !ok || id.username == "" {
		return "", false, false
	}
	return id.username, id.mustChange, true
}

func isStateChanging(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

// allowedDuringInitial reports whether method and path are allowed while
// console_admin_initial is set. The path is matched by suffix after the mount
// prefix (/api/me, /api/credentials, /api/logout) so it works both with the
// full /console/api path and after mount-prefix stripping.
func allowedDuringInitial(method, path string) bool {
	switch method {
	case http.MethodGet:
		return strings.HasSuffix(path, "/api/me")
	case http.MethodPost:
		return strings.HasSuffix(path, "/api/credentials") || strings.HasSuffix(path, "/api/logout")
	default:
		return false
	}
}

func writeAuthError(w http.ResponseWriter, status int, code, message string) {
	var body dto.ErrorBody
	body.Error.Code = code
	body.Error.Message = message
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// Require wraps a console API handler. It answers 401 JSON ErrorBody
// unauthorized for a missing/invalid/expired/epoch-stale/foreign session,
// 403 forbidden when a state-changing method lacks X-Hubsync-Console: 1, and
// 403 forbidden "change the initial password" while the generated first-run
// password is still in use outside the allowed endpoints.
func (a *Auth) Require(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		cookie, err := r.Cookie(sessionCookieName)
		if err != nil || cookie.Value == "" {
			writeAuthError(w, http.StatusUnauthorized, "unauthorized", "unauthorized")
			return
		}
		key, err := a.sessionKey(ctx)
		if err != nil {
			a.log.Error("console auth: session key read failed", "error", err)
			writeAuthError(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		payload, err := parseSession(key, cookie.Value)
		if err != nil {
			writeAuthError(w, http.StatusUnauthorized, "unauthorized", "unauthorized")
			return
		}
		if a.now().Unix() >= payload.Exp {
			writeAuthError(w, http.StatusUnauthorized, "unauthorized", "unauthorized")
			return
		}
		epoch, err := a.cachedEpoch(ctx)
		if err != nil {
			a.log.Error("console auth: epoch read failed", "error", err)
			writeAuthError(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		if payload.E != epoch {
			writeAuthError(w, http.StatusUnauthorized, "unauthorized", "unauthorized")
			return
		}
		raw, found, err := a.getMeta(ctx, metaKeyAdmin)
		if err != nil {
			a.log.Error("console auth: credentials read failed", "error", err)
			writeAuthError(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		if !found {
			writeAuthError(w, http.StatusUnauthorized, "unauthorized", "unauthorized")
			return
		}
		creds, err := parseCredentials(raw)
		if err != nil {
			a.log.Error("console auth: stored credentials invalid", "error", err)
			writeAuthError(w, http.StatusUnauthorized, "unauthorized", "unauthorized")
			return
		}
		if subtle.ConstantTimeCompare([]byte(creds.Username), []byte(payload.U)) != 1 {
			writeAuthError(w, http.StatusUnauthorized, "unauthorized", "unauthorized")
			return
		}

		if isStateChanging(r.Method) && r.Header.Get(csrfHeader) != "1" {
			writeAuthError(w, http.StatusForbidden, "forbidden", "forbidden")
			return
		}
		initial, err := a.initialFlag(ctx)
		if err != nil {
			a.log.Error("console auth: initial flag read failed", "error", err)
			writeAuthError(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		if initial && !allowedDuringInitial(r.Method, r.URL.Path) {
			writeAuthError(w, http.StatusForbidden, "forbidden", "change the initial password")
			return
		}

		ctx = withIdentity(ctx, identity{username: payload.U, mustChange: payload.MC})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// ChangeCredentials verifies CurrentPassword under the login throttle, stores
// the new credentials, bumps the session epoch and sets a fresh cookie.
// Invalid new passwords or usernames return dto.ErrInvalid.
func (a *Auth) ChangeCredentials(ctx context.Context, w http.ResponseWriter, r *http.Request, req dto.CredentialsRequest) error {
	user, _, ok := a.Current(r)
	if !ok {
		return dto.ErrUnauthorized
	}
	now := a.now()
	ip := clientIP(r)
	if a.throttle.blocked(now, ip, user) {
		return dto.ErrThrottled
	}

	raw, found, err := a.getMeta(ctx, metaKeyAdmin)
	if err != nil {
		return fmt.Errorf("console auth: change credentials: %w", err)
	}
	if !found {
		return dto.ErrUnauthorized
	}
	creds, err := parseCredentials(raw)
	if err != nil {
		return fmt.Errorf("console auth: change credentials: stored credentials: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(creds.Username), []byte(user)) != 1 {
		return dto.ErrUnauthorized
	}
	if !verifyCredentials(creds, user, req.CurrentPassword) {
		a.throttle.fail(now, ip, user)
		return dto.ErrUnauthorized
	}

	newUsername := creds.Username
	if req.NewUsername != "" {
		if !validUsername(req.NewUsername) {
			return dto.ErrInvalid
		}
		newUsername = req.NewUsername
	}
	if !validNewPassword(req.NewPassword, newUsername) {
		return dto.ErrInvalid
	}
	if req.NewPassword == creds.Username {
		return dto.ErrInvalid
	}
	if req.NewPassword == req.CurrentPassword {
		return dto.ErrInvalid
	}

	salt, err := newSalt(a.rand)
	if err != nil {
		return err
	}
	hash, err := deriveKey(req.NewPassword, salt)
	if err != nil {
		return err
	}
	value := formatCredentials(newUsername, salt, hash)

	var newEpoch string
	err = db.InTx(ctx, a.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, consoleAuthMetaUpsertSQL, metaKeyAdmin, value); err != nil {
			return fmt.Errorf("update %s: %w", metaKeyAdmin, err)
		}
		if err := tx.QueryRow(ctx, consoleAuthEpochBumpSQL).Scan(&newEpoch); err != nil {
			return fmt.Errorf("bump %s: %w", metaKeyEpoch, err)
		}
		if _, err := tx.Exec(ctx, consoleAuthMetaDeleteSQL, metaKeyInitial); err != nil {
			return fmt.Errorf("delete %s: %w", metaKeyInitial, err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("console auth: change credentials: %w", err)
	}
	a.setCachedEpoch(newEpoch)

	key, err := a.sessionKey(ctx)
	if err != nil {
		return fmt.Errorf("console auth: change credentials: %w", err)
	}
	payload := sessionPayload{
		U:   newUsername,
		E:   newEpoch,
		Exp: now.Add(sessionLifetime).Unix(),
		MC:  false,
	}
	cookieValue, err := signSession(key, payload)
	if err != nil {
		return err
	}
	a.setSessionCookie(w, r, cookieValue, now)
	a.throttle.succeed(now, ip, user)
	if newUsername != user {
		a.throttle.succeed(now, ip, newUsername)
	}
	return nil
}

var _ dto.Authenticator = (*Auth)(nil)
