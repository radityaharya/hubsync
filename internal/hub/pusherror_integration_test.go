//go:build integration

package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func pushErrorRecord(t *testing.T, env *pushIntegrationEnv) (raw string, found bool) {
	t.Helper()
	err := env.hub.Pool.QueryRow(context.Background(),
		`SELECT value FROM hs_meta WHERE key = $1`, "push_error:"+pushNodeID).Scan(&raw)
	if err != nil {
		if err.Error() == "no rows in result set" {
			return "", false
		}
		t.Fatalf("read push_error: %v", err)
	}
	return raw, true
}

func TestD037_Hub_PushErrorRecordedAndClearedOnSuccess(t *testing.T) {
	env := newPushIntegrationEnv(t)
	// A constraint only the hub has: the spoke accepted this row, the hub refuses it.
	pushExec(t, env.hub, `ALTER TABLE public.items ADD CONSTRAINT items_name_not_bad CHECK (name <> 'forbidden-secret-value')`)

	body := pushBuildBody(t, pushNodeID, pushChannel, pushNodeID, "public.items",
		`{"id":1}`, `{"id":1,"name":"forbidden-secret-value"}`)
	status, _, envl, raw := pushPostResult(t, env, body)
	if status != http.StatusUnprocessableEntity || envl.Error.Code != "apply_failed" {
		t.Fatalf("push = %d %s, want 422 apply_failed: %s", status, envl.Error.Code, raw)
	}

	rec, ok := pushErrorRecord(t, env)
	if !ok {
		t.Fatal("hs_meta push_error:store1 not recorded after a rejected push")
	}
	var got struct {
		At      time.Time `json:"at"`
		Code    string    `json:"code"`
		Message string    `json:"message"`
		Channel string    `json:"channel"`
	}
	if err := json.Unmarshal([]byte(rec), &got); err != nil {
		t.Fatalf("decode record %q: %v", rec, err)
	}
	if got.Code != "apply_failed" || got.At.IsZero() || got.Channel != pushChannel {
		t.Fatalf("record = %s", rec)
	}
	if !strings.Contains(got.Message, "23514") {
		t.Fatalf("message %q lacks the SQLSTATE", got.Message)
	}
	if strings.Contains(rec, "forbidden-secret-value") {
		t.Fatalf("row data leaked into the record: %s", rec)
	}

	// A retry that is refused again keeps one record (overwritten, not appended).
	if status, _, _, raw := pushPostResult(t, env, body); status != http.StatusUnprocessableEntity {
		t.Fatalf("second push = %d: %s", status, raw)
	}
	if n := pushCount(t, env.hub, `SELECT count(*) FROM hs_meta WHERE key = 'push_error:store1'`); n != 1 {
		t.Fatalf("push_error rows = %d, want 1", n)
	}

	// A transient refusal does not clear it: another node's behaviour does not matter either.
	pushExec(t, env.hub, `ALTER TABLE public.items DROP CONSTRAINT items_name_not_bad`)
	status, result, _, raw := pushPostResult(t, env, body)
	if status != http.StatusOK || result != "applied" {
		t.Fatalf("push after dropping the constraint = %d %q: %s", status, result, raw)
	}
	if rec, ok := pushErrorRecord(t, env); ok {
		t.Fatalf("push_error still present after a successful push: %s", rec)
	}
}

func TestD037_Hub_PushErrorNotRecordedForTransient(t *testing.T) {
	env := newPushIntegrationEnv(t)
	// bad node header is a bad_batch: recorded. A schema mismatch (409) is not.
	body := pushBuildBody(t, pushNodeID, pushChannel, pushNodeID, "public.items",
		`{"id":1}`, `{"id":1,"name":"widget","ghost":"x"}`)
	status, _, envl, raw := pushPostResult(t, env, body)
	if status != http.StatusConflict || envl.Error.Code != "schema_mismatch" {
		t.Fatalf("push = %d %s: %s", status, envl.Error.Code, raw)
	}
	if rec, ok := pushErrorRecord(t, env); ok {
		t.Fatalf("schema_mismatch recorded as a push error: %s", rec)
	}

	bad := pushBuildBody(t, "someone-else", pushChannel, pushNodeID, "public.items",
		`{"id":1}`, `{"id":1,"name":"widget"}`)
	status, _, envl, raw = pushPostResult(t, env, bad)
	if status != http.StatusBadRequest || envl.Error.Code != "bad_batch" {
		t.Fatalf("bad header push = %d %s: %s", status, envl.Error.Code, raw)
	}
	if _, ok := pushErrorRecord(t, env); !ok {
		t.Fatal("bad_batch not recorded")
	}
}
