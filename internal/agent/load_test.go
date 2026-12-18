package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"

	"hubsync/internal/wire"
)

func TestTLOAD_NeedsLoad(t *testing.T) {
	cases := []struct {
		name string
		resp *wire.HelloResponse
		want bool
	}{
		{"nil", nil, false},
		{"active", &wire.HelloResponse{NodeStatus: "active"}, false},
		{"needs_load", &wire.HelloResponse{NodeStatus: "needs_load"}, true},
		{"loading", &wire.HelloResponse{NodeStatus: "loading"}, true},
		{"reload directive on active", &wire.HelloResponse{NodeStatus: "active", Directives: []string{"reload_required"}}, true},
		{"blocked", &wire.HelloResponse{NodeStatus: "blocked"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := needsLoad(tc.resp); got != tc.want {
				t.Fatalf("needsLoad = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTLOAD_AgentLoadBeginDecodeStrict(t *testing.T) {
	valid := `{"load_id":"l1","snapshot":"00000003-0000000A-1","channels":{"catalog":9},"tables":[{"table":"public.product","filter":""}]}`
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/load/begin" || r.Method != http.MethodPost {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, valid)
	})
	a, err := New(testOptions(hub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	resp, err := a.loadBegin(context.Background())
	if err != nil {
		t.Fatalf("loadBegin: %v", err)
	}
	if resp.LoadID != "l1" || resp.Channels["catalog"] != 9 || len(resp.Tables) != 1 {
		t.Fatalf("resp = %+v", resp)
	}

	bad := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"load_id":"l1","snapshot":"S","channels":{},"tables":[],"extra":1}`)
	})
	a2, err := New(testOptions(bad.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a2.loadBegin(context.Background()); !errors.Is(err, wire.ErrBadBatch) {
		t.Fatalf("loadBegin unknown field err = %v, want ErrBadBatch", err)
	}

	errHub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":{"code":"reload_required","message":"load"}}`)
	})
	a3, err := New(testOptions(errHub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := a3.loadBegin(context.Background()); !errors.Is(err, wire.ErrReloadRequired) {
		t.Fatalf("loadBegin 409 err = %v, want ErrReloadRequired", err)
	}
}

func TestTLOAD_AgentLoadFinishRequest(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
			t.Errorf("Authorization = %q", got)
		}
		if got := r.Header.Get("X-Node-Id"); got != "store1" {
			t.Errorf("X-Node-Id = %q", got)
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q", got)
		}
		w.WriteHeader(http.StatusOK)
	})
	a, err := New(testOptions(hub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.loadFinish(context.Background(), "load-xyz"); err != nil {
		t.Fatalf("loadFinish: %v", err)
	}
	reqs := hub.requests()
	if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Path != "/v1/load/finish" {
		t.Fatalf("requests = %+v", reqs)
	}
	var req wire.LoadFinishRequest
	if err := json.Unmarshal(reqs[0].Body, &req); err != nil {
		t.Fatalf("decode finish body: %v", err)
	}
	if req.LoadID != "load-xyz" {
		t.Fatalf("load_id = %q", req.LoadID)
	}
}

func TestTLOAD_ParseLoadColumnsAndCopySQL(t *testing.T) {
	cols, err := parseLoadColumns("product_id, sku,name")
	if err != nil || strings.Join(cols, "|") != "product_id|sku|name" {
		t.Fatalf("parseLoadColumns = %v, %v", cols, err)
	}
	for _, bad := range []string{"", "   ", "a,,b", ",a"} {
		if _, err := parseLoadColumns(bad); err == nil {
			t.Errorf("parseLoadColumns(%q) = nil err", bad)
		}
	}
	legacy := http.Header{}
	legacy.Set("X-Columns", "product_id, sku,name")
	if cols, err := parseLoadColumnsHeader(legacy); err != nil || strings.Join(cols, "|") != "product_id|sku|name" {
		t.Fatalf("legacy parseLoadColumnsHeader = %v, %v", cols, err)
	}
	jsonHeader := http.Header{}
	jsonHeader.Set("X-Columns", "id,a,b,padded")
	jsonHeader.Set(loadColumnsJSONHeader, `["id","a,b"," padded "]`)
	if cols, err := parseLoadColumnsHeader(jsonHeader); err != nil || len(cols) != 3 ||
		cols[0] != "id" || cols[1] != "a,b" || cols[2] != " padded " {
		t.Fatalf("json parseLoadColumnsHeader = %v, %v", cols, err)
	}
	for _, raw := range []string{"[]", `["id",""]`, `{"id":1}`, `["id"`} {
		h := http.Header{}
		h.Set(loadColumnsJSONHeader, raw)
		if cols, err := parseLoadColumnsHeader(h); err == nil {
			t.Errorf("%s=%q accepted as columns %v", loadColumnsJSONHeader, raw, cols)
		}
	}
	q, err := buildAgentCopySQL("public.price", []string{"store_id", `weird"col`})
	if err != nil {
		t.Fatalf("buildAgentCopySQL: %v", err)
	}
	want := `COPY "public"."price" ("store_id", "weird""col") FROM STDIN (FORMAT csv)`
	if q != want {
		t.Fatalf("copy sql = %s, want %s", q, want)
	}
	if _, err := buildAgentCopySQL("a.b.c", []string{"x"}); err == nil {
		t.Fatal("buildAgentCopySQL accepted bad table name")
	}
}

func TestTLOAD_VerifyLoadTablesLocked(t *testing.T) {
	if err := verifyLoadTablesLocked([]string{"public.product"}, []wire.LoadTable{{Table: "public.product"}}); err != nil {
		t.Fatalf("verifyLoadTablesLocked matching: %v", err)
	}
	err := verifyLoadTablesLocked([]string{"public.product"}, []wire.LoadTable{{Table: "public.shared"}})
	if err == nil || !strings.Contains(err.Error(), "not in the local load routes") {
		t.Fatalf("verifyLoadTablesLocked extra = %v, want unlocked-table error", err)
	}
}

func TestTLOAD_AgentLoadWithoutDatabase(t *testing.T) {
	hub := newFakeHub(t, func(n int, w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request %s", r.URL.Path)
	})
	a, err := New(testOptions(hub.URL()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := a.Load(context.Background()); err == nil {
		t.Fatal("Load without pool succeeded")
	}
}

func compressLoadTestFrames(t *testing.T, enc wire.Encoding, parts ...string) [][]byte {
	t.Helper()
	frames := make([][]byte, 0, len(parts))
	for _, part := range parts {
		var buf bytes.Buffer
		w, err := wire.NewCompressWriter(&buf, enc)
		if err != nil {
			t.Fatalf("NewCompressWriter(%s): %v", enc, err)
		}
		if _, err := io.WriteString(w, part); err != nil {
			t.Fatalf("compress write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("compress close: %v", err)
		}
		frames = append(frames, buf.Bytes())
	}
	return frames
}

func compressLoadTestBody(t *testing.T, enc wire.Encoding, data string) []byte {
	t.Helper()
	return compressLoadTestFrames(t, enc, data)[0]
}

func serveLoadTableStream(t *testing.T, body []byte, enc wire.Encoding, trailers map[string]string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("X-Columns", "product_id,sku,name")
		if enc != wire.EncIdentity {
			w.Header().Set("Content-Encoding", string(enc))
		}
		if len(trailers) > 0 {
			keys := make([]string, 0, len(trailers))
			for k := range trailers {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			w.Header().Set("Trailer", strings.Join(keys, ", "))
		}
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		if _, err := w.Write(body); err != nil {
			return
		}
		for k, v := range trailers {
			w.Header().Set(k, v)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestTLOAD_LoadTableIntegrityTrailers(t *testing.T) {
	const data = "1,a,b\n2,c,d\n"
	dataBytes := strconv.Itoa(len(data))
	zstdBody := compressLoadTestBody(t, wire.EncZstd, data)
	gzipBody := compressLoadTestBody(t, wire.EncGzip, data)
	frames := compressLoadTestFrames(t, wire.EncZstd, "1,a,b\n", "2,c,d\n")

	cases := []struct {
		name           string
		body           []byte
		enc            wire.Encoding
		rows           int64
		trailers       map[string]string
		wantErr        bool
		wantNoLength   bool
		wantCleanRead  bool
		wantTrailerLen int
	}{
		{
			name:           "good stream zstd",
			body:           zstdBody,
			enc:            wire.EncZstd,
			rows:           2,
			trailers:       map[string]string{loadTrailerRows: "2", loadTrailerBytes: dataBytes},
			wantCleanRead:  true,
			wantTrailerLen: 2,
		},
		{
			name:           "good stream gzip",
			body:           gzipBody,
			enc:            wire.EncGzip,
			rows:           2,
			trailers:       map[string]string{loadTrailerRows: "2", loadTrailerBytes: dataBytes},
			wantCleanRead:  true,
			wantTrailerLen: 2,
		},
		{
			name:           "missing trailers rejected",
			body:           zstdBody,
			enc:            wire.EncZstd,
			rows:           2,
			trailers:       nil,
			wantErr:        true,
			wantNoLength:   true,
			wantCleanRead:  true,
			wantTrailerLen: 0,
		},
		{
			name:           "row count mismatch rejected",
			body:           zstdBody,
			enc:            wire.EncZstd,
			rows:           2,
			trailers:       map[string]string{loadTrailerRows: "3", loadTrailerBytes: dataBytes},
			wantErr:        true,
			wantCleanRead:  true,
			wantTrailerLen: 2,
		},
		{
			name:           "byte count mismatch rejected",
			body:           zstdBody,
			enc:            wire.EncZstd,
			rows:           2,
			trailers:       map[string]string{loadTrailerRows: "2", loadTrailerBytes: strconv.Itoa(len(data) + 1)},
			wantErr:        true,
			wantCleanRead:  true,
			wantTrailerLen: 2,
		},
		{
			name:           "truncated at frame boundary rejected",
			body:           frames[0],
			enc:            wire.EncZstd,
			rows:           1,
			trailers:       map[string]string{loadTrailerRows: "2", loadTrailerBytes: dataBytes},
			wantErr:        true,
			wantCleanRead:  true,
			wantTrailerLen: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := serveLoadTableStream(t, tc.body, tc.enc, tc.trailers)
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			req.Header.Set("Accept-Encoding", string(tc.enc))
			resp, err := srv.Client().Do(req)
			if err != nil {
				t.Fatalf("GET: %v", err)
			}
			stream, err := openLoadTableStream(resp)
			if err != nil {
				_ = resp.Body.Close()
				t.Fatalf("openLoadTableStream: %v", err)
			}
			defer func() { _ = stream.Close() }()

			_, readErr := io.Copy(io.Discard, stream)
			if tc.wantCleanRead && readErr != nil {
				t.Fatalf("io.Copy read error = %v, want clean decode", readErr)
			}
			verr := stream.Verify(tc.rows)
			if tc.wantErr {
				if verr == nil {
					t.Fatal("Verify accepted an incomplete or mismatched table stream")
				}
				if !errors.Is(verr, wire.ErrUnavailable) {
					t.Fatalf("Verify error = %v, want transport-class unavailable", verr)
				}
			} else if verr != nil {
				t.Fatalf("Verify: %v", verr)
			}
			if len(resp.Trailer) != tc.wantTrailerLen {
				t.Errorf("len(resp.Trailer) = %d, want %d", len(resp.Trailer), tc.wantTrailerLen)
			}
			if tc.wantNoLength && resp.ContentLength != -1 {
				t.Errorf("ContentLength = %d, want -1 (chunked without trailers)", resp.ContentLength)
			}
		})
	}
}

func TestTLOAD_RejectsNULColumnNames(t *testing.T) {
	h := http.Header{}
	h.Set(loadColumnsJSONHeader, `["id\u0000"]`)
	if cols, err := parseLoadColumnsHeader(h); err == nil {
		t.Fatalf("parseLoadColumnsHeader accepted NUL column: %v", cols)
	}
	if _, err := buildAgentCopySQL("public.price", []string{"id\x00"}); err == nil {
		t.Fatal("buildAgentCopySQL accepted NUL column")
	}
}
