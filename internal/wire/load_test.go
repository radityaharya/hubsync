package wire

import (
	"errors"
	"strings"
	"testing"
)

func TestTLOAD_WireStrictDecode_BeginResponse(t *testing.T) {
	valid := `{"load_id":"abc123","snapshot":"00000003-0000000A-1","channels":{"catalog":9007199254740993},"tables":[{"table":"public.product","filter":""},{"table":"public.price","filter":"o.row_data->>'store_id' = :target"}]}`
	resp, err := DecodeLoadBeginResponse(strings.NewReader(valid))
	if err != nil {
		t.Fatalf("DecodeLoadBeginResponse(valid): %v", err)
	}
	if resp.LoadID != "abc123" || resp.Snapshot != "00000003-0000000A-1" {
		t.Errorf("identity = %q/%q", resp.LoadID, resp.Snapshot)
	}
	if resp.Channels["catalog"] != 9007199254740993 {
		t.Errorf("channel K = %d, want exact large int", resp.Channels["catalog"])
	}
	if len(resp.Tables) != 2 || resp.Tables[1].Table != "public.price" || resp.Tables[1].Filter == "" {
		t.Errorf("tables = %+v", resp.Tables)
	}

	bad := []struct {
		name string
		body string
	}{
		{"empty", ``},
		{"truncated", `{"load_id":"x"`},
		{"unknown top field", `{"load_id":"x","snapshot":"A","channels":{},"tables":[],"extra":true}`},
		{"duplicate top field", `{"load_id":"x","load_id":"y","snapshot":"A","channels":{},"tables":[]}`},
		{"missing snapshot", `{"load_id":"x","channels":{},"tables":[]}`},
		{"missing tables", `{"load_id":"x","snapshot":"A","channels":{}}`},
		{"wrong channels type", `{"load_id":"x","snapshot":"A","channels":[],"tables":[]}`},
		{"channel non-integer", `{"load_id":"x","snapshot":"A","channels":{"catalog":1.5},"tables":[]}`},
		{"channel string", `{"load_id":"x","snapshot":"A","channels":{"catalog":"1"},"tables":[]}`},
		{"channel duplicate", `{"load_id":"x","snapshot":"A","channels":{"catalog":1,"catalog":2},"tables":[]}`},
		{"tables wrong type", `{"load_id":"x","snapshot":"A","channels":{},"tables":{}}`},
		{"table unknown field", `{"load_id":"x","snapshot":"A","channels":{},"tables":[{"table":"t","filter":"","x":1}]}`},
		{"table missing name", `{"load_id":"x","snapshot":"A","channels":{},"tables":[{"filter":""}]}`},
		{"table filter wrong type", `{"load_id":"x","snapshot":"A","channels":{},"tables":[{"table":"t","filter":1}]}`},
		{"trailing data", valid + ` {}`},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeLoadBeginResponse(strings.NewReader(tc.body)); !errors.Is(err, ErrBadBatch) {
				t.Fatalf("DecodeLoadBeginResponse(%q) err = %v, want ErrBadBatch", tc.body, err)
			}
		})
	}
}

func TestTLOAD_WireStrictDecode_FinishRequest(t *testing.T) {
	req, err := DecodeLoadFinishRequest(strings.NewReader(`{"load_id":"abc"}`))
	if err != nil || req.LoadID != "abc" {
		t.Fatalf("DecodeLoadFinishRequest = %+v, %v", req, err)
	}
	bad := []string{
		``,
		`{`,
		`{"load_id":1}`,
		`{"load_id":"a","extra":1}`,
		`{"load_id":"a","load_id":"b"}`,
		`{}`,
		`{"load_id":"a"} {}`,
	}
	for _, body := range bad {
		if _, err := DecodeLoadFinishRequest(strings.NewReader(body)); !errors.Is(err, ErrBadBatch) {
			t.Errorf("DecodeLoadFinishRequest(%q) err = %v, want ErrBadBatch", body, err)
		}
	}
}

func TestTLOAD_WireEncodeBeginResponse(t *testing.T) {
	b, err := LoadBeginResponse{LoadID: "l", Snapshot: "S"}.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	want := `{"load_id":"l","snapshot":"S","channels":{},"tables":[]}`
	if string(b) != want {
		t.Fatalf("MarshalJSON = %s, want %s", b, want)
	}
}
