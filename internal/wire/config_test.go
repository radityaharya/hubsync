package wire

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestWireConfig_RoundTrip(t *testing.T) {
	in := &ConfigResponse{
		ConfigVersion: 7,
		Channels: []ChannelConfig{{
			Channel:         "trading",
			Priority:        20,
			MaxRows:         20000,
			MaxBytes:        33554432,
			ReservedWorkers: 8,
			Enabled:         true,
		}},
		Tables: []TableConfig{{
			Table:       "public.sale",
			Channel:     "trading",
			CaptureMode: "row",
			PKCols:      []string{"site_id", "sale_id"},
		}},
		Routes: []RouteConfig{{
			Table:     "public.sale",
			FromGroup: "store",
			ToGroup:   "hub",
			Filter:    "o.row_data->>'store_id' = :target",
			LWW:       false,
			Enabled:   true,
		}},
	}
	var buf bytes.Buffer
	if err := EncodeConfig(&buf, in); err != nil {
		t.Fatalf("EncodeConfig: %v", err)
	}
	raw := buf.Bytes()
	if !bytes.Contains(raw, []byte(`o.row_data->>'store_id' = :target`)) {
		t.Errorf("filter was escaped: %s", raw)
	}
	got, err := DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("DecodeConfig: %v", err)
	}
	if !reflect.DeepEqual(got, in) {
		t.Fatalf("round trip mismatch\ngot  %+v\nwant %+v", got, in)
	}
}

func TestWireConfig_EncodeEmptyCollections(t *testing.T) {
	var buf bytes.Buffer
	if err := EncodeConfig(&buf, &ConfigResponse{ConfigVersion: 3}); err != nil {
		t.Fatalf("EncodeConfig: %v", err)
	}
	want := `{"config_version":3,"channels":[],"tables":[],"routes":[]}`
	if buf.String() != want {
		t.Fatalf("json = %s, want %s", buf.String(), want)
	}
	got, err := DecodeConfig(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("DecodeConfig: %v", err)
	}
	if got.Channels == nil || got.Tables == nil || got.Routes == nil {
		t.Errorf("decoded collections are nil: %+v", got)
	}
}

func TestWireConfig_StrictDecodeErrors(t *testing.T) {
	valid := `{"config_version":1,"channels":[],"tables":[],"routes":[]}`
	cases := []struct {
		name string
		body string
	}{
		{"unknown top field", `{"config_version":1,"channels":[],"tables":[],"routes":[],"extra":true}`},
		{"unknown channel field", `{"config_version":1,"channels":[{"channel":"trading","priority":1,"max_rows":1,"max_bytes":1,"reserved_workers":0,"enabled":true,"x":1}],"tables":[],"routes":[]}`},
		{"unknown table field", `{"config_version":1,"channels":[],"tables":[{"table":"public.t","channel":"trading","capture_mode":"row","pk_cols":["id"],"x":1}],"routes":[]}`},
		{"unknown route field", `{"config_version":1,"channels":[],"tables":[],"routes":[{"table":"public.t","from_group":"store","to_group":"hub","filter":"","lww":false,"enabled":true,"x":1}]}`},
		{"missing config_version", `{"channels":[],"tables":[],"routes":[]}`},
		{"missing channels", `{"config_version":1,"tables":[],"routes":[]}`},
		{"missing table field", `{"config_version":1,"channels":[],"tables":[{"table":"public.t","channel":"trading","capture_mode":"row"}],"routes":[]}`},
		{"float config_version", `{"config_version":1.5,"channels":[],"tables":[],"routes":[]}`},
		{"exponent config_version", `{"config_version":1e2,"channels":[],"tables":[],"routes":[]}`},
		{"string number", `{"config_version":"7","channels":[],"tables":[],"routes":[]}`},
		{"float priority", `{"config_version":1,"channels":[{"channel":"trading","priority":1.5,"max_rows":1,"max_bytes":1,"reserved_workers":0,"enabled":true}],"tables":[],"routes":[]}`},
		{"filter not string", `{"config_version":1,"channels":[],"tables":[],"routes":[{"table":"public.t","from_group":"store","to_group":"hub","filter":12,"lww":false,"enabled":true}]}`},
		{"enabled not bool", `{"config_version":1,"channels":[],"tables":[],"routes":[{"table":"public.t","from_group":"store","to_group":"hub","filter":"","lww":false,"enabled":"true"}]}`},
		{"pk_cols not strings", `{"config_version":1,"channels":[],"tables":[{"table":"public.t","channel":"trading","capture_mode":"row","pk_cols":[1]}],"routes":[]}`},
		{"duplicate field", `{"config_version":1,"config_version":2,"channels":[],"tables":[],"routes":[]}`},
		{"trailing object", valid + ` {}`},
		{"trailing garbage", valid + `x`},
		{"malformed", `{"config_version":`},
		{"truncated", `{"config_version":1,"channels":[]`},
		{"not object", `[]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeConfig(strings.NewReader(tc.body))
			if err == nil {
				t.Fatalf("DecodeConfig succeeded: %+v", got)
			}
			if !errors.Is(err, ErrBadBatch) {
				t.Errorf("error %v does not match ErrBadBatch", err)
			}
		})
	}
}

func TestWireConfig_CutBodyKeepsUnexpectedEOF(t *testing.T) {
	_, err := DecodeConfig(strings.NewReader(`{"config_version":1,"channels":[]`))
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, ErrBadBatch) {
		t.Errorf("error %v does not match ErrBadBatch", err)
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("error %v lost the cut-body cause", err)
	}
}
