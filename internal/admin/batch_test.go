package admin

import (
	"encoding/json"
	"testing"
)

func TestValidateDeadLetterRows(t *testing.T) {
	tests := []struct {
		name    string
		rows    []json.RawMessage
		wantErr bool
	}{
		{name: "empty slice allowed", rows: nil, wantErr: false},
		{name: "one object", rows: []json.RawMessage{json.RawMessage(`{"c":1,"t":"public.t"}`)}, wantErr: false},
		{name: "two objects", rows: []json.RawMessage{
			json.RawMessage(`{"c":1,"t":"public.t"}`),
			json.RawMessage(`{"c":1,"t":"public.u"}`),
		}, wantErr: false},
		{name: "array rejected", rows: []json.RawMessage{json.RawMessage(`[1,2]`)}, wantErr: true},
		{name: "string rejected", rows: []json.RawMessage{json.RawMessage(`"x"`)}, wantErr: true},
		{name: "number rejected", rows: []json.RawMessage{json.RawMessage(`1`)}, wantErr: true},
		{name: "null rejected", rows: []json.RawMessage{json.RawMessage(`null`)}, wantErr: true},
		{name: "invalid json rejected", rows: []json.RawMessage{json.RawMessage(`{`)}, wantErr: true},
		{name: "second bad rejected", rows: []json.RawMessage{
			json.RawMessage(`{"c":1}`),
			json.RawMessage(`true`),
		}, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateDeadLetterRows(tc.rows)
			if tc.wantErr && err == nil {
				t.Fatalf("validateDeadLetterRows(%v) = nil, want error", tc.rows)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("validateDeadLetterRows(%v) = %v, want nil", tc.rows, err)
			}
		})
	}
}
