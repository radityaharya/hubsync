package admin

import (
	"strings"
	"testing"
)

func TestAdminInit_OptionDefaults(t *testing.T) {
	tests := []struct {
		name string
		in   InitOptions
		want InitOptions
	}{
		{
			name: "zero values get defaults",
			in:   InitOptions{NodeID: "store1", NodeGroup: "store"},
			want: InitOptions{NodeID: "store1", NodeGroup: "store", MaxTxnRows: 500000, CrossChannel: "reject"},
		},
		{
			name: "explicit values are preserved",
			in:   InitOptions{NodeID: "hub", NodeGroup: "hub", MaxTxnRows: 1000, CrossChannel: "split"},
			want: InitOptions{NodeID: "hub", NodeGroup: "hub", MaxTxnRows: 1000, CrossChannel: "split"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := normalizeInitOptions(tc.in); got != tc.want {
				t.Fatalf("normalizeInitOptions(%+v) = %+v, want %+v", tc.in, got, tc.want)
			}
		})
	}
}

func TestAdminInit_ValidateOptions(t *testing.T) {
	tests := []struct {
		name    string
		opts    InitOptions
		wantErr string // substring; empty means valid
	}{
		{
			name: "store node valid",
			opts: InitOptions{NodeID: "store-017", NodeGroup: "store", MaxTxnRows: 500000, CrossChannel: "reject"},
		},
		{
			name: "hub node valid",
			opts: InitOptions{NodeID: "hub", NodeGroup: "hub", MaxTxnRows: 1, CrossChannel: "split"},
		},
		{
			name: "max txn rows upper bound valid",
			opts: InitOptions{NodeID: "store1", NodeGroup: "store", MaxTxnRows: 10_000_000, CrossChannel: "reject"},
		},
		{
			name:    "empty node id",
			opts:    InitOptions{NodeID: "", NodeGroup: "store", MaxTxnRows: 1, CrossChannel: "reject"},
			wantErr: "invalid node_id",
		},
		{
			name:    "uppercase node id",
			opts:    InitOptions{NodeID: "Store1", NodeGroup: "store", MaxTxnRows: 1, CrossChannel: "reject"},
			wantErr: "invalid node_id",
		},
		{
			name:    "node id bad char",
			opts:    InitOptions{NodeID: "store.1", NodeGroup: "store", MaxTxnRows: 1, CrossChannel: "reject"},
			wantErr: "invalid node_id",
		},
		{
			name:    "node id too long",
			opts:    InitOptions{NodeID: strings.Repeat("a", 64), NodeGroup: "store", MaxTxnRows: 1, CrossChannel: "reject"},
			wantErr: "invalid node_id",
		},
		{
			name:    "group hub requires node id hub",
			opts:    InitOptions{NodeID: "store1", NodeGroup: "hub", MaxTxnRows: 1, CrossChannel: "reject"},
			wantErr: "requires node_id hub",
		},
		{
			name:    "group store forbids node id hub",
			opts:    InitOptions{NodeID: "hub", NodeGroup: "store", MaxTxnRows: 1, CrossChannel: "reject"},
			wantErr: "cannot use node_id hub",
		},
		{
			name:    "unknown group",
			opts:    InitOptions{NodeID: "store1", NodeGroup: "other", MaxTxnRows: 1, CrossChannel: "reject"},
			wantErr: "invalid node group",
		},
		{
			name:    "max txn rows negative",
			opts:    InitOptions{NodeID: "store1", NodeGroup: "store", MaxTxnRows: -1, CrossChannel: "reject"},
			wantErr: "max_txn_rows",
		},
		{
			name:    "max txn rows above bound",
			opts:    InitOptions{NodeID: "store1", NodeGroup: "store", MaxTxnRows: 10_000_001, CrossChannel: "reject"},
			wantErr: "max_txn_rows",
		},
		{
			name:    "unknown cross channel",
			opts:    InitOptions{NodeID: "store1", NodeGroup: "store", MaxTxnRows: 1, CrossChannel: "both"},
			wantErr: "cross_channel",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateInitOptions(normalizeInitOptions(tc.opts))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("validateInitOptions(%+v) = %v, want nil", tc.opts, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("validateInitOptions(%+v) = nil, want error containing %q", tc.opts, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("validateInitOptions(%+v) = %q, want substring %q", tc.opts, err.Error(), tc.wantErr)
			}
		})
	}
}
