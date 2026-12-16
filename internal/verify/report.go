package verify

import (
	"encoding/json"
	"fmt"
	"io"
)

// Report is the outcome of comparing the hub (side A) against one node
// (side B).
type Report struct {
	Node   string        `json:"node,omitempty"`
	Tables []TableReport `json:"tables"`
}

// TableReport is one table's comparison. Equal is true only when the table
// exists on both sides, both primary keys agree and every range checksum and
// row count matches.
type TableReport struct {
	Table  string          `json:"table"`
	RowsA  int64           `json:"rows_a"`
	RowsB  int64           `json:"rows_b"`
	Equal  bool            `json:"equal"`
	Ranges []RangeMismatch `json:"ranges,omitempty"`
	Keys   []KeyDiff       `json:"differing_keys,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// RangeMismatch describes one hash bucket whose count or checksum differs.
// KeyLow and KeyHigh are the bucket's minimum and maximum primary-key JSON.
type RangeMismatch struct {
	Range   int             `json:"range"`
	KeyLow  json.RawMessage `json:"key_low,omitempty"`
	KeyHigh json.RawMessage `json:"key_high,omitempty"`
	CountA  int64           `json:"count_a"`
	CountB  int64           `json:"count_b"`
	MD5A    string          `json:"md5_a"`
	MD5B    string          `json:"md5_b"`
}

// KeyDiff is one primary key present on only one side or whose row md5
// differs. PK is the primary-key values as JSON text; row contents are never
// included.
type KeyDiff struct {
	PK     json.RawMessage `json:"pk"`
	Reason string          `json:"reason"`
}

// Equal reports whether every table is equal and no table had an error.
func (r Report) Equal() bool {
	for _, t := range r.Tables {
		if t.Error != "" || !t.Equal {
			return false
		}
	}
	return true
}

const (
	textHeaderFormat = "%-30s  %10s  %10s  %11s  %s\n"
	textRowFormat    = "%-30s  %10d  %10d  %11d  %s\n"
)

// WriteText writes a compact table: table name, rows on A/B, differing bucket
// count and status. An empty Node omits the node header line.
func (r Report) WriteText(w io.Writer) error {
	if r.Node != "" {
		if _, err := fmt.Fprintf(w, "node: %s\n", r.Node); err != nil {
			return fmt.Errorf("verify: write report: %w", err)
		}
	}
	if _, err := fmt.Fprintf(w, textHeaderFormat, "TABLE", "ROWS_A", "ROWS_B", "BUCKET_DIFF", "STATUS"); err != nil {
		return fmt.Errorf("verify: write report: %w", err)
	}
	for _, t := range r.Tables {
		status := "OK"
		switch {
		case t.Error != "":
			status = "ERROR: " + t.Error
		case !t.Equal:
			status = "DIFF"
		}
		if _, err := fmt.Fprintf(w, textRowFormat, t.Table, t.RowsA, t.RowsB, len(t.Ranges), status); err != nil {
			return fmt.Errorf("verify: write report: %w", err)
		}
	}
	return nil
}

// WriteJSON writes the report as indented JSON followed by a newline.
// Primary-key values stay raw JSON text.
func (r Report) WriteJSON(w io.Writer) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("verify: encode report: %w", err)
	}
	b = append(b, '\n')
	if _, err := w.Write(b); err != nil {
		return fmt.Errorf("verify: write report: %w", err)
	}
	return nil
}
