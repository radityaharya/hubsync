package wire

import (
	"encoding/json"

	"github.com/google/uuid"
)

// MaxUncompressedBody is the maximum uncompressed batch body size (1 GiB).
const MaxUncompressedBody = 1 << 30

// MaxLineBytes is the maximum NDJSON line size. A row is at most 1 MiB of
// jsonb, so 4 MiB covers JSON escaping.
const MaxLineBytes = 4 << 20

// Header is the first NDJSON line of a batch body.
type Header struct {
	BatchID       uuid.UUID `json:"batch_id"`
	Node          string    `json:"node"` // sender node_id
	Channel       string    `json:"channel"`
	SchemaVersion int64     `json:"schema_version"`
	FromNo        int64     `json:"from_no"` // exclusive
	ToNo          int64     `json:"to_no"`   // inclusive
	TxnCount      int       `json:"txn_count"`
	RowCount      int       `json:"row_count"` // rows in THIS body (after routing)
	Epoch         int64     `json:"epoch"`     // sender cursor epoch; bumped by every deliberate cursor reset (0 = unguarded)
}

// Row is one NDJSON row line of a batch body. PK and Row are passed through
// as JSON text and never decoded into floating point values.
type Row struct {
	C      int64           `json:"c"`
	Seq    int64           `json:"seq"`
	Origin string          `json:"origin"`
	T      string          `json:"t"`
	Op     string          `json:"op"`  // "I" | "U" | "D"
	PK     json.RawMessage `json:"pk"`  // JSON object
	Row    json.RawMessage `json:"row"` // JSON object
}
