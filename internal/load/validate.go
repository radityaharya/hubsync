package load

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	"hubsync/internal/syncconf"
)

// ValidSnapshotID reports whether s consists only of characters PostgreSQL
// uses in pg_export_snapshot identifiers ([0-9A-F-]). The id is interpolated
// into SET TRANSACTION SNAPSHOT, which cannot be parameterised.
func ValidSnapshotID(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= '0' && c <= '9') || (c >= 'A' && c <= 'F') || c == '-' {
			continue
		}
		return false
	}
	return true
}

// NewRandomID returns a random 128-bit load id as lowercase hex.
func NewRandomID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("load: random id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// SplitTableName splits a schema-qualified table name. A bare name defaults
// to schema public.
func SplitTableName(raw string) (schema, name string, err error) {
	if raw == "" {
		return "", "", errors.New("load: empty table name")
	}
	if strings.IndexByte(raw, 0) >= 0 {
		// pgx.Identifier.Sanitize drops NUL bytes, which would quote to a
		// different, valid identifier. PostgreSQL names cannot contain NUL.
		return "", "", errors.New("load: table name contains a NUL byte")
	}
	parts := strings.Split(raw, ".")
	switch len(parts) {
	case 1:
		schema, name = "public", parts[0]
	case 2:
		schema, name = parts[0], parts[1]
	default:
		return "", "", fmt.Errorf("load: table name %q is not schema.table", raw)
	}
	if schema == "" || name == "" {
		return "", "", fmt.Errorf("load: table name %q is not schema.table", raw)
	}
	return schema, name, nil
}

// QuoteTable quotes a schema-qualified table name for SQL.
func QuoteTable(raw string) (string, error) {
	schema, name, err := SplitTableName(raw)
	if err != nil {
		return "", err
	}
	return pgx.Identifier{schema, name}.Sanitize(), nil
}

// QuoteColumn quotes a single column identifier for SQL. Callers handling a
// name from outside the catalog should use QuoteColumnChecked: PostgreSQL names
// cannot contain NUL, and pgx.Identifier.Sanitize drops NUL bytes silently.
func QuoteColumn(col string) string {
	return pgx.Identifier{col}.Sanitize()
}

// QuoteColumnChecked validates and quotes a column identifier for SQL,
// rejecting NUL bytes rather than quoting to a different, valid identifier.
func QuoteColumnChecked(col string) (string, error) {
	if strings.IndexByte(col, 0) >= 0 {
		return "", errors.New("load: column name contains a NUL byte")
	}
	return QuoteColumn(col), nil
}

// RewriteFilter replaces every :target lexer token in a validated route filter
// with the target node id rendered as a SQL string literal. String literals and
// casts are left untouched (D-020). The filter is validated by FilterTokens.
func RewriteFilter(expr, target string) (string, error) {
	toks, err := syncconf.FilterTokens(expr)
	if err != nil {
		return "", err
	}
	lit := "'" + strings.ReplaceAll(target, "'", "''") + "'"
	var b strings.Builder
	last := 0
	for _, tok := range toks {
		if tok.Kind != "param" {
			continue
		}
		if tok.Val != "target" {
			return "", fmt.Errorf("load: unsupported filter parameter :%s", tok.Val)
		}
		b.WriteString(expr[last:tok.Start])
		// The literal must stay a token of its own: "'a':target" would fuse
		// into the one literal 'a''x', and "AND:target" into AND'x'.
		if tok.Start > 0 && glues(expr[tok.Start-1]) {
			b.WriteByte(' ')
		}
		b.WriteString(lit)
		if tok.End < len(expr) && glues(expr[tok.End]) {
			b.WriteByte(' ')
		}
		last = tok.End
	}
	b.WriteString(expr[last:])
	return b.String(), nil
}

// glues reports whether c, directly next to the substituted literal, would
// merge with it into one token (identifier, number, doubled quote, prefix).
func glues(c byte) bool {
	return c == '_' || c == '.' || c == '\'' || c == '$' || c >= 0x80 ||
		(c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}
