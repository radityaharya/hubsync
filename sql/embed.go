package sqlfs // import "hubsync/sql"

import "embed"

//go:embed *.sql
var FS embed.FS

// Must reads an embedded SQL file; it panics if the file is missing.
// Use only in package-level var initialisers.
func Must(name string) string {
	b, err := FS.ReadFile(name)
	if err != nil {
		panic("sqlfs: missing " + name + ": " + err.Error())
	}
	return string(b)
}
