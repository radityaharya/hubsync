package main

// commit and date are stamped by release builds with -ldflags, for example
// -X main.version=v1.2.3 -X main.commit=<sha> -X main.date=<RFC3339>.
// The version variable itself is declared in main.go so the Cobra root and
// every subcommand continue to share it.
var (
	commit = ""
	date   = ""
)

func init() {
	if commit == "" && date == "" {
		return
	}
	suffix := commit
	if date != "" {
		if suffix != "" {
			suffix += ", "
		}
		suffix += date
	}
	version += " (" + suffix + ")"
}
