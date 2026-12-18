package config

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// Found by FuzzConfigParse: pgx accepts database_url as a URL with the password
// in the query string and as a keyword/value DSN. Redacted only masked the
// password in the URL userinfo, so String and LogValue printed the others.
func TestConfig_FUZZ_RedactedHidesEveryPasswordForm(t *testing.T) {
	clearPGEnv(t)
	cases := []struct{ name, url string }{
		{"userinfo", "postgres://u:hunter22@h:5432/d"},
		{"query", "postgres://u@h/d?sslmode=disable&password=hunter22"},
		{"query upper", "postgres://u@h/d?PASSWORD=hunter22"},
		{"keyword", "host=h user=u password=hunter22 dbname=d"},
		{"keyword spaced", "host=h password = hunter22 dbname=d"},
		{"keyword quoted", "host=h password='hunter22 x' dbname=d"},
		{"keyword quoted escape", `host=h password='hunter\'22' dbname=d`},
		{"keyword last", "host=h dbname=d password=hunter22"},
		// libpq trims raw spaces around query keys and looks for the userinfo
		// terminator '@' before the first '/', even before a path exists; both
		// forms carry a real pgx password that net/url did not see.
		{"query key leading space", "postgres://u@h/d? password=hunter22"},
		{"query key trailing space", "postgres://u@h/d?password =hunter22"},
		{"query key both spaces", "postgres://u@h/d?  password  =hunter22"},
		{"query semicolon", "postgres://u@h/d?password=hunter22;x"},
		{"query semicolon after other param", "postgres://u@h/d?sslmode=disable&password=hunter22;x"},
		{"query percent key", "postgres://u@h/d?%70assword=hunter22"},
		{"userinfo-like before path", "postgres://host?foo=bar:hunter22@qux/db"},
		{"query after userinfo-like at", "postgres://host?foo=bar@qux/db?password=hunter22"},
		// sslpassword decrypts the client key and is a secret too.
		{"query sslpassword", "postgres://u@h/d?sslpassword=hunter22"},
		{"keyword sslpassword", "host=h sslpassword='hunter22' user=u dbname=d"},
		{"keyword sslpassword unquoted", "host=h user=u sslpassword=hunter22 dbname=d"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := validAgentConfig()
			c.DatabaseURL = tc.url
			for name, out := range map[string]string{
				"Redacted": c.Redacted().DatabaseURL,
				"String":   c.String(),
				"LogValue": c.LogValue().String(),
			} {
				if strings.Contains(out, "hunter") {
					t.Errorf("%s leaked the password: %s", name, out)
				}
			}
			if !strings.Contains(c.Redacted().DatabaseURL, "h") {
				t.Errorf("redaction dropped the whole value")
			}
			// pgconn.Config has no field for sslpassword, so those cases rely on
			// the substring assertions above.
			if orig, err := pgconn.ParseConfig(tc.url); err == nil && orig.Password != "" {
				red, err := pgconn.ParseConfig(c.Redacted().DatabaseURL)
				if err == nil && red.Password == orig.Password {
					t.Errorf("Redacted left the pgx password usable in %q", c.Redacted().DatabaseURL)
				}
			}
		})
	}
}

// Operator-mistyped raw '/' or extra '@' in a password used to print the
// password verbatim or leave the tail after an extra '@' in the log. Ambiguous
// values must fail closed instead of guessing where the password ended.
func TestConfig_FUZZ_RedactedFailsClosedOnAmbiguousURL(t *testing.T) {
	clearPGEnv(t)
	cases := []struct{ name, url, token string }{
		{"raw slash in password", "postgres://u:pa/ss@h/d", "pa/ss"},
		{"raw slash numeric port", "postgres://u:1234/ss@h/d", "1234/ss"},
		{"extra at in password", "postgres://u:p@ss@h/d", "p@ss"},
		{"raw slash before query with at", "postgres://u:1234/ss?a=b@h/d", "1234/ss?a=b"},
		{"raw slash path before query with at", "postgres://u:ab/c?d=e@h/d", "ab/c?d=e"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := redactURLPassword(tc.url); got != "REDACTED" {
				t.Fatalf("redactURLPassword(%q) = %q, want REDACTED", tc.url, got)
			}
			c := validAgentConfig()
			c.DatabaseURL = tc.url
			for name, out := range map[string]string{
				"Redacted": c.Redacted().DatabaseURL,
				"String":   c.String(),
				"LogValue": c.LogValue().String(),
			} {
				if strings.Contains(out, tc.token) || strings.Contains(out, "ss@h") {
					t.Errorf("%s leaked part of %q: %s", name, tc.token, out)
				}
			}
		})
	}
}

// env DSN forms with leading whitespace or an uppercase scheme bypassed URL
// detection and reached the keyword scanner verbatim.
func TestConfig_FUZZ_RedactedURLSchemeAndLeadingSpace(t *testing.T) {
	clearPGEnv(t)
	cases := []struct{ name, in, want string }{
		{"leading space", " postgres://u:hunter22@h/d", " postgres://u:REDACTED@h/d"},
		{"leading tab", "\tpostgres://u:hunter22@h/d", "\tpostgres://u:REDACTED@h/d"},
		{"uppercase scheme", "POSTGRES://u:hunter22@h/d", "POSTGRES://u:REDACTED@h/d"},
		{"mixed case plural scheme", "PostgreSQL://u@h/d?password=hunter22", "PostgreSQL://u@h/d?password=REDACTED"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := redactURLPassword(tc.in); got != tc.want {
				t.Fatalf("redactURLPassword(%q) = %q, want %q", tc.in, got, tc.want)
			}
			c := validAgentConfig()
			c.DatabaseURL = tc.in
			for name, out := range map[string]string{
				"Redacted": c.Redacted().DatabaseURL,
				"String":   c.String(),
				"LogValue": c.LogValue().String(),
			} {
				if strings.Contains(out, "hunter") {
					t.Errorf("%s leaked the password: %s", name, out)
				}
			}
		})
	}
}

// pgx rejects malformed query pairs (missing or repeated '='); redaction must
// fail closed like the doc says rather than passing malformed pairs through.
func TestConfig_FUZZ_RedactedFailsClosedOnMalformedQuery(t *testing.T) {
	clearPGEnv(t)
	for _, in := range []string{
		"postgres://u@h/d? password",
		"postgres://u@h/d?password=hunter22=extra",
		"postgres://u@h/d?foo=bar&&password=hunter22",
		"postgres://u@h/d?%zz=hunter22",
	} {
		t.Run(in, func(t *testing.T) {
			if got := redactURLPassword(in); got != "REDACTED" {
				t.Fatalf("redactURLPassword(%q) = %q, want REDACTED", in, got)
			}
		})
	}
	if got := redactURLPassword("postgres://u@h/d?"); got != "postgres://u@h/d?" {
		t.Fatalf("empty query = %q, want preserved", got)
	}
}

// Property check against pgconn.ParseConfig: for every accepted password form,
// the redacted value neither contains the password nor parses back with it.
func TestConfig_FUZZ_RedactedPropertiesAgainstPGX(t *testing.T) {
	clearPGEnv(t)
	secrets := []string{"hunter22", "p@ssword", "pa/ssword", "1234/ssword", "s3cr3t-Pass"}
	templates := []struct{ name, format string }{
		{"userinfo", "postgres://u:%s@h/d"},
		{"query", "postgres://u@h/d?password=%s"},
		{"query spaced", "postgres://u@h/d? password =%s"},
		{"query sslpassword", "postgres://u@h/d?sslpassword=%s"},
		{"keyword", "host=h password='%s' user=u dbname=d"},
		{"keyword sslpassword", "host=h sslpassword='%s' user=u dbname=d"},
	}
	for _, secret := range secrets {
		for _, tmpl := range templates {
			t.Run(tmpl.name+"/"+secret, func(t *testing.T) {
				dsn := fmt.Sprintf(tmpl.format, secret)
				red := redactURLPassword(dsn)
				if red == "" || strings.Contains(red, secret) {
					t.Fatalf("redactURLPassword(%q) = %q leaked the secret", dsn, red)
				}
				orig, err := pgconn.ParseConfig(dsn)
				if err == nil && orig.Password != "" && orig.Password != "REDACTED" {
					if strings.Contains(red, orig.Password) {
						t.Fatalf("redacted %q still contains parsed password %q", red, orig.Password)
					}
					if rr, rerr := pgconn.ParseConfig(red); rerr == nil && rr.Password == orig.Password {
						t.Fatalf("redacted %q still parses password %q", red, orig.Password)
					}
				}
				c := validAgentConfig()
				c.DatabaseURL = dsn
				if strings.Contains(c.String(), secret) || strings.Contains(c.LogValue().String(), secret) {
					t.Fatalf("Config logging leaked %q for %q", secret, dsn)
				}
			})
		}
	}
}
