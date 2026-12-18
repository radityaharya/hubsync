package config

import (
	"strings"
	"testing"
)

// Found by FuzzConfigParse: pgx accepts database_url as a URL with the password
// in the query string and as a keyword/value DSN. Redacted only masked the
// password in the URL userinfo, so String and LogValue printed the others.
func TestConfig_FUZZ_RedactedHidesEveryPasswordForm(t *testing.T) {
	cases := []struct{ name, url string }{
		{"userinfo", "postgres://u:hunter22@h:5432/d"},
		{"query", "postgres://u@h/d?sslmode=disable&password=hunter22"},
		{"query upper", "postgres://u@h/d?PASSWORD=hunter22"},
		{"keyword", "host=h user=u password=hunter22 dbname=d"},
		{"keyword spaced", "host=h password = hunter22 dbname=d"},
		{"keyword quoted", "host=h password='hunter22 x' dbname=d"},
		{"keyword quoted escape", `host=h password='hunter\'22' dbname=d`},
		{"keyword last", "host=h dbname=d password=hunter22"},
		// Semicolon is valid inside a URI query value for libpq/pgx, but Go's
		// url.Values drops any semicolon-containing query pair; the old
		// redactor therefore returned the URL unchanged.
		{"query semicolon", "postgres://u@h/d?password=hunter22;x"},
		{"query semicolon after other param", "postgres://u@h/d?sslmode=disable&password=hunter22;x"},
		// sslpassword protects a client key in pgx URL and keyword/value DSNs.
		{"query sslpassword", "postgres://u@h/d?sslpassword=hunter22"},
		{"query spaced key", "postgres://u@h/d? password =hunter22"},
		{"query percent key", "postgres://u@h/d?%70assword=hunter22"},
		{"keyword sslpassword", "host=h user=u sslpassword=hunter22 dbname=d"},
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
		})
	}
}
