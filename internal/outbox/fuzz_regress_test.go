package outbox

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

// Found by FuzzLastErrorText: Fail stores the cause text in hs_batch.last_error
// (a text column). The cause can carry peer supplied text (a decoded error
// envelope may hold "\u0000") or invalid UTF-8; PostgreSQL rejects both, so the
// UPDATE failed and the failed attempt was never recorded.
func TestOutbox_FUZZ_LastErrorTextIsStorable(t *testing.T) {
	for _, in := range []string{"a\x00b", "a\xffb", "\x00", strings.Repeat("\x00é", 700), "ok"} {
		got := lastErrorText(errors.New(in))
		if !utf8.ValidString(got) || strings.IndexByte(got, 0) >= 0 {
			t.Errorf("lastErrorText(%q) = %q is not storable as PostgreSQL text", in, got)
		}
		if utf8.RuneCountInString(got) > maxLastErrorRunes {
			t.Errorf("lastErrorText(%q) has %d runes, max %d", in, utf8.RuneCountInString(got), maxLastErrorRunes)
		}
	}
	if got := lastErrorText(nil); got != "" {
		t.Errorf("lastErrorText(nil) = %q", got)
	}
	if got := lastErrorText(errors.New("plain")); got != "plain" {
		t.Errorf("lastErrorText changed clean text: %q", got)
	}
}
