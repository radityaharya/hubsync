package wire

import (
	"errors"
	"strings"
	"testing"
)

func TestNewDecoderLimit_ConfigurableCap(t *testing.T) {
	body := `{"batch_id":"0191f2c0-6e1a-7c3b-9d0e-5a1b2c3d4e5f","node":"store1","channel":"trading","schema_version":1,"from_no":0,"to_no":1,"txn_count":1,"row_count":0}` + "\n"
	dec := NewDecoderLimit(strings.NewReader(body), 16)
	if _, err := dec.Header(); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("NewDecoderLimit(16) error = %v, want ErrTooLarge", err)
	}
	if _, err := NewDecoderLimit(strings.NewReader(body), int64(len(body))).Header(); err != nil {
		t.Fatalf("NewDecoderLimit(len) error = %v, want nil", err)
	}
}
