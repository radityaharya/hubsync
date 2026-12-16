package wire

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// LoadTable is one hub-to-store table in a load plan.
type LoadTable struct {
	Table  string `json:"table"`
	Filter string `json:"filter"`
}

// LoadBeginResponse is the body returned by POST /v1/load/begin. Channels is
// the per-channel max commit_no K visible in the exported snapshot.
type LoadBeginResponse struct {
	LoadID   string           `json:"load_id"`
	Snapshot string           `json:"snapshot"`
	Channels map[string]int64 `json:"channels"`
	Tables   []LoadTable      `json:"tables"`
}

// LoadFinishRequest is the body of POST /v1/load/finish.
type LoadFinishRequest struct {
	LoadID string `json:"load_id"`
}

// MarshalJSON encodes nil Channels and Tables as {} and [].
func (r LoadBeginResponse) MarshalJSON() ([]byte, error) {
	channels := r.Channels
	if channels == nil {
		channels = map[string]int64{}
	}
	tables := r.Tables
	if tables == nil {
		tables = []LoadTable{}
	}
	type alias struct {
		LoadID   string           `json:"load_id"`
		Snapshot string           `json:"snapshot"`
		Channels map[string]int64 `json:"channels"`
		Tables   []LoadTable      `json:"tables"`
	}
	return json.Marshal(alias{
		LoadID:   r.LoadID,
		Snapshot: r.Snapshot,
		Channels: channels,
		Tables:   tables,
	})
}

// DecodeLoadBeginResponse strictly decodes a POST /v1/load/begin response.
// Unknown or duplicate fields, missing fields, wrong types, non-integer
// numbers, trailing data and cut bodies are ErrBadBatch.
func DecodeLoadBeginResponse(r io.Reader) (*LoadBeginResponse, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: load begin response: nil reader", ErrBadBatch)
	}
	dec := json.NewDecoder(r)
	dec.UseNumber()
	var out LoadBeginResponse
	err := decodeConfigStruct(dec, []string{"load_id", "snapshot", "channels", "tables"}, func(key string) error {
		switch key {
		case "load_id":
			s, err := decodeConfigString(dec)
			if err != nil {
				return err
			}
			out.LoadID = s
		case "snapshot":
			s, err := decodeConfigString(dec)
			if err != nil {
				return err
			}
			out.Snapshot = s
		case "channels":
			channels, err := decodeLoadChannels(dec)
			if err != nil {
				return err
			}
			out.Channels = channels
		case "tables":
			tables, err := decodeLoadTables(dec)
			if err != nil {
				return err
			}
			out.Tables = tables
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		return nil
	})
	if err != nil {
		return nil, loadDecodeError(err)
	}
	if err := requireJSONEOF(dec); err != nil {
		return nil, loadDecodeError(err)
	}
	if out.Channels == nil {
		out.Channels = map[string]int64{}
	}
	if out.Tables == nil {
		out.Tables = []LoadTable{}
	}
	return &out, nil
}

// DecodeLoadFinishRequest strictly decodes a POST /v1/load/finish body.
func DecodeLoadFinishRequest(r io.Reader) (*LoadFinishRequest, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: load finish request: nil reader", ErrBadBatch)
	}
	dec := json.NewDecoder(r)
	dec.UseNumber()
	var out LoadFinishRequest
	err := decodeConfigStruct(dec, []string{"load_id"}, func(key string) error {
		if key != "load_id" {
			return fmt.Errorf("unknown field %q", key)
		}
		s, err := decodeConfigString(dec)
		if err != nil {
			return err
		}
		out.LoadID = s
		return nil
	})
	if err != nil {
		return nil, loadDecodeError(err)
	}
	if err := requireJSONEOF(dec); err != nil {
		return nil, loadDecodeError(err)
	}
	return &out, nil
}

func decodeLoadChannels(dec *json.Decoder) (map[string]int64, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '{' {
		return nil, errors.New("expected JSON object")
	}
	out := map[string]int64{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := kt.(string)
		if !ok {
			return nil, errors.New("expected field name")
		}
		if _, dup := out[key]; dup {
			return nil, fmt.Errorf("duplicate field %q", key)
		}
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		num, ok := tok.(json.Number)
		if !ok {
			return nil, fmt.Errorf("channel %q: expected JSON integer", key)
		}
		v, err := strconv.ParseInt(string(num), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("channel %q: invalid JSON integer %q", key, string(num))
		}
		out[key] = v
	}
	tok, err = dec.Token()
	if err != nil {
		return nil, err
	}
	d, ok = tok.(json.Delim)
	if !ok || d != '}' {
		return nil, errors.New("expected end of object")
	}
	return out, nil
}

func decodeLoadTables(dec *json.Decoder) ([]LoadTable, error) {
	out := []LoadTable{}
	err := decodeConfigArray(dec, func() error {
		var t LoadTable
		err := decodeConfigStruct(dec, []string{"table"}, func(key string) error {
			switch key {
			case "table":
				s, err := decodeConfigString(dec)
				if err != nil {
					return err
				}
				t.Table = s
			case "filter":
				s, err := decodeConfigString(dec)
				if err != nil {
					return err
				}
				t.Filter = s
			default:
				return fmt.Errorf("unknown field %q", key)
			}
			return nil
		})
		if err != nil {
			return err
		}
		out = append(out, t)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func requireJSONEOF(dec *json.Decoder) error {
	tok, err := dec.Token()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("trailing data: %w", err)
	}
	_ = tok
	return errors.New("trailing data")
}

func loadDecodeError(err error) error {
	// json.Decoder reports a body cut between tokens as a bare EOF. A partial
	// body is a truncated response, never a clean end (D-018).
	if errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		err = io.ErrUnexpectedEOF
	}
	return fmt.Errorf("%w: load: %w", ErrBadBatch, err)
}
