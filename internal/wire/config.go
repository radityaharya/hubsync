package wire

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// ConfigResponse is the body of GET /v1/config.
type ConfigResponse struct {
	ConfigVersion int64           `json:"config_version"`
	Channels      []ChannelConfig `json:"channels"`
	Tables        []TableConfig   `json:"tables"`
	Routes        []RouteConfig   `json:"routes"`
}

// ChannelConfig is one hs_channel row.
type ChannelConfig struct {
	Channel         string `json:"channel"`
	Priority        int    `json:"priority"`
	MaxRows         int    `json:"max_rows"`
	MaxBytes        int64  `json:"max_bytes"`
	ReservedWorkers int    `json:"reserved_workers"`
	Enabled         bool   `json:"enabled"`
}

// TableConfig is one hs_table row.
type TableConfig struct {
	Table       string   `json:"table"`
	Channel     string   `json:"channel"`
	CaptureMode string   `json:"capture_mode"`
	PKCols      []string `json:"pk_cols"`
	OwnerKey    string   `json:"owner_key,omitempty"`
}

// RouteConfig is one hs_route row.
type RouteConfig struct {
	Table     string `json:"table"`
	FromGroup string `json:"from_group"`
	ToGroup   string `json:"to_group"`
	Filter    string `json:"filter"`
	LWW       bool   `json:"lww"`
	Enabled   bool   `json:"enabled"`
}

// DecodeConfig decodes a /v1/config response strictly. Unknown fields,
// duplicate fields, missing required fields, non-integer numbers, trailing
// data and cut bodies are bad_batch errors.
func DecodeConfig(r io.Reader) (*ConfigResponse, error) {
	dec := json.NewDecoder(r)
	dec.UseNumber()

	var cfg ConfigResponse
	err := decodeConfigStruct(dec, []string{"config_version", "channels", "tables", "routes"}, func(key string) error {
		switch key {
		case "config_version":
			v, err := decodeConfigInt64(dec)
			if err != nil {
				return fmt.Errorf("config_version: %w", err)
			}
			cfg.ConfigVersion = v
		case "channels":
			channels, err := decodeConfigChannels(dec)
			if err != nil {
				return fmt.Errorf("channels: %w", err)
			}
			cfg.Channels = channels
		case "tables":
			tables, err := decodeConfigTables(dec)
			if err != nil {
				return fmt.Errorf("tables: %w", err)
			}
			cfg.Tables = tables
		case "routes":
			routes, err := decodeConfigRoutes(dec)
			if err != nil {
				return fmt.Errorf("routes: %w", err)
			}
			cfg.Routes = routes
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		return nil
	})
	if err != nil {
		// json.Decoder reports a body cut between tokens as a bare EOF. A
		// partial config is a truncated body, never a clean end (D-018).
		if errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("%w: config: %w", ErrBadBatch, err)
	}

	tok, err := dec.Token()
	if errors.Is(err, io.EOF) {
		return &cfg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%w: config: trailing data: %w", ErrBadBatch, err)
	}
	_ = tok
	return nil, fmt.Errorf("%w: config: trailing data", ErrBadBatch)
}

// EncodeConfig writes c as one JSON object. Nil collections encode as empty
// arrays.
func EncodeConfig(w io.Writer, c *ConfigResponse) error {
	if c == nil {
		return errors.New("wire: nil config")
	}
	out := *c
	if out.Channels == nil {
		out.Channels = []ChannelConfig{}
	}
	if out.Tables == nil {
		out.Tables = []TableConfig{}
	} else {
		tables := make([]TableConfig, len(out.Tables))
		copy(tables, out.Tables)
		for i := range tables {
			if tables[i].PKCols == nil {
				tables[i].PKCols = []string{}
			}
		}
		out.Tables = tables
	}
	if out.Routes == nil {
		out.Routes = []RouteConfig{}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(out); err != nil {
		return fmt.Errorf("wire: encode config: %w", err)
	}
	b := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if _, err := w.Write(b); err != nil {
		return fmt.Errorf("wire: write config: %w", err)
	}
	return nil
}

func decodeConfigStruct(dec *json.Decoder, required []string, onField func(key string) error) error {
	seen := make(map[string]bool, len(required))
	err := decodeConfigObject(dec, func(key string) error {
		if err := onField(key); err != nil {
			return err
		}
		seen[key] = true
		return nil
	})
	if err != nil {
		return err
	}
	for _, key := range required {
		if !seen[key] {
			return fmt.Errorf("missing field %q", key)
		}
	}
	return nil
}

func decodeConfigObject(dec *json.Decoder, onField func(key string) error) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '{' {
		return errors.New("expected JSON object")
	}
	seen := make(map[string]bool)
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := kt.(string)
		if !ok {
			return errors.New("expected field name")
		}
		if seen[key] {
			return fmt.Errorf("duplicate field %q", key)
		}
		seen[key] = true
		if err := onField(key); err != nil {
			return err
		}
	}
	tok, err = dec.Token()
	if err != nil {
		return err
	}
	d, ok = tok.(json.Delim)
	if !ok || d != '}' {
		return errors.New("expected end of object")
	}
	return nil
}

func decodeConfigArray(dec *json.Decoder, elem func() error) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '[' {
		return errors.New("expected JSON array")
	}
	for dec.More() {
		if err := elem(); err != nil {
			return err
		}
	}
	tok, err = dec.Token()
	if err != nil {
		return err
	}
	d, ok = tok.(json.Delim)
	if !ok || d != ']' {
		return errors.New("expected end of array")
	}
	return nil
}

func decodeConfigString(dec *json.Decoder) (string, error) {
	tok, err := dec.Token()
	if err != nil {
		return "", err
	}
	s, ok := tok.(string)
	if !ok {
		return "", errors.New("expected JSON string")
	}
	return s, nil
}

func decodeConfigBool(dec *json.Decoder) (bool, error) {
	tok, err := dec.Token()
	if err != nil {
		return false, err
	}
	b, ok := tok.(bool)
	if !ok {
		return false, errors.New("expected JSON boolean")
	}
	return b, nil
}

func decodeConfigInt64(dec *json.Decoder) (int64, error) {
	tok, err := dec.Token()
	if err != nil {
		return 0, err
	}
	num, ok := tok.(json.Number)
	if !ok {
		return 0, errors.New("expected JSON integer")
	}
	v, err := strconv.ParseInt(string(num), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid JSON integer %q", string(num))
	}
	return v, nil
}

func decodeConfigInt(dec *json.Decoder) (int, error) {
	v, err := decodeConfigInt64(dec)
	if err != nil {
		return 0, err
	}
	if int64(int(v)) != v {
		return 0, errors.New("integer out of range")
	}
	return int(v), nil
}

func decodeConfigStringSlice(dec *json.Decoder) ([]string, error) {
	out := []string{}
	err := decodeConfigArray(dec, func() error {
		s, err := decodeConfigString(dec)
		if err != nil {
			return err
		}
		out = append(out, s)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func decodeConfigChannels(dec *json.Decoder) ([]ChannelConfig, error) {
	out := []ChannelConfig{}
	err := decodeConfigArray(dec, func() error {
		var c ChannelConfig
		err := decodeConfigStruct(dec,
			[]string{"channel", "priority", "max_rows", "max_bytes", "reserved_workers", "enabled"},
			func(key string) error {
				switch key {
				case "channel":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					c.Channel = s
				case "priority":
					v, err := decodeConfigInt(dec)
					if err != nil {
						return err
					}
					c.Priority = v
				case "max_rows":
					v, err := decodeConfigInt(dec)
					if err != nil {
						return err
					}
					c.MaxRows = v
				case "max_bytes":
					v, err := decodeConfigInt64(dec)
					if err != nil {
						return err
					}
					c.MaxBytes = v
				case "reserved_workers":
					v, err := decodeConfigInt(dec)
					if err != nil {
						return err
					}
					c.ReservedWorkers = v
				case "enabled":
					v, err := decodeConfigBool(dec)
					if err != nil {
						return err
					}
					c.Enabled = v
				default:
					return fmt.Errorf("unknown field %q", key)
				}
				return nil
			})
		if err != nil {
			return err
		}
		out = append(out, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func decodeConfigTables(dec *json.Decoder) ([]TableConfig, error) {
	out := []TableConfig{}
	err := decodeConfigArray(dec, func() error {
		var t TableConfig
		err := decodeConfigStruct(dec,
			[]string{"table", "channel", "capture_mode", "pk_cols"},
			func(key string) error {
				switch key {
				case "table":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					t.Table = s
				case "channel":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					t.Channel = s
				case "capture_mode":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					t.CaptureMode = s
				case "pk_cols":
					cols, err := decodeConfigStringSlice(dec)
					if err != nil {
						return err
					}
					t.PKCols = cols
				case "owner_key":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					t.OwnerKey = s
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

func decodeConfigRoutes(dec *json.Decoder) ([]RouteConfig, error) {
	out := []RouteConfig{}
	err := decodeConfigArray(dec, func() error {
		var r RouteConfig
		err := decodeConfigStruct(dec,
			[]string{"table", "from_group", "to_group", "filter", "lww", "enabled"},
			func(key string) error {
				switch key {
				case "table":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					r.Table = s
				case "from_group":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					r.FromGroup = s
				case "to_group":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					r.ToGroup = s
				case "filter":
					s, err := decodeConfigString(dec)
					if err != nil {
						return err
					}
					r.Filter = s
				case "lww":
					v, err := decodeConfigBool(dec)
					if err != nil {
						return err
					}
					r.LWW = v
				case "enabled":
					v, err := decodeConfigBool(dec)
					if err != nil {
						return err
					}
					r.Enabled = v
				default:
					return fmt.Errorf("unknown field %q", key)
				}
				return nil
			})
		if err != nil {
			return err
		}
		out = append(out, r)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
