package wire

import (
	"errors"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

const maxJSONDepth = 1000

var (
	errJSONSyntax   = errors.New("invalid JSON")
	errJSONTrailing = errors.New("trailing data after JSON object")
)

const (
	keyBatchID uint32 = 1 << iota
	keyNode
	keyChannel
	keySchemaVersion
	keyFromNo
	keyToNo
	keyTxnCount
	keyRowCount
	keyC
	keySeq
	keyOrigin
	keyT
	keyOp
	keyPK
	keyRow
	keyEpoch
)

const (
	headerRequiredFields = keyBatchID | keyNode | keyChannel | keySchemaVersion |
		keyFromNo | keyToNo | keyTxnCount | keyRowCount
	rowRequiredFields = keyC | keySeq | keyOrigin | keyT | keyOp | keyPK | keyRow
)

type knownKey struct {
	name string
	bit  uint32
}

// knownKeys is the union of header and row field names. Field handlers reject
// keys that do not belong to their object.
var knownKeys = [...]knownKey{
	{"batch_id", keyBatchID},
	{"node", keyNode},
	{"channel", keyChannel},
	{"schema_version", keySchemaVersion},
	{"from_no", keyFromNo},
	{"to_no", keyToNo},
	{"txn_count", keyTxnCount},
	{"row_count", keyRowCount},
	{"epoch", keyEpoch},
	{"c", keyC},
	{"seq", keySeq},
	{"origin", keyOrigin},
	{"t", keyT},
	{"op", keyOp},
	{"pk", keyPK},
	{"row", keyRow},
}

type jsonParser struct {
	b     []byte
	i     int
	depth int
}

func (p *jsonParser) skipSpace() {
	for p.i < len(p.b) {
		switch p.b[p.i] {
		case ' ', '\t', '\r', '\n':
			p.i++
		default:
			return
		}
	}
}

// parseObject parses a top-level JSON object, calling handle for every field
// with the raw bytes of its value. Keys are exact and unique; every key in
// required must be present.
func (p *jsonParser) parseObject(handle func(key string, raw []byte) error, required uint32) error {
	p.skipSpace()
	if p.i >= len(p.b) || p.b[p.i] != '{' {
		return errJSONSyntax
	}
	p.i++
	p.skipSpace()
	var seen uint32
	if p.i < len(p.b) && p.b[p.i] == '}' {
		p.i++
		p.skipSpace()
		if p.i != len(p.b) {
			return errJSONTrailing
		}
		if seen&required != required {
			return errors.New("missing required field")
		}
		return nil
	}
	for {
		p.skipSpace()
		if p.i >= len(p.b) || p.b[p.i] != '"' {
			return errJSONSyntax
		}
		end, ok := scanJSONString(p.b, p.i)
		if !ok {
			return errJSONSyntax
		}
		key, bit, ok := canonicalKey(p.b[p.i:end])
		if !ok {
			return errors.New("unknown field")
		}
		if seen&bit != 0 {
			return errors.New("duplicate field")
		}
		seen |= bit
		p.i = end
		p.skipSpace()
		if p.i >= len(p.b) || p.b[p.i] != ':' {
			return errJSONSyntax
		}
		p.i++
		start, valEnd, ok := p.parseValue()
		if !ok {
			return errJSONSyntax
		}
		if err := handle(key, p.b[start:valEnd]); err != nil {
			return err
		}
		p.skipSpace()
		if p.i >= len(p.b) {
			return errJSONSyntax
		}
		switch p.b[p.i] {
		case ',':
			p.i++
			continue
		case '}':
			p.i++
			p.skipSpace()
			if p.i != len(p.b) {
				return errJSONTrailing
			}
			if seen&required != required {
				return errors.New("missing required field")
			}
			return nil
		default:
			return errJSONSyntax
		}
	}
}

func (p *jsonParser) parseValue() (int, int, bool) {
	p.skipSpace()
	start := p.i
	if p.i >= len(p.b) {
		return 0, 0, false
	}
	switch p.b[p.i] {
	case '"':
		end, ok := scanJSONString(p.b, p.i)
		if !ok {
			return 0, 0, false
		}
		p.i = end
		return start, p.i, true
	case '{':
		if !p.parseObjectRaw() {
			return 0, 0, false
		}
		return start, p.i, true
	case '[':
		if !p.parseArrayRaw() {
			return 0, 0, false
		}
		return start, p.i, true
	case 't':
		if !p.matchLiteral("true") {
			return 0, 0, false
		}
		return start, p.i, true
	case 'f':
		if !p.matchLiteral("false") {
			return 0, 0, false
		}
		return start, p.i, true
	case 'n':
		if !p.matchLiteral("null") {
			return 0, 0, false
		}
		return start, p.i, true
	default:
		if !p.parseNumberRaw() {
			return 0, 0, false
		}
		return start, p.i, true
	}
}

func (p *jsonParser) matchLiteral(lit string) bool {
	if p.i+len(lit) > len(p.b) {
		return false
	}
	for k := 0; k < len(lit); k++ {
		if p.b[p.i+k] != lit[k] {
			return false
		}
	}
	p.i += len(lit)
	return true
}

func (p *jsonParser) parseObjectRaw() bool {
	p.depth++
	if p.depth > maxJSONDepth {
		return false
	}
	defer func() { p.depth-- }()
	p.i++ // '{'
	p.skipSpace()
	if p.i < len(p.b) && p.b[p.i] == '}' {
		p.i++
		return true
	}
	for {
		p.skipSpace()
		if p.i >= len(p.b) || p.b[p.i] != '"' {
			return false
		}
		end, ok := scanJSONString(p.b, p.i)
		if !ok {
			return false
		}
		p.i = end
		p.skipSpace()
		if p.i >= len(p.b) || p.b[p.i] != ':' {
			return false
		}
		p.i++
		if _, _, ok := p.parseValue(); !ok {
			return false
		}
		p.skipSpace()
		if p.i >= len(p.b) {
			return false
		}
		switch p.b[p.i] {
		case ',':
			p.i++
			continue
		case '}':
			p.i++
			return true
		default:
			return false
		}
	}
}

func (p *jsonParser) parseArrayRaw() bool {
	p.depth++
	if p.depth > maxJSONDepth {
		return false
	}
	defer func() { p.depth-- }()
	p.i++ // '['
	p.skipSpace()
	if p.i < len(p.b) && p.b[p.i] == ']' {
		p.i++
		return true
	}
	for {
		if _, _, ok := p.parseValue(); !ok {
			return false
		}
		p.skipSpace()
		if p.i >= len(p.b) {
			return false
		}
		switch p.b[p.i] {
		case ',':
			p.i++
			continue
		case ']':
			p.i++
			return true
		default:
			return false
		}
	}
}

func (p *jsonParser) parseNumberRaw() bool {
	if p.i >= len(p.b) {
		return false
	}
	if p.b[p.i] == '-' {
		p.i++
		if p.i >= len(p.b) {
			return false
		}
	}
	switch {
	case p.b[p.i] == '0':
		p.i++
	case p.b[p.i] >= '1' && p.b[p.i] <= '9':
		p.i++
		for p.i < len(p.b) && p.b[p.i] >= '0' && p.b[p.i] <= '9' {
			p.i++
		}
	default:
		return false
	}
	if p.i < len(p.b) && p.b[p.i] == '.' {
		p.i++
		if p.i >= len(p.b) || p.b[p.i] < '0' || p.b[p.i] > '9' {
			return false
		}
		for p.i < len(p.b) && p.b[p.i] >= '0' && p.b[p.i] <= '9' {
			p.i++
		}
	}
	if p.i < len(p.b) && (p.b[p.i] == 'e' || p.b[p.i] == 'E') {
		p.i++
		if p.i < len(p.b) && (p.b[p.i] == '+' || p.b[p.i] == '-') {
			p.i++
		}
		if p.i >= len(p.b) || p.b[p.i] < '0' || p.b[p.i] > '9' {
			return false
		}
		for p.i < len(p.b) && p.b[p.i] >= '0' && p.b[p.i] <= '9' {
			p.i++
		}
	}
	return true
}

// scanJSONString validates a JSON string starting at b[start] == '"' and
// returns the index just past the closing quote.
func scanJSONString(b []byte, start int) (int, bool) {
	if start >= len(b) || b[start] != '"' {
		return start, false
	}
	i := start + 1
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i + 1, true
		}
		if c == '\\' {
			i++
			if i >= len(b) {
				return i, false
			}
			switch b[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i++
			case 'u':
				if i+4 >= len(b) {
					return i, false
				}
				var r rune
				for k := 1; k <= 4; k++ {
					v, ok := hexVal(b[i+k])
					if !ok {
						return i, false
					}
					r = r<<4 | v
				}
				if r == 0 {
					return i, false
				}
				i += 5
			default:
				return i, false
			}
			continue
		}
		if c < 0x20 {
			return i, false
		}
		i++
	}
	return i, false
}

func hexVal(c byte) (rune, bool) {
	switch {
	case c >= '0' && c <= '9':
		return rune(c - '0'), true
	case c >= 'a' && c <= 'f':
		return rune(c-'a') + 10, true
	case c >= 'A' && c <= 'F':
		return rune(c-'A') + 10, true
	}
	return 0, false
}

func parseHex4(b []byte) (rune, bool) {
	if len(b) < 4 {
		return 0, false
	}
	var r rune
	for i := 0; i < 4; i++ {
		v, ok := hexVal(b[i])
		if !ok {
			return 0, false
		}
		r = r<<4 | v
	}
	return r, true
}

// unquoteJSONString decodes a validated JSON string span (including quotes).
func unquoteJSONString(span []byte) (string, bool) {
	if len(span) < 2 || span[0] != '"' || span[len(span)-1] != '"' {
		return "", false
	}
	inner := span[1 : len(span)-1]
	escaped := false
	for _, c := range inner {
		if c == '\\' {
			escaped = true
			break
		}
	}
	if !escaped {
		return string(inner), true
	}
	out := make([]byte, 0, len(inner))
	for i := 0; i < len(inner); {
		c := inner[i]
		if c != '\\' {
			out = append(out, c)
			i++
			continue
		}
		i++
		if i >= len(inner) {
			return "", false
		}
		switch inner[i] {
		case '"':
			out = append(out, '"')
			i++
		case '\\':
			out = append(out, '\\')
			i++
		case '/':
			out = append(out, '/')
			i++
		case 'b':
			out = append(out, '\b')
			i++
		case 'f':
			out = append(out, '\f')
			i++
		case 'n':
			out = append(out, '\n')
			i++
		case 'r':
			out = append(out, '\r')
			i++
		case 't':
			out = append(out, '\t')
			i++
		case 'u':
			r, ok := parseHex4(inner[i+1:])
			if !ok {
				return "", false
			}
			i += 5
			if r >= 0xD800 && r <= 0xDBFF {
				if i+6 <= len(inner) && inner[i] == '\\' && inner[i+1] == 'u' {
					r2, ok := parseHex4(inner[i+2:])
					if !ok {
						return "", false
					}
					if r2 >= 0xDC00 && r2 <= 0xDFFF {
						r = utf16.DecodeRune(r, r2)
						i += 6
					} else {
						r = utf8.RuneError
					}
				} else {
					r = utf8.RuneError
				}
			} else if r >= 0xDC00 && r <= 0xDFFF {
				r = utf8.RuneError
			}
			out = utf8.AppendRune(out, r)
		default:
			return "", false
		}
	}
	return string(out), true
}

func lookupKey(b []byte) (string, uint32, bool) {
	for _, k := range knownKeys {
		if len(b) != len(k.name) {
			continue
		}
		match := true
		for i := 0; i < len(b); i++ {
			if b[i] != k.name[i] {
				match = false
				break
			}
		}
		if match {
			return k.name, k.bit, true
		}
	}
	return "", 0, false
}

func canonicalKey(span []byte) (string, uint32, bool) {
	if len(span) < 2 {
		return "", 0, false
	}
	inner := span[1 : len(span)-1]
	for _, c := range inner {
		if c == '\\' {
			s, ok := unquoteJSONString(span)
			if !ok {
				return "", 0, false
			}
			return lookupKey([]byte(s))
		}
	}
	return lookupKey(inner)
}

func parseJSONStringValue(raw []byte) (string, error) {
	if len(raw) < 2 || raw[0] != '"' {
		return "", errors.New("expected JSON string")
	}
	s, ok := unquoteJSONString(raw)
	if !ok {
		return "", errors.New("invalid JSON string")
	}
	return s, nil
}

func parseJSONInt64Value(raw []byte) (int64, error) {
	if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
		return 0, errors.New("expected JSON integer")
	}
	v, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return 0, errors.New("invalid JSON integer")
	}
	return v, nil
}
