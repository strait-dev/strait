package queue

import (
	"errors"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	int64Bits = 64
	// firstPrintableByte ends the control characters JSON has to escape.
	firstPrintableByte = 0x20
)

var errPgQueReadyEventSyntax = errors.New("pgque: malformed ready event")

// decodePgQueReadyEvent reads the payload marshalPgQueReadyEventText writes: one
// JSON object whose values are strings and integers. It also takes the same
// object with other spacing or member order, and ignores members it does not
// know, so a payload built another way still reads.
//
// A dequeue decodes every event of a batch, so the strings of the result share
// payload's memory and a decode allocates only for a string that holds an
// escape.
func decodePgQueReadyEvent(payload string) (pgQueReadyEvent, error) {
	var event pgQueReadyEvent
	r := pgQuePayloadReader{rest: payload}
	if !r.consume('{') {
		return pgQueReadyEvent{}, errPgQueReadyEventSyntax
	}
	if !r.consume('}') {
		for {
			name, ok := r.text()
			if !ok || !r.consume(':') || !r.member(name, &event) {
				return pgQueReadyEvent{}, errPgQueReadyEventSyntax
			}
			if r.consume(',') {
				continue
			}
			if !r.consume('}') {
				return pgQueReadyEvent{}, errPgQueReadyEventSyntax
			}
			break
		}
	}
	r.space()
	if r.rest != "" {
		return pgQueReadyEvent{}, errPgQueReadyEventSyntax
	}
	return event, nil
}

// pgQuePayloadReader reads a ready event from the front of rest.
type pgQuePayloadReader struct {
	rest string
}

// member reads the value of the member called name into event.
func (r *pgQuePayloadReader) member(name string, event *pgQueReadyEvent) bool {
	var ok bool
	switch name {
	case "run_id":
		event.RunID, ok = r.text()
	case "route_key":
		event.RouteKey, ok = r.text()
	case "generation":
		event.Generation, ok = r.integer(int64Bits)
	case "priority":
		var priority int64
		priority, ok = r.integer(strconv.IntSize)
		event.Priority = int(priority)
	default:
		ok = r.skipScalar()
	}
	return ok
}

func (r *pgQuePayloadReader) space() {
	for r.rest != "" {
		switch r.rest[0] {
		case ' ', '\t', '\n', '\r':
			r.rest = r.rest[1:]
		default:
			return
		}
	}
}

// consume takes c when it is the next byte after any spacing.
func (r *pgQuePayloadReader) consume(c byte) bool {
	r.space()
	if r.rest == "" || r.rest[0] != c {
		return false
	}
	r.rest = r.rest[1:]
	return true
}

// text reads a JSON string.
func (r *pgQuePayloadReader) text() (string, bool) {
	if !r.consume('"') {
		return "", false
	}
	escaped := false
	for i := 0; i < len(r.rest); i++ {
		switch c := r.rest[i]; {
		case c == '"':
			value := r.rest[:i]
			r.rest = r.rest[i+1:]
			if escaped {
				return unescapePgQueString(value)
			}
			return value, true
		case c == '\\':
			escaped = true
			i++
		case c < firstPrintableByte:
			return "", false
		}
	}
	return "", false
}

// integer reads a JSON number with no fraction or exponent.
func (r *pgQuePayloadReader) integer(bits int) (int64, bool) {
	r.space()
	end := 0
	if end < len(r.rest) && r.rest[end] == '-' {
		end++
	}
	first := end
	for end < len(r.rest) && r.rest[end] >= '0' && r.rest[end] <= '9' {
		end++
	}
	if end == first || (end-first > 1 && r.rest[first] == '0') {
		return 0, false
	}
	value, err := strconv.ParseInt(r.rest[:end], 10, bits)
	r.rest = r.rest[end:]
	return value, err == nil
}

// skipScalar reads past the value of a member the event does not have.
func (r *pgQuePayloadReader) skipScalar() bool {
	r.space()
	for _, literal := range [...]string{"true", "false", "null"} {
		if rest, ok := strings.CutPrefix(r.rest, literal); ok {
			r.rest = rest
			return true
		}
	}
	if strings.HasPrefix(r.rest, `"`) {
		_, ok := r.text()
		return ok
	}
	_, ok := r.integer(int64Bits)
	return ok
}

// unescapePgQueString resolves the escapes of the inside of a JSON string.
func unescapePgQueString(value string) (string, bool) {
	out := make([]byte, 0, len(value))
	for i := 0; i < len(value); i++ {
		if value[i] != '\\' {
			out = append(out, value[i])
			continue
		}
		i++
		if i == len(value) {
			return "", false
		}
		if value[i] != 'u' {
			c, ok := unescapedByte(value[i])
			if !ok {
				return "", false
			}
			out = append(out, c)
			continue
		}
		const escapeLen = len("uXXXX")
		if len(value)-i < escapeLen {
			return "", false
		}
		code, err := strconv.ParseUint(value[i+1:i+escapeLen], 16, 16)
		// The encoder escapes only control characters, so half of a
		// surrogate pair is not a payload of ours.
		if err != nil || utf16.IsSurrogate(rune(code)) {
			return "", false
		}
		out = utf8.AppendRune(out, rune(code))
		i += 4
	}
	return string(out), true
}

// unescapedByte is the byte a one character escape stands for.
func unescapedByte(escape byte) (byte, bool) {
	switch escape {
	case '"', '\\', '/':
		return escape, true
	case 'b':
		return '\b', true
	case 'f':
		return '\f', true
	case 'n':
		return '\n', true
	case 'r':
		return '\r', true
	case 't':
		return '\t', true
	default:
		return 0, false
	}
}
