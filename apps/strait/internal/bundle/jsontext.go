package bundle

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// TextOfJSON writes a JSON document so that UnmarshalYAML takes it whoever wrote it. YAML has no pair of escapes for
// one character, as JSON writes an emoji, so such a pair becomes the character. The white space goes, because the
// limit on the size is for what the document says. Keys that appear twice stay, for the read to refuse.
func TextOfJSON(document json.RawMessage) (string, error) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, document); err != nil {
		return "", fmt.Errorf("read bundle: %w", err)
	}
	in := compact.Bytes()
	out := make([]byte, 0, len(in))
	for i := 0; i < len(in); {
		if in[i] != '\\' {
			out = append(out, in[i])
			i++
			continue
		}
		if pair, ok := surrogatePair(in[i:]); ok {
			out = utf8.AppendRune(out, pair)
			i += 2 * escapeLength
			continue
		}
		// An escape is at least two bytes, so that the second of two backslashes starts none.
		out = append(out, in[i], in[i+1])
		i += 2
	}
	return string(out), nil
}

const escapeLength = len(`\u0000`)

func surrogatePair(in []byte) (rune, bool) {
	high, ok := unicodeEscape(in)
	if !ok {
		return 0, false
	}
	low, ok := unicodeEscape(in[escapeLength:])
	if !ok {
		return 0, false
	}
	pair := utf16.DecodeRune(high, low)
	return pair, pair != utf8.RuneError
}

func unicodeEscape(in []byte) (rune, bool) {
	if len(in) < escapeLength || in[0] != '\\' || in[1] != 'u' {
		return 0, false
	}
	value, err := strconv.ParseUint(string(in[2:escapeLength]), 16, 16)
	return rune(value), err == nil
}
