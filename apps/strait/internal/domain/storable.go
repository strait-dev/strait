package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// What PostgreSQL stores is less than what is valid JSON or valid text. A value that only fails in
// the statement that ends a run costs the run that statement, so it is checked before.

// The reasons a jsonb column refuses a value. Each ends a sentence about the value.
var (
	errStorableNotJSON   = errors.New("it is not valid JSON in UTF-8")
	errStorableDepth     = errors.New("it is nested too deep")
	errStorableNUL       = errors.New(`it holds a NUL character (\u0000)`)
	errStorableSurrogate = errors.New(`it holds half of a surrogate pair (\ud800 to \udfff)`)
	errStorableNumber    = errors.New("it holds a number that is too large or has too many decimal places")
)

const (
	// maxStorableDepth leaves room for the levels that a statement and a webhook put around the
	// value: encoding/json refuses to nest more than 10,000.
	maxStorableDepth = 9900
	// The digits a numeric has room for, before and after the decimal point.
	maxNumericDigits = 131072
	maxNumericScale  = 16383
	// maxNumericExponent is the largest exponent numeric reads, which only a zero can have.
	maxNumericExponent = math.MaxInt32 / 2
	// escapeLen is the length of a \uXXXX escape.
	escapeLen = 6
)

// CheckStorableJSON returns nil for JSON that a jsonb column takes, and otherwise an error that
// says in a few words why it does not.
func CheckStorableJSON(raw []byte) error {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return errStorableNotJSON
	}
	depth := 0
	for i := 0; i < len(raw); {
		switch raw[i] {
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		}
		if depth > maxStorableDepth {
			return errStorableDepth
		}
		next, err := storableToken(raw, i)
		if err != nil {
			return err
		}
		i = next
	}
	return nil
}

// storableToken returns the index after the string or the number of valid JSON that starts at
// raw[start], or after the one byte there.
func storableToken(raw []byte, start int) (int, error) {
	switch c := raw[start]; {
	case c == '"':
		return storableString(raw, start)
	case c == '-' || isDigit(c):
		end := start + 1
		for end < len(raw) && (isDigit(raw[end]) || strings.IndexByte("+-.eE", raw[end]) >= 0) {
			end++
		}
		if !storableNumber(raw[start:end]) {
			return 0, errStorableNumber
		}
		return end, nil
	}
	return start + 1, nil
}

// storableString returns the index after the string of valid JSON that opens at raw[start].
func storableString(raw []byte, start int) (int, error) {
	i := start + 1
	for raw[i] != '"' {
		switch {
		case raw[i] != '\\':
			i++
		case raw[i+1] != 'u':
			i += 2
		default:
			size, err := storableEscape(raw[i:])
			if err != nil {
				return 0, err
			}
			i += size
		}
	}
	return i + 1, nil
}

// storableEscape returns the length of the character whose \u escape raw starts with. A character
// outside the first plane is a high surrogate and a low one.
func storableEscape(raw []byte) (int, error) {
	switch unit := escapedUnit(raw); {
	case unit == 0:
		return 0, errStorableNUL
	case unit < 0xD800 || unit > 0xDFFF:
		return escapeLen, nil
	case unit <= 0xDBFF && bytes.HasPrefix(raw[escapeLen:], []byte(`\u`)):
		if low := escapedUnit(raw[escapeLen:]); low >= 0xDC00 && low <= 0xDFFF {
			return 2 * escapeLen, nil
		}
	}
	return 0, errStorableSurrogate
}

// escapedUnit reads the four hex digits of the \u escape that raw, part of valid JSON, starts with.
func escapedUnit(raw []byte) uint64 {
	unit, _ := strconv.ParseUint(string(raw[2:escapeLen]), 16, 16)
	return unit
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// storableNumber reports whether a number of valid JSON fits numeric, the type of a jsonb number.
func storableNumber(number []byte) bool {
	mantissa, power := bytes.TrimPrefix(number, []byte("-")), 0
	if at := bytes.IndexAny(mantissa, "eE"); at >= 0 {
		var err error
		if power, err = strconv.Atoi(string(mantissa[at+1:])); err != nil || max(power, -power) > maxNumericExponent {
			return false
		}
		mantissa = mantissa[:at]
	}
	whole, fraction, _ := bytes.Cut(mantissa, []byte("."))
	if len(fraction)-power > maxNumericScale {
		return false
	}
	// The first digit that is not zero says how many digits stand before the point.
	if lead := bytes.IndexFunc(whole, notZero); lead >= 0 {
		return len(whole)-lead+power <= maxNumericDigits
	}
	lead := bytes.IndexFunc(fraction, notZero)
	return lead < 0 || power-lead <= maxNumericDigits
}

func notZero(r rune) bool { return r != '0' }

// StorableText returns text without what a text column refuses: NUL characters and bytes that are
// not UTF-8.
func StorableText(text string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(text, ""), "\x00", "")
}
