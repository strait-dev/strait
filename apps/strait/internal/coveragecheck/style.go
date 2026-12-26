package coveragecheck

import (
	"bufio"
	"fmt"
	"sort"
	"strings"
)

const (
	runeEmDash = '\u2014'
	runeEnDash = '\u2013'
	runeVS16   = '\ufe0f'
)

// checkStyle reports em dashes, en dashes, and emoji other than the four
// status marks. It reads the whole file, prose and tables alike.
func checkStyle(path, text string) []Problem {
	var out []Problem
	scanner := bufio.NewScanner(strings.NewReader(text))
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		found := map[string]bool{}
		var prev rune
		for _, r := range scanner.Text() {
			if name := bannedRune(r, prev); name != "" {
				found[name] = true
			}
			prev = r
		}
		if len(found) == 0 {
			continue
		}
		names := make([]string, 0, len(found))
		for n := range found {
			names = append(names, n)
		}
		sort.Strings(names)
		out = append(out, Problem{Rule: RuleStyle, File: path, Line: lineNo, Message: "the text has " + strings.Join(names, ", ") + "; use plain words and punctuation"})
	}
	return out
}

// bannedRune names r when it is a dash or an emoji the matrices may not use.
// prev is the rune before r, because the variation selector is allowed only
// after a status mark.
func bannedRune(r, prev rune) string {
	switch {
	case r == runeEmDash:
		return "an em dash"
	case r == runeEnDash:
		return "an en dash"
	case r >= '\u2012' && r <= '\u2015', r == '\u2e3a', r == '\u2e3b':
		return fmt.Sprintf("the dash U+%04X", r)
	case isStatusMarkRune(r):
		return ""
	case r == runeVS16:
		if isStatusMarkRune(prev) {
			return ""
		}
		return "a stray emoji variation selector"
	case isEmojiRune(r):
		return fmt.Sprintf("the emoji U+%04X", r)
	}
	return ""
}

// isStatusMarkRune reports whether r is the base rune of a status mark.
func isStatusMarkRune(r rune) bool {
	for _, mk := range statusMarks {
		if strings.HasPrefix(mk, string(r)) {
			return true
		}
	}
	return false
}

//nolint:mnd // the ranges are the Unicode emoji table
func isEmojiRune(r rune) bool {
	switch {
	case r >= 0x1F000 && r <= 0x1FAFF: // pictographs, emoticons, flags, symbols
		return true
	case r >= 0x2600 && r <= 0x27BF: // miscellaneous symbols and dingbats
		return true
	case r >= 0x2B05 && r <= 0x2B07, r == 0x2B1B, r == 0x2B1C, r == 0x2B50, r == 0x2B55:
		return true
	case r == 0x231A, r == 0x231B, r >= 0x23E9 && r <= 0x23F3, r >= 0x23F8 && r <= 0x23FA:
		return true
	case r == 0x2934, r == 0x2935, r == 0x3030, r == 0x303D, r == 0x3297, r == 0x3299:
		return true
	case r == 0x200D, r == 0x20E3:
		return true
	}
	return false
}
