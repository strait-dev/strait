package crypto

import (
	"bytes"
	"regexp"
	"slices"
	"strings"
)

// SecretShape is a known secret format. Redaction works on the value, not on the
// key: a provider key stored under "note" is removed all the same. The patterns
// anchor on a prefix and a minimum length so ids and hashes do not match.
type SecretShape struct {
	Name    string
	Pattern *regexp.Regexp
	// needs lists literals of which a string must hold at least one to match
	// Pattern, and foldCase says they are compared without regard to ASCII case.
	// It lets the scan skip the matcher for a string that cannot hold the shape.
	needs    []string
	foldCase bool
}

// MayMatch is false only when the shape's pattern cannot match s.
func (sh SecretShape) MayMatch(s string) bool {
	for _, literal := range sh.needs {
		if sh.foldCase {
			if containsFold(s, literal) {
				return true
			}
		} else if strings.Contains(s, literal) {
			return true
		}
	}
	return len(sh.needs) == 0
}

// MayMatchBytes is MayMatch for raw JSON text.
func (sh SecretShape) MayMatchBytes(b []byte) bool {
	for _, literal := range sh.needs {
		if sh.foldCase {
			if containsFoldBytes(b, literal) {
				return true
			}
		} else if bytes.Contains(b, []byte(literal)) {
			return true
		}
	}
	return len(sh.needs) == 0
}

// containsFold reports whether s holds lower, an all-lowercase ASCII literal, in
// any ASCII case. The letters of the literals used here have no other Unicode
// case form, so this finds what a case-insensitive pattern finds.
func containsFold(s, lower string) bool {
	if lower == "" {
		return true
	}
	for start := 0; start+len(lower) <= len(s); {
		i := indexFoldByteString(s[start:], lower[0])
		if i < 0 {
			return false
		}
		pos := start + i
		if pos+len(lower) > len(s) {
			return false
		}
		if equalFoldStringAt(s, pos, lower) {
			return true
		}
		start = pos + 1
	}
	return false
}

func containsFoldBytes(b []byte, lower string) bool {
	if lower == "" {
		return true
	}
	for start := 0; start+len(lower) <= len(b); {
		i := indexFoldByte(b[start:], lower[0])
		if i < 0 {
			return false
		}
		pos := start + i
		if pos+len(lower) > len(b) {
			return false
		}
		if equalFoldBytesAt(b, pos, lower) {
			return true
		}
		start = pos + 1
	}
	return false
}

func indexFoldByteString(s string, lower byte) int {
	if lower >= 'a' && lower <= 'z' {
		lo := strings.IndexByte(s, lower)
		hi := strings.IndexByte(s, lower-('a'-'A'))
		if lo < 0 {
			return hi
		}
		if hi < 0 || lo < hi {
			return lo
		}
		return hi
	}
	return strings.IndexByte(s, lower)
}

func indexFoldByte(b []byte, lower byte) int {
	if lower >= 'a' && lower <= 'z' {
		lo := bytes.IndexByte(b, lower)
		hi := bytes.IndexByte(b, lower-('a'-'A'))
		if lo < 0 {
			return hi
		}
		if hi < 0 || lo < hi {
			return lo
		}
		return hi
	}
	return bytes.IndexByte(b, lower)
}

func equalFoldStringAt(s string, pos int, lower string) bool {
	for i := range len(lower) {
		c := s[pos+i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

func equalFoldBytesAt(b []byte, pos int, lower string) bool {
	for i := range len(lower) {
		c := b[pos+i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

var secretShapes = []SecretShape{
	{Name: "stripe_secret_key", Pattern: regexp.MustCompile(`\b[sr]k_(live|test)_[A-Za-z0-9]{16,}\b`), needs: []string{"k_live_", "k_test_"}},
	{Name: "webhook_signing_secret", Pattern: regexp.MustCompile(`\bwhsec_[A-Za-z0-9]{16,}\b`), needs: []string{"whsec_"}},
	{Name: "endpoint_signing_secret", Pattern: regexp.MustCompile(`\besec_[a-f0-9]{64}\b`), needs: []string{"esec_"}},
	{Name: "github_personal_token", Pattern: regexp.MustCompile(`\b(gh[opsur]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b`), needs: []string{"ghp_", "gho_", "ghs_", "ghu_", "ghr_", "github_pat_"}},
	{Name: "slack_bot_token", Pattern: regexp.MustCompile(`\b(xox[abeoprs]|xapp)-[A-Za-z0-9-]{20,}\b`), needs: []string{"xox", "xapp-"}},
	{Name: "jwt_like", Pattern: regexp.MustCompile(`\bey[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b`), needs: []string{"ey"}},
	{Name: "aws_access_key", Pattern: regexp.MustCompile(`\bA[KS]IA[0-9A-Z]{16}\b`), needs: []string{"AKIA", "ASIA"}},
	{Name: "ai_provider_key", Pattern: regexp.MustCompile(`\bsk-(ant|proj|svcacct|admin)-[A-Za-z0-9_-]{20,}`), needs: []string{"sk-"}},
	{Name: "google_api_key", Pattern: regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`), needs: []string{"AIza"}},
	{Name: "bearer_token", Pattern: regexp.MustCompile(`(?i)\bBearer [A-Za-z0-9._~+/=-]{16,}\b`), needs: []string{"bearer "}, foldCase: true},
	// The whole key, or the rest of the text when its end is missing: the first line alone is no secret.
	{Name: "private_key_block", Pattern: regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY( BLOCK)?-----(.*?-----END [A-Z ]*PRIVATE KEY( BLOCK)?-----|.*)`), needs: []string{"-----BEGIN "}},
	{Name: "strait_api_key_raw", Pattern: regexp.MustCompile(`\bstrait_[a-f0-9]{40,}\b`), needs: []string{"strait_"}},
	{Name: "strait_support_key_raw", Pattern: regexp.MustCompile(`\bstrait_support_[a-f0-9]{40,}\b`), needs: []string{"strait_support_"}},
	{Name: "slack_webhook_url", Pattern: regexp.MustCompile(`\bhooks\.slack\.com/(services|workflows|triggers)/[A-Za-z0-9/_-]{16,}`), needs: []string{"hooks.slack.com/"}},
}

// SecretShapes returns every known format.
func SecretShapes() []SecretShape { return slices.Clone(secretShapes) }

// HoldsSecretShape reports whether some part of s has a known format.
func HoldsSecretShape(s string) bool {
	return slices.ContainsFunc(secretShapes, func(shape SecretShape) bool {
		return shape.MayMatch(s) && shape.Pattern.MatchString(s)
	})
}
