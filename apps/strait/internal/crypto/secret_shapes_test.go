package crypto

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestContainsFoldChecksTheWholeLiteralWindow(t *testing.T) {
	t.Parallel()
	cases := []struct {
		text  string
		lower string
		want  bool
	}{
		{"bearer", "bearer ", false},
		{"bearer x", "bearer ", true},
		{"aBEARER x", "bearer ", true},
		{"xxbearer", "bearer ", false},
		{"xxbearer ", "bearer ", true},
		{"", "bearer ", false},
		{"a", "bearer ", false},
		{"BEARER abcd", "bearer ", true},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, containsFold(tc.text, tc.lower), "string %q", tc.text)
		assert.Equal(t, tc.want, containsFoldBytes([]byte(tc.text), tc.lower), "bytes %q", tc.text)
	}
}

func TestHoldsSecretShape(t *testing.T) {
	t.Parallel()
	for text, want := range map[string]bool{
		"":                                     false,
		"0198f4c2-7b1e-7c3a-9d21-5a4e8f6b1c30": false,
		"ghp_" + strings.Repeat("c", 20):       true,
		"https://hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/Xx0123456789abcd": true,
		"https://hooks.slack.com/services":                                      false,
		"https://hooks.example.com/services/T0AAAAAAA/B0BBBBBBB/Xx0123456789":   false,
	} {
		assert.Equal(t, want, HoldsSecretShape(text), "%q", text)
	}
}
