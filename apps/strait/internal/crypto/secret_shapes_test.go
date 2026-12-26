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

func TestSecretShapesOfProviders(t *testing.T) {
	t.Parallel()
	tail := strings.Repeat("aB3", 12)
	for name, secret := range map[string]string{
		"a restricted key of Stripe":             "rk_live_" + tail,
		"an OAuth token of GitHub":               "gho_" + tail,
		"a token of a GitHub app":                "ghs_" + tail,
		"a fine-grained token of GitHub":         "github_pat_" + tail + "_" + tail,
		"an app token of Slack":                  "xapp-1-" + tail,
		"a temporary access key of AWS":          "ASIA" + strings.Repeat("A", 16),
		"a key of Anthropic":                     "sk-ant-api03-" + tail,
		"a project key of OpenAI":                "sk-proj-" + tail,
		"a service account key of OpenAI":        "sk-svcacct-" + tail,
		"a key in the middle of an error text":   "refused: sk-ant-api03-" + tail + ", try again",
		"a key of Anthropic that ends in a dash": "sk-ant-api03-" + tail + "-",
	} {
		assert.True(t, HoldsSecretShape(secret), name)
	}
	for _, text := range []string{
		"task-project-" + tail, "sk-proj-short", "ghost_" + tail, "github_path_" + tail, "EURASIA" + strings.Repeat("A", 16),
	} {
		assert.False(t, HoldsSecretShape(text), "%q", text)
	}
}
