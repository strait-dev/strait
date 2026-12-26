package bundle

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTextOfJSON_BUN076(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ in, want string }{
		"white space goes, keys stay in order":  {"{ \"b\": 1,\n \"a\": \"x y\" }", `{"b":1,"a":"x y"}`},
		"a pair of escapes is one character":    {`{"a":"\ud83d\ude80!"}`, "{\"a\":\"\U0001F680!\"}"},
		"capital letters":                       {`{"a":"\uD83D\uDE80"}`, "{\"a\":\"\U0001F680\"}"},
		"an escaped backslash starts no escape": {`{"a":"\\ud83d\\ude80"}`, `{"a":"\\ud83d\\ude80"}`},
		"other escapes stay":                    {`{"a":"\u00e9\n\"\\"}`, `{"a":"\u00e9\n\"\\"}`},
		"half a pair stays for the read":        {`{"a":"\ud83d"}`, `{"a":"\ud83d"}`},
		"half a pair before a whole one":        {`{"a":"\ud83d\ud83d\ude80"}`, "{\"a\":\"\\ud83d\U0001F680\"}"},
		"a key twice stays twice":               {`{"a":1,"a":2}`, `{"a":1,"a":2}`},
		"a large number keeps every digit":      {`{"a":9007199254740993}`, `{"a":9007199254740993}`},
	} {
		t.Run("BUN-076 "+name, func(t *testing.T) {
			t.Parallel()
			got, err := TextOfJSON(json.RawMessage(tc.in))
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
	_, err := TextOfJSON(json.RawMessage(`{"a"`))
	require.Error(t, err)
}

func TestCheckSecretFree_BUN076(t *testing.T) {
	t.Parallel()
	job := func(url string) *Bundle {
		return &Bundle{Resources: Resources{Jobs: []JobSpec{{Slug: "a", EndpointURL: url}}}}
	}
	for _, url := range []string{
		"", "https://example.com/a/b", "https://example.com/a?key=<REDACTED>", "https://example.com/a?key=%3CREDACTED%3E&other=", RedactedPlaceholder,
	} {
		require.NoError(t, CheckSecretFree(job(url)), url)
	}
	for _, url := range []string{
		"https://example.com/a?key=value", "https://example.com/a?value", "https://me@example.com/a", "https://me:pass@example.com/a",
		"https://example.com/a#value", "https://example.com/a?key=<REDACTED>&other=value", "https://example.com/a?key=%zz", "://value",
	} {
		err := CheckSecretFree(job(url))
		require.ErrorContains(t, err, "endpoint_url", url)
		assert.NotContains(t, err.Error(), "value@")
	}

	environment := &Bundle{Resources: Resources{Environments: []EnvironmentSpec{{Slug: "e", Variables: map[string]string{"KEPT": RedactedPlaceholder}}}}}
	require.NoError(t, CheckSecretFree(environment))
	environment.Resources.Environments[0].Variables["TOKEN"] = "hunter2"
	err := CheckSecretFree(environment)
	require.ErrorContains(t, err, "TOKEN")
	assert.NotContains(t, err.Error(), "KEPT")
	assert.NotContains(t, err.Error(), "hunter2")
}
