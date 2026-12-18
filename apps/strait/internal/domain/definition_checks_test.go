package domain

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSEC074_SlugIsOnePathSegment(t *testing.T) {
	t.Parallel()

	for _, slug := range []string{"a", "send-welcome-email", "order_v2", "etl.daily", "Job1", "0199b2f6-8c1a-7d3e", strings.Repeat("a", MaxSlugLength)} {
		require.NoError(t, CheckSlug(slug, MaxSlugLength), slug)
	}
	for _, slug := range []string{
		"", ".", "..", "../x", "a/b", "/etc", `a\b`, "..%2fx", "a b", "a\n", "a\x00", ".hidden", "-flag", "caf\u00e9", "a?b", "a#b", "a:b",
	} {
		require.ErrorIs(t, CheckSlug(slug, MaxSlugLength), ErrSlugCharacters, "%q", slug)
	}
	assert.ErrorContains(t, CheckSlug(strings.Repeat("a", MaxJobSlugLength+1), MaxJobSlugLength), "is too long")
}

func TestBUN035_JobDefinitionChecks(t *testing.T) {
	t.Parallel()

	t.Run("BUN-035 time zones", func(t *testing.T) {
		t.Parallel()
		for _, name := range []string{"", "UTC", "Europe/Paris", "America/Argentina/Buenos_Aires"} {
			require.NoError(t, CheckTimezone(name), name)
		}
		for _, name := range []string{"Local", "Mars/Olympus", "../UTC", "UTC ", "+02:00"} {
			require.ErrorIs(t, CheckTimezone(name), ErrTimezone, name)
		}
	})

	t.Run("BUN-035 cron expressions", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, CheckJobCron("*/5 * * * *"))
		for _, expr := range []string{"", "@hourly", "* * * * * *", "TZ=UTC", "TZ=UTC * * * * *"} {
			require.ErrorContains(t, CheckJobCron(expr), "exactly 5 fields", expr)
		}
		require.ErrorIs(t, CheckJobCron("61 * * * *"), ErrCronExpression)
		require.ErrorIs(t, CheckJobCron("TZ=UTC * * * *"), ErrCronExpression)
	})

	t.Run("BUN-035 payload schemas", func(t *testing.T) {
		t.Parallel()
		for _, schema := range []string{
			"", "null", " null ", "{}", `{"type":"object","properties":{"a":{"type":["string","null"]}},"required":["a"]}`,
			`{"$schema":"http://json-schema.org/draft-07/schema#","definitions":{"n":{"type":"number"}},"items":{"$ref":"#/definitions/n"}}`,
			`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"string","format":"email","x-note":1}`,
		} {
			require.NoError(t, CheckPayloadSchema(json.RawMessage(schema)), schema)
		}
		for _, schema := range []string{
			"true", "[]", `"object"`, `{"type":"strng"}`, `{"required":"a"}`, `{"type":"object"`, `{"type":"object"} {}`,
			`{"$ref":"https://example.com/s.json"}`, `{"$ref":"file:///etc/passwd"}`,
			strings.Repeat(`{"items":`, 200) + "{}" + strings.Repeat("}", 200),
		} {
			require.ErrorIs(t, CheckPayloadSchema(json.RawMessage(schema)), ErrPayloadSchema, schema)
		}
	})
}
