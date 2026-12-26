package notification

import (
	"encoding/json"
	"strings"
	"unicode/utf8"

	"strait/internal/publicid"
)

// maxNotificationPayloadBytes bounds how much of an event payload a chat or
// email notification repeats. A notification names the event and its ids; it
// is not a copy of the data behind the event, so a long error or an oversized
// payload is cut and marked.
const maxNotificationPayloadBytes = 2048

const notificationTruncatedMarker = "...(truncated)"

// boundedPayloadText returns payload as text, cut at maxNotificationPayloadBytes
// on a character boundary.
func boundedPayloadText(payload []byte) string {
	return cutText(payload, maxNotificationPayloadBytes)
}

// cutText cuts text longer than limit bytes on a character boundary and marks the cut.
func cutText[T string | []byte](text T, limit int) string {
	if len(text) <= limit {
		return string(text)
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return string(text[:cut]) + notificationTruncatedMarker
}

// slackTextEscaper escapes the three characters Slack reads as control
// syntax, so event text cannot open a mention (<!channel>, <@U123>) or a
// disguised link (<https://example.com|label>).
var slackTextEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

func marshalSlackPayload(eventType string, payload []byte) ([]byte, error) {
	return json.Marshal(slackPayload{Text: slackTextEscaper.Replace(chatPayloadText(eventType, payload))})
}

func marshalDiscordPayload(eventType string, payload []byte) ([]byte, error) {
	return json.Marshal(discordPayload{
		Content:         chatPayloadText(eventType, payload),
		AllowedMentions: discordAllowedMentions{Parse: []string{}},
	})
}

type slackPayload struct {
	Text string `json:"text"`
}

type discordPayload struct {
	Content string `json:"content"`

	// AllowedMentions with an empty parse list stops Discord from pinging
	// @everyone, @here, a role, or a user named in the event text.
	AllowedMentions discordAllowedMentions `json:"allowed_mentions"`
}

type discordAllowedMentions struct {
	Parse []string `json:"parse"`
}

func chatPayloadText(eventType string, payload []byte) string {
	var text strings.Builder
	text.Grow(len(eventType) + min(len(payload), maxNotificationPayloadBytes) + len("[] ") + len(notificationTruncatedMarker))
	text.WriteByte('[')
	text.WriteString(eventType)
	text.WriteString("] ")
	text.WriteString(boundedPayloadText(publicid.Object(payload)))
	return text.String()
}
