package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// The longest slugs, in characters.
const (
	MaxJobSlugLength = 128
	MaxSlugLength    = 255
)

var (
	// ErrSlugCharacters reports a slug that holds a character no slug may hold.
	ErrSlugCharacters = errors.New("must start with a letter or a digit and hold only letters, digits, '.', '_' and '-'")
	// ErrTimezone reports a name that is not a time zone every server knows.
	ErrTimezone = errors.New("must be an IANA time zone, such as Europe/Paris, or UTC")
	// ErrPayloadSchema reports a payload or result schema that no value can be checked against.
	ErrPayloadSchema = errors.New("must be a valid JSON Schema object that refers to nothing outside itself")
)

// serverTimezone is the name time.LoadLocation gives the zone of the server.
const serverTimezone = "Local"

// slugPattern keeps a slug to one segment of a path or a URL: it has no separator, and the first
// character rules out "." and "..".
var slugPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// CheckSlug checks the slug of a job, pipeline, environment or job group.
func CheckSlug(slug string, maxLength int) error {
	if len(slug) > maxLength {
		return fmt.Errorf("is too long (max %d characters)", maxLength)
	}
	if !slugPattern.MatchString(slug) {
		return ErrSlugCharacters
	}
	return nil
}

// CheckTimezone checks the time zone of a job or a pipeline; an empty one is the project's. "Local" is the
// server's own zone and is refused.
func CheckTimezone(name string) error {
	if name == "" {
		return nil
	}
	if name == serverTimezone {
		return ErrTimezone
	}
	if _, err := time.LoadLocation(name); err != nil {
		return ErrTimezone
	}
	return nil
}

// cronFieldCount is the fields of a cron expression without seconds.
const cronFieldCount = 5

// CheckJobCron checks the cron expression of a job: exactly five fields, without a descriptor and
// without a time zone in it.
func CheckJobCron(expr string) error {
	if n := len(strings.Fields(expr)); n != cronFieldCount {
		return fmt.Errorf("must have exactly %d fields (minute hour day-of-month month day-of-week), got %d", cronFieldCount, n)
	}
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	if _, err := ParseCron(parser, expr); err != nil {
		return ErrCronExpression
	}
	return nil
}

// CheckPayloadSchema checks a payload or result schema before it is saved. Absent and null are no schema.
// The schema is never fetched from anywhere.
func CheckPayloadSchema(schema json.RawMessage) error {
	trimmed := bytes.TrimSpace(schema)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte(jsonNull)) {
		return nil
	}
	if trimmed[0] != '{' {
		return ErrPayloadSchema
	}
	if _, err := compileWorkflowInputSchema(trimmed); err != nil {
		return ErrPayloadSchema
	}
	return nil
}
