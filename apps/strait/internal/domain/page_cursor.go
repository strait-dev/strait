package domain

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
)

// pageCursorSeparator splits the instant from the row id. It is unreserved in a URL and
// appears in no RFC 3339 timestamp.
const pageCursorSeparator = "~"

// maxPageCursorIDLength bounds the id a caller can hand back. Ids are far shorter.
const maxPageCursorIDLength = 512

// ErrInvalidPageCursor refuses a cursor that no list could have returned.
var ErrInvalidPageCursor = errors.New("invalid page cursor")

// PageCursor is the position of the last row of a list page. A list ordered by creation time
// breaks ties by id, because rows written by one statement share a creation time.
type PageCursor struct {
	// CreatedAt is the instant the list is ordered by.
	CreatedAt time.Time
	// ID is the row at that instant. It is empty for a cursor that names only an instant,
	// which selects the rows strictly past it.
	ID string
}

// NewPageCursor is the cursor of a row.
func NewPageCursor(createdAt time.Time, id string) PageCursor {
	return PageCursor{CreatedAt: createdAt, ID: id}
}

// String is the form a list returns as next_cursor. Callers treat it as opaque.
func (c PageCursor) String() string {
	instant := c.CreatedAt.UTC().Format(time.RFC3339Nano)
	if c.ID == "" {
		return instant
	}
	return instant + pageCursorSeparator + c.ID
}

// ParsePageCursor reads a cursor in the form String writes, or a bare RFC 3339 timestamp.
func ParsePageCursor(raw string) (PageCursor, error) {
	instant, id, hasID := strings.Cut(raw, pageCursorSeparator)
	createdAt, err := time.Parse(time.RFC3339Nano, instant)
	if err != nil {
		return PageCursor{}, fmt.Errorf("%w: %w", ErrInvalidPageCursor, err)
	}
	if hasID && (id == "" || len(id) > maxPageCursorIDLength || strings.ContainsFunc(id, unicode.IsControl)) {
		return PageCursor{}, fmt.Errorf("%w: bad row id", ErrInvalidPageCursor)
	}
	return PageCursor{CreatedAt: createdAt, ID: id}, nil
}
