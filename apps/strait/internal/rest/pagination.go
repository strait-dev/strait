package rest

import (
	"strconv"
	"time"

	"strait/internal/domain"
)

// Page is one page of a list of T.
type Page[T any] struct {
	Data       []T     `json:"data"`
	NextCursor *string `json:"next_cursor,omitempty"`
	HasMore    bool    `json:"has_more"`
}

// statusAnswer is the answer to a request that changes something and has nothing else to show.
type statusAnswer struct {
	Status string `json:"status"`
}

// wholeList is a list that always fits one page.
func wholeList[T any](items []T) Page[T] {
	if items == nil {
		items = []T{}
	}
	return Page[T]{Data: items}
}

// paginatedResult is one page of items that were read with limit+1: the one too many becomes next_cursor.
func paginatedResult[T any](items []T, limit int, cursorFn func(T) string) Page[T] {
	page := wholeList(items)
	if len(items) > limit {
		page.Data = items[:limit]
		page.NextCursor = new(cursorFn(items[limit-1]))
		page.HasMore = true
	}
	return page
}

type paginationError struct {
	msg string
}

func (e *paginationError) Error() string {
	return e.msg
}

// rowCursor is the next_cursor that starts a page after the row with this time and id.
func rowCursor(createdAt time.Time, id string) string {
	return domain.NewPageCursor(createdAt, id).String()
}

// parsePaginationFromStrings parses limit and cursor from string query params.
func parsePaginationFromStrings(limitStr, cursorStr string) (int, *domain.PageCursor, error) {
	return parsePaginationParams(limitStr, cursorStr, "invalid cursor format")
}

// parsePaginationParamsTyped is a typed-handler variant that preserves typed
// endpoint validation messages for cursor parse failures.
func parsePaginationParamsTyped(limitStr, cursorStr string) (int, *domain.PageCursor, error) {
	return parsePaginationParams(limitStr, cursorStr, "cursor must be a next_cursor value or an RFC3339 timestamp")
}

func parsePaginationParams(limitStr, cursorStr, cursorErrMsg string) (int, *domain.PageCursor, error) {
	limit := defaultPageLimit
	if limitStr != "" {
		parsed, err := strconv.Atoi(limitStr)
		if err != nil || parsed <= 0 {
			return 0, nil, &paginationError{msg: "limit must be a positive integer"}
		}
		if parsed > maxPageLimit {
			parsed = maxPageLimit
		}
		limit = parsed
	}

	var cursor *domain.PageCursor
	if cursorStr != "" {
		parsed, err := domain.ParsePageCursor(cursorStr)
		if err != nil {
			return 0, nil, &paginationError{msg: cursorErrMsg}
		}
		cursor = &parsed
	}

	return limit, cursor, nil
}

// parseOffsetPagination is parsePaginationFromStrings for the lists whose cursor is a number of rows to pass over.
func parseOffsetPagination(limitStr, cursorStr string) (limit, offset int, err error) {
	limit, _, err = parsePaginationFromStrings(limitStr, "")
	if err != nil {
		return 0, 0, err
	}
	if cursorStr == "" {
		return limit, 0, nil
	}
	offset, err = strconv.Atoi(cursorStr)
	if err != nil || offset < 0 {
		return 0, 0, &paginationError{msg: "invalid cursor format"}
	}
	return limit, offset, nil
}

// offsetPage is paginatedResult for those lists.
func offsetPage[T any](items []T, limit, offset int) Page[T] {
	return paginatedResult(items, limit, func(T) string { return strconv.Itoa(offset + limit) })
}
