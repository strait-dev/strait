package record

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// ErrInvalidCursor means an export cursor was not one Export returned.
var ErrInvalidCursor = errors.New("invalid export cursor")

// errPageFull stops the stream once a page holds its limit of entries.
var errPageFull = errors.New("export page is full")

// ExportRequest selects one page of an export.
type ExportRequest struct {
	ActorID      string
	ResourceType string
	// From and To bound created_at, both inclusive. To is required: a zero To
	// matches no entry.
	From time.Time
	To   time.Time
	// Cursor continues an export from ExportPage.Next. Empty starts one.
	Cursor string
	// Limit is the most entries one page holds. Zero sets no limit.
	Limit int64
}

// ExportPage describes a page that was written.
type ExportPage struct {
	// Count is the number of entries passed to fn.
	Count int
	// Next continues the export. It is empty when the page reached the end.
	Next string
}

// Export calls fn with the matching entries of the scope's chain in seq order,
// each with its hashes and signature. The first page fixes the end of the export
// at the head of the chain, and the cursor carries it, so entries appended while
// the export runs are left out of every page.
func (l *Log) Export(ctx context.Context, scope store.ProjectScope, req ExportRequest, fn func(*domain.AuditEvent) error) (ExportPage, error) {
	var page ExportPage
	if scope.ProjectID() == "" {
		return page, fmt.Errorf("record export: %w", store.ErrMissingScope)
	}

	var after, until int64
	if req.Cursor == "" {
		head, err := l.store.GetRecordHead(ctx, scope)
		if err != nil {
			return page, fmt.Errorf("record export: %w", err)
		}
		until = head.Seq
	} else {
		var err error
		if after, until, err = parseCursor(req.Cursor); err != nil {
			return page, err
		}
	}
	if until == 0 {
		return page, nil
	}

	filter := store.AuditStreamFilter{
		ActorID:      req.ActorID,
		ResourceType: req.ResourceType,
		From:         req.From,
		To:           req.To,
		AfterSeq:     after,
		UntilSeq:     until,
	}
	last := after
	err := l.store.StreamAuditEvents(ctx, scope.ProjectID(), filter, func(ev *domain.AuditEvent) error {
		if req.Limit > 0 && int64(page.Count) >= req.Limit {
			page.Next = formatCursor(last, until)
			return errPageFull
		}
		if err := fn(ev); err != nil {
			return err
		}
		page.Count++
		last = ev.Seq
		return nil
	})
	if err != nil && !errors.Is(err, errPageFull) {
		return page, fmt.Errorf("record export: %w", err)
	}
	return page, nil
}

// ParseCursor reports whether cursor can continue an export.
func ParseCursor(cursor string) error {
	_, _, err := parseCursor(cursor)
	return err
}

func formatCursor(after, until int64) string {
	return strconv.FormatInt(after, 10) + "-" + strconv.FormatInt(until, 10)
}

func parseCursor(cursor string) (after, until int64, err error) {
	left, right, found := strings.Cut(cursor, "-")
	if !found {
		return 0, 0, ErrInvalidCursor
	}
	after, afterErr := strconv.ParseInt(left, 10, 64)
	until, untilErr := strconv.ParseInt(right, 10, 64)
	if afterErr != nil || untilErr != nil || after < 0 || until <= 0 || after > until {
		return 0, 0, ErrInvalidCursor
	}
	return after, until, nil
}
