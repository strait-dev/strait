package store

import (
	"context"
	"fmt"

	"github.com/georgysavva/scany/v2/pgxscan"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/domain"
)

// Querier abstracts pgxpool.Pool and pgx.Tx for scan utilities.
type Querier interface {
	pgxscan.Querier
}

// Ensure pool and tx satisfy Querier at compile time.
var (
	_ Querier = (*pgxpool.Pool)(nil)
	_ Querier = pgx.Tx(nil)
)

// hashString returns a deterministic int64 hash suitable for advisory lock keys.
func hashString(s string) int64 {
	var h int64
	for _, c := range s {
		h = h*31 + int64(c) //nolint:mnd // The multiplier of the string hash.
	}
	return h
}

// ScanOne executes a query and scans a single row into a struct of type T.
// Returns pgx.ErrNoRows if no rows match.
func ScanOne[T any](ctx context.Context, q Querier, query string, args ...any) (T, error) {
	var result T
	if err := pgxscan.Get(ctx, q, &result, query, args...); err != nil {
		return result, fmt.Errorf("scan one: %w", err)
	}
	return result, nil
}

// ScanAll executes a query and scans all matching rows into a slice of type T.
// Returns an empty (non-nil) slice if no rows match.
func ScanAll[T any](ctx context.Context, q Querier, query string, args ...any) ([]T, error) {
	var results []T
	if err := pgxscan.Select(ctx, q, &results, query, args...); err != nil {
		return nil, fmt.Errorf("scan all: %w", err)
	}
	if results == nil {
		results = []T{}
	}
	return results, nil
}

// collectList reads every row with scan and closes rows. op names the query in
// the errors, and capacity is the number of rows the query is limited to.
func collectList[T any](rows pgx.Rows, op string, capacity int, scan func(scanTarget) (*T, error)) ([]T, error) {
	defer rows.Close()

	list := make([]T, 0, capacity)
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, fmt.Errorf("%s scan: %w", op, err)
		}
		list = append(list, *item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s rows: %w", op, err)
	}
	return list, nil
}

// streamRows hands every row to fn as scan reads it, and closes rows.
func streamRows[T any](rows pgx.Rows, op string, scan func(scanTarget) (*T, error), fn func(*T) error) error {
	defer rows.Close()

	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return fmt.Errorf("%s scan: %w", op, err)
		}
		if err := fn(item); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("%s rows: %w", op, err)
	}
	return nil
}

// taggedQuery is a SELECT of a tagged table, filtered on the project bound to
// $1, and what reads its rows.
type taggedQuery[T any] struct {
	op, query, environmentID string
	scan                     func(scanTarget) (*T, error)
}

// listTagged lists, newest first, the rows tagged with the key bound to $2, and
// with tagValue when one is given.
func listTagged[T any](ctx context.Context, db DBTX, from taggedQuery[T], args sqlArgs, tagValue string,
	limit int, cursor *domain.PageCursor,
) ([]T, error) {
	query := from.query
	if tagValue == "" {
		query += ` AND tags ? $2`
	} else {
		query += ` AND tags ->> $2 = ` + args.add(tagValue)
	}
	query += inEnvironment(&args, "environment_id", from.environmentID)
	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", from.op, err)
	}
	return collectList(rows, from.op, limit, from.scan)
}
