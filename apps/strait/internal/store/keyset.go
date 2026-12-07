package store

import "strait/internal/domain"

// A list pages by keyset: it is ordered by columns whose last one is unique, and the next page
// starts strictly past the last row of this one. Ordering by creation time alone skips the rows
// that share an instant with the last row of a page.

// listOrder is the direction of a list.
type listOrder int

const (
	newestFirst listOrder = iota
	oldestFirst
)

func (o listOrder) direction() string {
	if o == oldestFirst {
		return "ASC"
	}
	return "DESC"
}

func (o listOrder) past() string {
	if o == oldestFirst {
		return ">"
	}
	return "<"
}

// keysetAfter is the AND term that keeps the rows past cursor in a list ordered by
// (createdColumn, idColumn). It is empty without a cursor. A cursor that names only an instant
// keeps the rows strictly past it.
func keysetAfter(args *sqlArgs, cursor *domain.PageCursor, createdColumn, idColumn string, order listOrder) string {
	switch {
	case cursor == nil:
		return ""
	case cursor.ID == "":
		return " AND " + createdColumn + " " + order.past() + " " + args.add(cursor.CreatedAt)
	default:
		createdAt := args.add(cursor.CreatedAt)
		return " AND (" + createdColumn + ", " + idColumn + ") " + order.past() + " (" + createdAt + ", " + args.add(cursor.ID) + ")"
	}
}

// keysetOrder is the ORDER BY clause that keysetAfter pages over.
func keysetOrder(createdColumn, idColumn string, order listOrder) string {
	return " ORDER BY " + createdColumn + " " + order.direction() + ", " + idColumn + " " + order.direction()
}

// keysetAfterRank pages a list that is ordered by a unique rank instead of by creation time,
// such as a sequence number. The cursor still names the last row by id, and rankOfRow is the
// query that returns that row's rank from its id placeholder.
func keysetAfterRank(args *sqlArgs, cursor *domain.PageCursor, rankColumn, createdColumn string, order listOrder, rankOfRow func(idPlaceholder string) string) string {
	switch {
	case cursor == nil:
		return ""
	case cursor.ID == "":
		return " AND " + createdColumn + " " + order.past() + " " + args.add(cursor.CreatedAt)
	default:
		return " AND " + rankColumn + " " + order.past() + " (" + rankOfRow(args.add(cursor.ID)) + ")"
	}
}
