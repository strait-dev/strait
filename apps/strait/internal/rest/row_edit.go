package rest

import (
	"context"
	"errors"
	"fmt"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/store"
)

// RowEditStore is what an edit of a stored row needs to run again from the current row.
type RowEditStore interface {
	LockForEdit(ctx context.Context, scope store.ProjectScope, row store.EditedRow, id string) error
}

var _ RowEditStore = (*store.Queries)(nil)

func (s *Server) rowEditStore() RowEditStore { return s.store }

// editRow runs an edit that reads a row, changes the fields the request names and writes the row back. The
// write refuses a copy that is no longer current with store.ErrRowChanged. The edit then runs once more from
// the locked row, so two requests that change different fields both stand and neither caller sees the other.
// The first run takes no lock, because an edit may look up a customer's host while it checks the request.
// edit returns the row as written and its project, and must leave what follows the write, such as the audit
// event, to its caller.
func editRow[T any](ctx context.Context, s *Server, row store.EditedRow, id string, edit func(context.Context) (T, string, error)) (T, error) {
	edited, projectID, err := edit(ctx)
	if !errors.Is(err, store.ErrRowChanged) {
		return edited, err
	}
	err = s.inSavepoint(ctx, nil, func(ctx context.Context, _ store.DBTX) error {
		if err := s.lockForEdit(ctx, projectID, row, id); err != nil {
			return err
		}
		var err error
		edited, _, err = edit(ctx)
		return err
	})
	if errors.Is(err, store.ErrRowChanged) {
		err = huma.Error409Conflict(string(row) + " was modified concurrently -- retry with latest version")
	}
	return edited, err
}

func (s *Server) lockForEdit(ctx context.Context, projectID string, row store.EditedRow, id string) error {
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	if err := s.rowEditStore().LockForEdit(ctx, scope, row, id); err != nil {
		return internalError(fmt.Sprintf("failed to lock %s", row), err)
	}
	return nil
}
