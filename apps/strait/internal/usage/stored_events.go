package usage

import (
	"context"
	"errors"
)

// StoredEvents is how many events a project keeps stored, and the most it may keep.
type StoredEvents struct {
	Stored int64
	// Limit is the stored_events limit of the project. Limited is false when config lifted it.
	Limit   int64
	Limited bool
}

// Full reports whether a new event of the project is refused.
func (e StoredEvents) Full() bool { return e.Limited && e.Stored >= e.Limit }

// StoredEvents reads how many events the project keeps stored and its limit, with tx or the service's own
// connection.
func (s *Service) StoredEvents(ctx context.Context, tx DBTX, projectID string) (StoredEvents, error) {
	if projectID == "" {
		return StoredEvents{}, errors.New("usage: project id is required")
	}
	if tx == nil && s.db == nil {
		return StoredEvents{}, errors.New("usage: a transaction or a database is required")
	}
	limit, limited := s.limits.Lookup(projectID, LimitStoredEvents)
	stored, err := CountResource(ctx, s.txOrDB(tx), projectID, LimitStoredEvents)
	if err != nil {
		return StoredEvents{}, degraded("count "+string(LimitStoredEvents), err)
	}
	return StoredEvents{Stored: stored, Limit: limit, Limited: limited}, nil
}

// AdmitStoredEvents refuses a new event of a project that keeps as many stored events as its stored_events limit
// allows. No stored event is deleted to make room: the project's events free room as the sweep deletes them.
//
// Unlike AdmitCreate it takes no lock, so sends of one project never wait for each other. Events that are being
// stored at the same moment may pass the limit by as many as are in flight; the limit bounds the growth of the
// table and is not an exact quota.
func (s *Service) AdmitStoredEvents(ctx context.Context, tx DBTX, projectID string) error {
	if s.mode == ModeDisabled {
		return nil
	}
	if projectID == "" {
		return errors.New("usage: project id is required")
	}
	if tx == nil && s.db == nil {
		return errors.New("usage: a transaction or a database is required")
	}
	limit, limited := s.limits.Lookup(projectID, LimitStoredEvents)
	if !limited {
		return nil
	}
	var stored int64
	err := s.keepCallerTx(ctx, tx, tx != nil, func() error {
		var err error
		stored, err = CountResource(ctx, s.txOrDB(tx), projectID, LimitStoredEvents)
		return err
	})
	if err != nil {
		return s.checkFailed("count "+string(LimitStoredEvents), err)
	}
	if stored < limit {
		return nil
	}
	breach := &OverLimitError{ProjectID: projectID, Kind: string(LimitStoredEvents), Limit: limit, Used: stored}
	if s.mode == ModeWarn {
		s.warn(breach)
		return nil
	}
	return breach
}
