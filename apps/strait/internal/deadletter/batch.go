package deadletter

import (
	"context"
	"fmt"

	"strait/internal/domain"
)

// AdmitDeadLetters decides, in order, which of the runs about to be dead-lettered
// together may enter. Only the Reject policy turns a run away (see TurnedAway);
// DropOldest admits every run, whose move makes the room (see TrimOnEntry).
// With an error the depths could not be read and every run is admitted.
func (c *Cap) AdmitDeadLetters(ctx context.Context, scopes []domain.DLQScope) ([]bool, error) {
	admitted := make([]bool, len(scopes))
	for i := range admitted {
		admitted[i] = true
	}
	if !c.capped() || c.limits.Policy != Reject || len(scopes) == 0 {
		return admitted, nil
	}
	depths, err := c.store.DLQDepths(ctx, scopes)
	if err != nil {
		return admitted, fmt.Errorf("admit dead letters: %w", err)
	}
	rejected := 0
	for i, scope := range scopes {
		if c.limits.fullAt(depths, scope) {
			admitted[i] = false
			rejected++
			continue
		}
		depths.Jobs[scope]++
		depths.Projects[scope.ProjectID]++
	}
	if rejected > 0 {
		c.logger.Warn("dlq overflow: rejecting", "runs", rejected)
	}
	return admitted, nil
}

// TrimOnEntry returns the limits a move into dead_letter trims the queue to in its own
// transaction, so that stopping the process cannot leave the queue over a cap. It is zero for
// a nil Cap, without a cap, and under Reject, which turns runs away instead. A mover that
// carries them must not call Target, which would hide a letter a second time.
func (c *Cap) TrimOnEntry() domain.DLQLimits {
	if !c.capped() || c.limits.Policy == Reject {
		return domain.DLQLimits{}
	}
	return domain.DLQLimits{MaxPerJob: c.limits.MaxPerJob, MaxPerProject: c.limits.MaxPerProject}
}

func (c *Cap) capped() bool {
	return c != nil && (c.limits.MaxPerJob > 0 || c.limits.MaxPerProject > 0)
}

// fullAt is full over depths already read.
func (l Limits) fullAt(depths domain.DLQCounts, scope domain.DLQScope) bool {
	return (l.MaxPerJob > 0 && depths.Jobs[scope] >= l.MaxPerJob) ||
		(l.MaxPerProject > 0 && depths.Projects[scope.ProjectID] >= l.MaxPerProject)
}
