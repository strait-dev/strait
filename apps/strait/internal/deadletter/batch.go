package deadletter

import (
	"context"
	"fmt"

	"strait/internal/domain"
)

// AdmitDeadLetters decides, in order, which of the runs about to be dead-lettered
// together may enter. Only the Reject policy turns a run away (see TurnedAway);
// DropOldest admits every run and makes room in TrimDeadLetters once they are in.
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

// TrimDeadLetters hides, under DropOldest, what the runs that entered the queue
// pushed past a cap: one of the oldest of the same job for each run that found its
// job or project full, which is what Target does one run at a time. It is called
// after they entered, so a batch larger than a cap can hide its own oldest.
func (c *Cap) TrimDeadLetters(ctx context.Context, entered []domain.DLQScope) error {
	if !c.capped() || c.limits.Policy == Reject || len(entered) == 0 {
		return nil
	}
	depths, err := c.store.DLQDepths(ctx, entered)
	if err != nil {
		return fmt.Errorf("trim dead letters: %w", err)
	}
	// Rewind to the depths the first of them found.
	for _, scope := range entered {
		depths.Jobs[scope]--
		depths.Projects[scope.ProjectID]--
	}
	drop := make(map[domain.DLQScope]int)
	for _, scope := range entered {
		if c.limits.fullAt(depths, scope) && depths.Jobs[scope] > 0 {
			drop[scope]++
			depths.Jobs[scope]--
			depths.Projects[scope.ProjectID]--
		}
		depths.Jobs[scope]++
		depths.Projects[scope.ProjectID]++
	}
	if len(drop) == 0 {
		return nil
	}
	masked, err := c.store.MaskDLQOverflow(ctx, drop)
	if err != nil {
		return fmt.Errorf("trim dead letters: %w", err)
	}
	c.logger.Info("dlq overflow: dropped oldest rows", "rows", masked, "jobs", len(drop))
	return nil
}

func (c *Cap) capped() bool {
	return c != nil && (c.limits.MaxPerJob > 0 || c.limits.MaxPerProject > 0)
}

// fullAt is full over depths already read.
func (l Limits) fullAt(depths domain.DLQCounts, scope domain.DLQScope) bool {
	return (l.MaxPerJob > 0 && depths.Jobs[scope] >= l.MaxPerJob) ||
		(l.MaxPerProject > 0 && depths.Projects[scope.ProjectID] >= l.MaxPerProject)
}
