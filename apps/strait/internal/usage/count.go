package usage

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/store"
)

// Count is an admission that needs no read of the database, made by the statement that
// writes what it counts (store.RunWrite). It saves that admission its round trip.
type Count struct {
	write   *store.UsageRunWrite
	service *Service
	key     leaseKey
	leaseID string
}

// Write is the count, to make with the run insert.
func (c *Count) Write() *store.UsageRunWrite { return c.write }

// Done is called after the statement ran in the caller's transaction. It reports whether the
// run was counted. When it was not, the lease had been taken back and the caller calls Admit,
// which decides against the limit.
func (c *Count) Done(ctx context.Context) bool {
	if c.leaseID == "" {
		return c.write.Made()
	}
	if !c.write.Made() {
		c.service.leases.lost(c.key, c.leaseID)
		return false
	}
	recordLeaseAdmission(ctx, admissionLease)
	return true
}

// Prepare returns the count that admits amount of meter for the project when it can be
// decided without reading the database: from a leased slice, or because no limit applies.
// ok is false when the database has to decide, and the caller then calls Admit.
//
//nolint:cyclop,gocognit,gocyclo // admission steps run in order and restructuring them is a rate limit review
func (s *Service) Prepare(ctx context.Context, projectID string, meter Meter, amount int64) (count *Count, ok bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "usage.Prepare")
	defer span.End()
	span.SetAttributes(attribute.String("usage.meter", string(meter)))

	if err := validateAmount(meter, amount); err != nil {
		return nil, false, err
	}
	if projectID == "" {
		return nil, false, errors.New("usage: project id is required")
	}
	if _, postgres := s.store.(PGStore); !postgres || amount == 0 {
		return nil, false, nil
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, false, degraded("record "+string(meter), err)
	}

	now := s.now()
	limits := s.periodLimits(projectID, meter, now)
	if s.mode == ModeDisabled {
		limits = nil
	}
	leasing := s.leases.isRunning()
	// A warning needs the exact count.
	if leasing && (s.mode != ModeWarn || len(limits) == 0) {
		key := leaseKey{projectID: projectID, meter: meter, day: Day(now)}
		if id, held := s.leases.take(key, amount, limits); held {
			write, err := store.NewLeaseUsageRunWrite(ctx, scope, id, amount)
			if err != nil {
				return nil, false, degraded("record "+string(meter), err)
			}
			span.SetAttributes(attribute.Bool("usage.leased", true))
			return &Count{write: write, service: s, key: key, leaseID: id}, true, nil
		}
	}
	if len(limits) > 0 {
		return nil, false, nil
	}
	if leasing {
		recordLeaseAdmission(ctx, admissionDatabase)
	}
	write, err := store.NewDailyUsageRunWrite(ctx, scope, meter, now, amount)
	if err != nil {
		return nil, false, degraded("record "+string(meter), err)
	}
	return &Count{write: write, service: s}, true, nil
}
