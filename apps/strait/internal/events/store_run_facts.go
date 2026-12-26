package events

import (
	"context"

	"github.com/samber/lo"

	"strait/internal/store"
)

// The reads of RunFactQueries give the rows of the store the types of this package, which store cannot import. They
// stand before the methods of store.Queries, whose types are its own.

func (s queriesStore) ListRunFacts(ctx context.Context, system store.SystemScope, runIDs []string) (map[string]RunFacts, error) {
	facts, err := s.Queries.ListRunFacts(ctx, system, runIDs)
	if err != nil {
		return nil, err
	}
	return lo.MapValues(facts, func(f store.RunFacts, _ string) RunFacts { return RunFacts(f) }), nil
}

func (s queriesStore) ListSubscriptionFilters(ctx context.Context, system store.SystemScope, ids []string) (map[string]SubscriptionFilter, error) {
	filters, err := s.Queries.ListSubscriptionFilters(ctx, system, ids)
	if err != nil {
		return nil, err
	}
	return lo.MapValues(filters, func(f store.SubscriptionFilter, _ string) SubscriptionFilter { return SubscriptionFilter(f) }), nil
}
