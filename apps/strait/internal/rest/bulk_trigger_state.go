package rest

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
)

// bulkTriggerState decides what each item of one bulk trigger becomes, in order,
// and then creates the new runs together. What the items have in common is read
// once, so the number of statements does not grow with them.
type bulkTriggerState struct {
	server *Server
	ctx    context.Context //nolint:containedctx // Built and dropped within one request.
	// tx is the admission guard's transaction, or nil when the job needs no
	// admission locks. writeTx is the transaction the runs are written on.
	tx           store.DBTX
	writeTx      store.DBTX
	job          *domain.Job
	projectQuota *store.ProjectQuota
	batchID      string
	base         triggerRunBase

	// items are the items before the first invalid one, and refusal is the error
	// of that one, nil when every item is valid.
	items   []bulkItem
	refusal error

	// metered says that the request spends enqueue tokens and that an item
	// deduplicates against the earlier items too. Both hold for a request with an
	// idempotency key or with admission locks, and not for a plain one.
	metered bool

	// queuedRuns, activeRuns and recentRuns count the runs before this request. queuedRuns and recentRuns
	// stop at the limit they are compared with, so the runs of this request added to them decide as exactly.
	queuedRuns         int
	activeRuns         int
	recentRuns         int
	dailyBudgetChecked bool
	// gated says whether the job's runs may wait for a dependency, once gateKnown.
	gated     bool
	gateKnown bool

	keyHolders     map[string]store.RunRef
	payloadMatches []store.PayloadMatch
	// createdByKey and createdByPayload find the run of this request that an
	// earlier item with the same key or payload creates, as an index of newRuns.
	createdByKey     map[string]int
	createdByPayload map[int]int

	newRuns []*domain.JobRun
	answers []bulkItemAnswer
	results []BulkTriggerResult
	created int
}

// bulkItemAnswer is the run an item resolved to: one that existed before the
// request, or the run at newRun in newRuns.
type bulkItemAnswer struct {
	existing *store.RunRef
	newRun   int
	// repeats is set when an earlier item creates newRun.
	repeats        bool
	idempotencyHit bool
}

func newBulkTriggerState(
	s *Server,
	job *domain.Job,
	projectQuota *store.ProjectQuota,
	batchID string,
	items []bulkItem,
) *bulkTriggerState {
	return &bulkTriggerState{
		server:           s,
		job:              job,
		projectQuota:     projectQuota,
		batchID:          batchID,
		items:            items,
		createdByKey:     make(map[string]int),
		createdByPayload: make(map[int]int),
		newRuns:          make([]*domain.JobRun, 0, len(items)),
		answers:          make([]bulkItemAnswer, 0, len(items)),
	}
}

// admitItems resolves every item in order. The first refusal in that order
// answers the request, so the refusal of an invalid item comes last.
func (b *bulkTriggerState) admitItems() error {
	b.metered = b.tx != nil || lo.SomeBy(b.items, func(item bulkItem) bool { return item.idempotencyKey != "" })
	if err := b.loadAdmissionCounters(); err != nil {
		return err
	}
	if err := b.loadExistingRuns(); err != nil {
		return err
	}
	for i := range b.items {
		answer, err := b.admitItem(i, &b.items[i])
		if err != nil {
			return err
		}
		b.answers = append(b.answers, answer)
	}
	return b.refusal
}

func (b *bulkTriggerState) loadAdmissionCounters() error {
	admission := b.server.triggerAdmission()
	var err error
	if b.projectQuota != nil && b.projectQuota.MaxQueuedRuns > 0 {
		if b.queuedRuns, err = admission.CountQueued(b.ctx, b.tx, b.job.ProjectID, b.projectQuota.MaxQueuedRuns); err != nil {
			return internalError("failed to count project queued runs", err)
		}
	}
	if b.projectQuota != nil && b.projectQuota.MaxExecutingRuns > 0 {
		if b.activeRuns, err = admission.CountExecuting(b.ctx, b.tx, b.job.ProjectID); err != nil {
			return internalError("failed to count project active runs", err)
		}
	}
	if jobHasRateLimit(b.job) {
		window := time.Duration(b.job.RateLimitWindowSecs) * time.Second
		if b.recentRuns, err = admission.CountRunsSince(b.ctx, b.tx, b.job.ID, window, b.job.RateLimitMax); err != nil {
			return internalError("failed to evaluate job rate limit", err)
		}
	}
	return nil
}

// loadExistingRuns finds the runs that already answer for the items: the
// holders of their keys and, for a job that deduplicates, the recent runs with
// their payloads.
func (b *bulkTriggerState) loadExistingRuns() error {
	keys := lo.Uniq(lo.FilterMap(b.items, func(item bulkItem, _ int) (string, bool) {
		return item.idempotencyKey, item.idempotencyKey != ""
	}))
	scope, err := requestProjectScope(b.job.ProjectID)
	if err != nil {
		return err
	}
	if b.keyHolders, err = b.server.runTriggerer().ExistingByKey(b.ctx, scope, b.job.ID, keys); err != nil {
		return internalError("failed to check idempotency keys", err)
	}
	if b.job.DedupWindowSecs <= 0 {
		return nil
	}
	payloads := lo.Map(b.items, func(item bulkItem, _ int) json.RawMessage { return item.payload })
	window := time.Duration(b.job.DedupWindowSecs) * time.Second
	if b.payloadMatches, err = b.server.recentRunsByPayloads(b.ctx, scope, b.job.ID, payloads, window); err != nil {
		return internalError("failed to evaluate payload deduplication", err)
	}
	for i := range b.items {
		large := largePayloadOf(b.ctx, i)
		if large == nil {
			continue
		}
		run, err := b.server.findRecentRunByPayloadHash(b.ctx, b.job, large.hash, window)
		if err != nil {
			return internalError("failed to evaluate payload deduplication", err)
		}
		if run != nil {
			b.payloadMatches[i].Run = &store.RunRef{ID: run.ID, State: run.Status}
		}
	}
	return nil
}

// admitItem resolves one item: to a run that exists, to the run of an earlier
// item, or to a new one.
func (b *bulkTriggerState) admitItem(itemIdx int, item *bulkItem) (bulkItemAnswer, error) {
	if answer, ok := b.keyHit(itemIdx, item); ok {
		return answer, nil
	}
	if err := b.server.checkTriggerDispatchPriority(b.ctx, b.job.ProjectID, item.req.Priority); err != nil {
		return bulkItemAnswer{}, bulkItemError(itemIdx, err)
	}
	if err := b.checkAdmissionLimits(); err != nil {
		return bulkItemAnswer{}, err
	}
	if answer, ok := b.payloadHit(itemIdx); ok {
		return answer, nil
	}
	if err := b.checkDailyBudgetOnce(); err != nil {
		return bulkItemAnswer{}, err
	}

	run, err := b.server.newTriggerRun(b.base, &triggerRequestState{
		job:            b.job,
		req:            item.req,
		payload:        item.payload,
		idempotencyKey: item.idempotencyKey,
		projectQuota:   b.projectQuota,
		large:          largePayloadOf(b.ctx, itemIdx),
	})
	if err != nil {
		return bulkItemAnswer{}, err
	}
	run.BatchID = b.batchID
	if err := b.holdWhileDependent(run); err != nil {
		return bulkItemAnswer{}, internalError("failed to enqueue batch", err)
	}
	return b.addRun(itemIdx, run), nil
}

// addRun puts run in the request's intake, where later items can find it.
func (b *bulkTriggerState) addRun(itemIdx int, run *domain.JobRun) bulkItemAnswer {
	index := len(b.newRuns)
	b.newRuns = append(b.newRuns, run)
	if run.IdempotencyKey != "" {
		b.createdByKey[run.IdempotencyKey] = index
	}
	if b.payloadMatches != nil && (b.metered || run.Status == domain.RunStateWaiting) {
		b.createdByPayload[b.payloadMatches[itemIdx].First] = index
	}
	return bulkItemAnswer{newRun: index}
}

func (b *bulkTriggerState) keyHit(itemIdx int, item *bulkItem) (bulkItemAnswer, bool) {
	if item.idempotencyKey == "" {
		return bulkItemAnswer{}, false
	}
	if index, ok := b.createdByKey[item.idempotencyKey]; ok {
		return bulkItemAnswer{newRun: index, repeats: true, idempotencyHit: true}, true
	}
	holder, ok := b.keyHolders[item.idempotencyKey]
	if !ok {
		return bulkItemAnswer{}, false
	}
	slog.Info("idempotency hit",
		fieldJobID, b.job.ID,
		"idempotency_key_hash", hashIdempotencyKey(item.idempotencyKey),
		"existing_run_id", holder.ID,
		"existing_run_status", holder.State,
		"item_index", itemIdx)
	return bulkItemAnswer{existing: &holder, idempotencyHit: true}, true
}

func (b *bulkTriggerState) payloadHit(itemIdx int) (bulkItemAnswer, bool) {
	if b.payloadMatches == nil {
		return bulkItemAnswer{}, false
	}
	match := b.payloadMatches[itemIdx]
	if index, ok := b.createdByPayload[match.First]; ok {
		return bulkItemAnswer{newRun: index, repeats: true}, true
	}
	return bulkItemAnswer{existing: match.Run}, match.Run != nil
}

// checkAdmissionLimits refuses a run over a limit. The runs of the earlier items
// count, as the runs that were there before the request do.
func (b *bulkTriggerState) checkAdmissionLimits() error {
	if quota := b.projectQuota; quota != nil {
		if quota.MaxQueuedRuns > 0 && b.queuedRuns+len(b.newRuns) >= quota.MaxQueuedRuns {
			return newTriggerLimit429("project queued quota exceeded")
		}
		if quota.MaxExecutingRuns > 0 && b.activeRuns >= quota.MaxExecutingRuns {
			return newTriggerLimit429("project executing quota exceeded")
		}
	}
	if jobHasRateLimit(b.job) && b.recentRuns+len(b.newRuns) >= b.job.RateLimitMax {
		return newTriggerLimit429("job rate limit exceeded")
	}
	return nil
}

func (b *bulkTriggerState) checkDailyBudgetOnce() error {
	if b.dailyBudgetChecked {
		return nil
	}
	if err := b.server.checkTriggerDailyCostBudget(b.ctx, b.job.ProjectID, b.projectQuota); err != nil {
		return err
	}
	b.dailyBudgetChecked = true
	return nil
}

// holdWhileDependent makes a run that is due now wait while a job dependency of
// it is unmet. Only the runs of a job with dependencies are looked at.
func (b *bulkTriggerState) holdWhileDependent(run *domain.JobRun) error {
	if run.Status != domain.RunStateQueued {
		return nil
	}
	if !b.gateKnown {
		gated, err := b.server.jobHasDependencies(b.ctx, run.ProjectID, run.JobID)
		if err != nil {
			return err
		}
		b.gated, b.gateKnown = gated, true
	}
	if !b.gated {
		return nil
	}
	_, err := b.server.holdWhileUnmet(b.ctx, run)
	return err
}

// createRuns creates the new runs and answers every item. A key that another
// request took since admitItems looked answers with that request's run.
func (b *bulkTriggerState) createRuns() error {
	created := make([]runs.IntakeResult, 0)
	if len(b.newRuns) > 0 {
		if err := b.server.checkTriggerDeadLetterLimit(b.ctx, b.job.ProjectID, b.job.ID); err != nil {
			return err
		}
		var err error
		created, err = b.server.runTriggerer().CreateBatch(b.ctx, runs.IntakeRequest{
			Runs: b.newRuns, Tx: b.intakeTx(), Throttled: b.metered,
		})
		if err != nil {
			if apiErr := enqueueAPIError(err); apiErr != nil {
				return apiErr
			}
			return internalError("failed to enqueue batch", err)
		}
	}
	b.results = make([]BulkTriggerResult, len(b.answers))
	for i, answer := range b.answers {
		b.results[i] = answer.result(created)
	}
	b.created = lo.CountBy(created, func(r runs.IntakeResult) bool { return !r.Existing })
	return nil
}

func (a bulkItemAnswer) result(created []runs.IntakeResult) BulkTriggerResult {
	run, idempotencyHit := a.existing, a.idempotencyHit
	if run == nil {
		run = &created[a.newRun].Run
		idempotencyHit = idempotencyHit || (created[a.newRun].Existing && !a.repeats)
	}
	return BulkTriggerResult{ID: run.ID, Status: run.State, IdempotencyHit: idempotencyHit}
}

// intakeTx is the transaction that already holds the batch row, which the runs
// reference and no other connection sees until it commits: the one this request
// writes on, otherwise the request's.
func (b *bulkTriggerState) intakeTx() store.DBTX {
	if b.writeTx != nil {
		return b.writeTx
	}
	if b.tx != nil {
		return b.tx
	}
	if requestTx, ok := store.TxFromContext(b.ctx); ok {
		return requestTx
	}
	return nil
}

// payloadLookupStore finds the recent runs with many payloads in one statement.
type payloadLookupStore interface {
	ListRecentRunsByPayloads(ctx context.Context, scope store.ProjectScope, jobID string, payloads []json.RawMessage, window time.Duration) ([]store.PayloadMatch, error)
}

var _ payloadLookupStore = (*store.Queries)(nil)

func (s *Server) recentRunsByPayloads(ctx context.Context, scope store.ProjectScope, jobID string, payloads []json.RawMessage, window time.Duration) ([]store.PayloadMatch, error) {
	if lookup, ok := s.store.(payloadLookupStore); ok {
		return lookup.ListRecentRunsByPayloads(ctx, scope, jobID, payloads, window)
	}
	matches := make([]store.PayloadMatch, len(payloads))
	first := make(map[string]int, len(payloads))
	for i, payload := range payloads {
		if _, repeated := first[string(payload)]; !repeated {
			first[string(payload)] = i
		}
		matches[i].First = first[string(payload)]
		run, err := s.runIntakeStore().FindRecentRunByPayload(ctx, jobID, payload, window)
		if err != nil {
			return nil, err
		}
		if run != nil {
			matches[i].Run = &store.RunRef{ID: run.ID, State: run.Status}
		}
	}
	return matches, nil
}
