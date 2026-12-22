package workers

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/leonardomso/tick"
	"github.com/samber/lo"

	"strait/internal/groupcommit"
	"strait/internal/store"
)

const (
	// maxAnswerBatchBytes is the most output and error text of one statement of more than one answer.
	maxAnswerBatchBytes = 4 << 20
	// answerStatementTimeout bounds one statement, so that one the database does not end leaves its callers
	// time for another try.
	answerStatementTimeout = 5 * time.Second
	// maxSoloResultWrites bounds the results of this node that are being stored by statements of their own:
	// one whose task another transaction holds, and one that no dispatch waits for. Each holds at most one
	// connection of the dispatch pool.
	maxSoloResultWrites = 4
	// maxAnswerStatements bounds the projects of one batch that are written at the same time.
	maxAnswerStatements = 4
)

// errAnswerAlone answers a result that its batch could not store, because its task is locked or the database
// refuses its value. It is then written by a statement of its own, which waits for the lock or names the refusal.
var errAnswerAlone = errors.New("the answer has to be stored alone")

// answerStore stores what workers answered; store.Queries is the implementation.
type answerStore interface {
	RecordWorkerAnswer(ctx context.Context, answer store.WorkerAnswer) (store.WorkerTaskReceipt, error)
	RecordWorkerAnswers(ctx context.Context, scope store.ProjectScope, answers []store.WorkerAnswer) ([]store.WorkerTaskReceipt, error)
}

var _ answerStore = (*store.Queries)(nil)

// answerRecorder stores the results of this node. Those that arrive together share a commit, and nobody is told
// of a result before that commit. A statement is of one project and runs on its scope, because workers chose the
// ids in it.
type answerRecorder struct {
	store answerStore
	group *groupcommit.Group[store.WorkerAnswer, answerOutcome]
	// solo holds a token for each result being stored alone.
	solo chan struct{}
}

type answerOutcome struct {
	receipt store.WorkerTaskReceipt
	err     error
}

func newAnswerRecorder(s answerStore) *answerRecorder {
	r := &answerRecorder{store: s, solo: make(chan struct{}, maxSoloResultWrites)}
	r.group = groupcommit.NewLimited(r.write, groupcommit.Limits[store.WorkerAnswer]{
		Size:     func(a store.WorkerAnswer) int { return len(a.Output) + len(a.Error) },
		MaxBytes: maxAnswerBatchBytes,
		Key:      func(a store.WorkerAnswer) string { return a.ProjectID },
	})
	return r
}

// record stores one answer and returns once it is committed.
func (r *answerRecorder) record(ctx context.Context, answer store.WorkerAnswer) (store.WorkerTaskReceipt, error) {
	if uuid.Validate(answer.TaskID) == nil && uuid.Validate(answer.RunID) == nil {
		out, err := r.group.Add(ctx, answer)
		if err == nil {
			err = out.err
		}
		if !errors.Is(err, errAnswerAlone) {
			return out.receipt, err
		}
	}
	done, err := r.alone(ctx)
	if err != nil {
		return store.WorkerTaskReceipt{}, err
	}
	defer done()
	return r.store.RecordWorkerAnswer(ctx, answer)
}

// recordAnswer is record for a service that may have no recorder.
func (s *workerService) recordAnswer(ctx context.Context, answer store.WorkerAnswer) (store.WorkerTaskReceipt, error) {
	if s.answers == nil {
		return s.queries.RecordWorkerAnswer(ctx, answer)
	}
	return s.answers.record(ctx, answer)
}

// alone waits for one of the node's few connections for results that share no statement. A caller that holds one
// must not call record, which may need one.
func (r *answerRecorder) alone(ctx context.Context) (done func(), err error) {
	if r == nil {
		return func() {}, nil
	}
	select {
	case r.solo <- struct{}{}:
		return func() { <-r.solo }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// write stores a batch, the answers of each project by a statement of their own.
func (r *answerRecorder) write(ctx context.Context, answers []store.WorkerAnswer) ([]answerOutcome, error) {
	outcomes := make([]answerOutcome, len(answers))
	projects := lo.PartitionBy(lo.Range(len(answers)), func(i int) string { return answers[i].ProjectID })
	err := tick.ForEach(ctx, maxAnswerStatements, "store worker answers", projects, func(ctx context.Context, members []int) error {
		r.writeProject(ctx, answers, members, outcomes)
		return nil
	})
	return outcomes, err
}

// writeProject stores the answers at members, which are of one project, and sets their outcomes. When one of
// them keeps the statement from storing any, the batch is divided until that one is alone.
func (r *answerRecorder) writeProject(ctx context.Context, answers []store.WorkerAnswer, members []int, outcomes []answerOutcome) {
	batch := make([]store.WorkerAnswer, len(members))
	for i, at := range members {
		batch[i] = answers[at]
	}
	var receipts []store.WorkerTaskReceipt
	scope, err := store.NewProjectScope(batch[0].ProjectID)
	if err == nil {
		statement, cancel := context.WithTimeout(ctx, answerStatementTimeout)
		receipts, err = r.store.RecordWorkerAnswers(statement, scope, batch)
		cancel()
	}
	if errors.Is(err, store.ErrWorkerTaskLocked) || valueRefused(err) {
		if half := len(members) / 2; half > 0 {
			r.writeProject(ctx, answers, members[:half], outcomes)
			r.writeProject(ctx, answers, members[half:], outcomes)
			return
		}
		err = errAnswerAlone
	}
	if err == nil && len(receipts) != len(members) {
		err = fmt.Errorf("store worker answers: %d receipts for %d answers", len(receipts), len(members))
	}
	if err != nil {
		for _, at := range members {
			outcomes[at].err = err
		}
		return
	}
	for i, receipt := range receipts {
		outcomes[members[i]].receipt = receipt
	}
}
