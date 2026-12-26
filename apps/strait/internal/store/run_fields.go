package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
)

// RunFields is what a RunMove writes on its run besides the state. The zero value of a field leaves its
// column as it is. A column that a batch cannot write has no field here, so a caller that asks for one does
// not compile: as a name in a map it would fail every such move, and leave the run running.
type RunFields struct {
	Attempt FieldWrite[int]
	// Result is the result of the run. An empty one is stored as none. A move carries it or ResultRef.
	Result FieldWrite[json.RawMessage]
	// ResultRef names the result in object storage.
	ResultRef *domain.ValueRef
	// Error is the error text of the run. An empty one is stored as none, and a text without a
	// DeclaredError clears the one before.
	Error         FieldWrite[string]
	DeclaredError *domain.DeclaredError
	// FailureReason is written by every move, as none when it is empty.
	FailureReason domain.FailureReason
	StartedAt     FieldWrite[*time.Time]
	FinishedAt    FieldWrite[*time.Time]
	NextRetryAt   FieldWrite[*time.Time]
	RetryingSince FieldWrite[*time.Time]
	DispatchTrace *domain.ExecutionTrace
}

// FieldWrite is a value to write to a column, or nothing to write when it is zero.
type FieldWrite[T any] struct {
	value T
	set   bool
}

// WriteValue writes value.
func WriteValue[T any](value T) FieldWrite[T] { return FieldWrite[T]{value: value, set: true} }

// WriteTime writes the time at.
func WriteTime(at time.Time) FieldWrite[*time.Time] { return WriteValue(&at) }

// ClearTime writes that there is no time.
func ClearTime() FieldWrite[*time.Time] { return WriteValue[*time.Time](nil) }

// Get returns the value to write, and false when there is none.
func (w FieldWrite[T]) Get() (T, bool) { return w.value, w.set }

// CustomerBytes is the size of the values that a customer chose.
func (f *RunFields) CustomerBytes() int { return len(f.Result.value) + len(f.Error.value) }

// Map returns the fields under the names UpdateRunStatus takes, for a move that is not made in a batch.
func (f *RunFields) Map() map[string]any {
	fields := map[string]any{}
	putField(fields, fieldAttempt, f.Attempt)
	putField(fields, fieldResult, f.Result)
	putField(fields, fieldError, f.Error)
	for key, at := range map[string]FieldWrite[*time.Time]{
		fieldStartedAt: f.StartedAt, fieldFinishedAt: f.FinishedAt,
		fieldNextRetryAt: f.NextRetryAt, fieldRetryingSince: f.RetryingSince,
	} {
		switch {
		case !at.set:
		case at.value == nil:
			fields[key] = nil
		default:
			fields[key] = *at.value
		}
	}
	if f.ResultRef != nil {
		fields[fieldResultRef] = f.ResultRef
	}
	if f.DeclaredError != nil {
		fields[fieldDeclaredError] = f.DeclaredError
	}
	if f.FailureReason != domain.FailureReasonNone {
		fields[fieldFailureReason] = f.FailureReason
	}
	if f.DispatchTrace != nil {
		fields[fieldDispatchTrace] = f.DispatchTrace
	}
	return fields
}

func putField[T any](fields map[string]any, key string, write FieldWrite[T]) {
	if write.set {
		fields[key] = write.value
	}
}

// The bits of runMoveRow.mask, which say in the statement which columns a row writes. The failure reason
// has none because every move writes it, and a declared error goes with the error it belongs to.
const (
	writesAttempt int32 = 1 << iota
	writesResult
	writesError
	writesStartedAt
	writesFinishedAt
	writesNextRetryAt
	writesDispatchTrace
	writesRetryingSince
	writesResultRef
)

// encodeFields sets what the statement needs to write fields.
func (row *runMoveRow) encodeFields(f *RunFields) error {
	row.failureReason = lo.EmptyableToPtr(string(f.FailureReason))
	if attempt, ok := f.Attempt.Get(); ok {
		row.mask |= writesAttempt
		row.attempt = new(int32(attempt)) //nolint:gosec // An attempt number is within the run's attempt budget.
	}
	if text, ok := f.Error.Get(); ok {
		row.mask |= writesError
		row.errorText = lo.EmptyableToPtr(text)
	}
	row.encodeTimes(f)
	if err := row.encodeResult(f); err != nil {
		return err
	}
	var err error
	if f.DeclaredError != nil {
		if row.declaredError, err = json.Marshal(f.DeclaredError); err != nil {
			return fmt.Errorf("marshal %s: %w", fieldDeclaredError, err)
		}
	}
	if f.DispatchTrace != nil {
		row.mask |= writesDispatchTrace
		if row.trace, err = json.Marshal(f.DispatchTrace); err != nil {
			return fmt.Errorf("marshal %s: %w", fieldDispatchTrace, err)
		}
	}
	return nil
}

func (row *runMoveRow) encodeTimes(f *RunFields) {
	if at, ok := f.StartedAt.Get(); ok {
		row.mask |= writesStartedAt
		row.startedAt = at
	}
	if at, ok := f.FinishedAt.Get(); ok {
		row.mask |= writesFinishedAt
		row.finishedAt = at
	}
	if at, ok := f.RetryingSince.Get(); ok {
		row.mask |= writesRetryingSince
		row.retryingSince = at
	}
	if due, ok := f.NextRetryAt.Get(); ok {
		row.mask |= writesNextRetryAt
		if due != nil {
			row.nextRetryIn = new(dueIn(*due).Seconds())
		}
	}
}

// encodeResult puts the reference where the result goes: a run has one of the two, and the mask says which,
// so a batch without a reference carries nothing more.
func (row *runMoveRow) encodeResult(f *RunFields) error {
	result, ok := f.Result.Get()
	if ok && f.ResultRef != nil {
		return errors.New("move with a result and a reference to one")
	}
	if f.ResultRef != nil {
		encoded, err := json.Marshal(f.ResultRef)
		if err != nil {
			return fmt.Errorf("marshal %s: %w", fieldResultRef, err)
		}
		row.mask |= writesResultRef
		row.result = encoded
		return nil
	}
	if !ok {
		return nil
	}
	row.mask |= writesResult
	if len(result) == 0 {
		return nil
	}
	// The statement embeds the value in its own JSON, so a bad one is refused here, alone.
	if !json.Valid(result) {
		return fmt.Errorf("move field %s: not valid JSON", fieldResult)
	}
	row.result = result
	return nil
}
