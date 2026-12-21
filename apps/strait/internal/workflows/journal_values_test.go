package workflows

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func refOf(size int64) *domain.ValueRef {
	sum := sha256.Sum256([]byte("value"))
	return &domain.ValueRef{Key: "values/p/v", Size: size, SHA256: hex.EncodeToString(sum[:])}
}

func referenced(ref *domain.ValueRef) StepWrite {
	return StepWrite{Name: "big", Type: "run", State: StepCompleted, ResultRef: ref}
}

// The shape of a reference to a large result is checked before the save: only a completed step has one, never
// beside an inline result, with a key, a hash and a size of 1 byte to 10 MiB. Whether the value is the run's is
// for the save statement.
func TestCheckSave_ResultRefs_WFL048(t *testing.T) {
	t.Parallel()
	t.Run("WFL-048 a result of 256 KB + 1 byte goes as a reference", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, checkSave(&SaveRequest{Steps: []StepWrite{referenced(refOf(domain.InlineValueLimit + 1))}}))
	})
	t.Run("WFL-049 a result of exactly 10 MB goes as a reference", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, checkSave(&SaveRequest{Steps: []StepWrite{referenced(refOf(domain.MaxValueSize))}}))
	})
	t.Run("WFL-050 a reference over 10 MB is refused too_large", func(t *testing.T) {
		t.Parallel()
		err := checkSave(&SaveRequest{Steps: []StepWrite{referenced(refOf(domain.MaxValueSize + 1))}})
		assert.Equal(t, CodeTooLarge, codeOf(err))
	})
	t.Run("WFL-048 a malformed or misplaced reference is a bad request", func(t *testing.T) {
		t.Parallel()
		both := referenced(refOf(10))
		both.Result = json.RawMessage(`1`)
		failed := referenced(refOf(10))
		failed.State, failed.Error = StepFailed, &StepError{Message: "x"}
		noHash := referenced(refOf(10))
		noHash.ResultRef.SHA256 = "ABC"
		empty := referenced(refOf(0))
		for name, step := range map[string]StepWrite{"both": both, "failed": failed, "no hash": noHash, "empty": empty} {
			assert.Equal(t, CodeBadRequest, codeOf(checkSave(&SaveRequest{Steps: []StepWrite{step}})), name)
		}
	})
}

// takingSaveStore answers a save with values with the verdict it holds, and counts the saves of each path.
type takingSaveStore struct {
	answeringSaveStore

	verdict store.WorkflowSaveVerdict
	taking  []store.WorkflowSave
	grouped int
}

func (s *takingSaveStore) SaveWorkflowSteps(ctx context.Context, saves []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error) {
	s.grouped += len(saves)
	return s.answeringSaveStore.SaveWorkflowSteps(ctx, saves)
}

func (s *takingSaveStore) SaveWorkflowStepsTakingValues(_ context.Context, save store.WorkflowSave) (store.WorkflowSaveAnswer, error) {
	s.taking = append(s.taking, save)
	if s.verdict != store.WorkflowSaved {
		return store.WorkflowSaveAnswer{Verdict: s.verdict}, nil
	}
	return store.WorkflowSaveAnswer{Verdict: store.WorkflowSaved, Steps: make([]store.WorkflowSavedStep, len(save.Steps))}, nil
}

// A save that names a large value goes alone, through the transaction that takes the value, with the reference as
// it was sent; a value the run cannot use is refused value_missing. A save over HTTP and one on a worker's stream
// go the same way.
func TestSaver_ResultRefTakesItsValue_WFL048(t *testing.T) {
	t.Parallel()
	caller := Caller{RunID: "run", ProjectID: "project", Claim: 1}
	ref := refOf(domain.InlineValueLimit + 1)

	t.Run("WFL-048 the save carries the reference to the statement that takes it", func(t *testing.T) {
		t.Parallel()
		db := &takingSaveStore{verdict: store.WorkflowSaved}
		reply, err := NewSaver(db).Save(t.Context(), caller, &SaveRequest{Steps: []StepWrite{referenced(ref), completed("small", `1`)}})
		require.NoError(t, err)
		require.Len(t, reply.Saved, 2)
		require.Len(t, db.taking, 1)
		assert.Zero(t, db.grouped, "a save with a value does not share a statement")
		var sent domain.ValueRef
		require.NoError(t, json.Unmarshal(db.taking[0].Steps[0].ResultRef, &sent))
		assert.Equal(t, *ref, sent)
		assert.Nil(t, db.taking[0].Steps[1].ResultRef)
	})
	t.Run("WFL-048 a value the run cannot use is refused value_missing", func(t *testing.T) {
		t.Parallel()
		db := &takingSaveStore{verdict: store.WorkflowValueMissing}
		_, err := NewSaver(db).Save(t.Context(), caller, &SaveRequest{Steps: []StepWrite{referenced(ref)}})
		perr, ok := errors.AsType[*ProtocolError](err)
		require.True(t, ok, "%v", err)
		assert.Equal(t, CodeValueMissing, perr.Code)
	})
	t.Run("WFL-048 a worker's save with a reference goes the same way", func(t *testing.T) {
		t.Parallel()
		db := &takingSaveStore{verdict: store.WorkflowSaved}
		sum, err := hex.DecodeString(ref.SHA256)
		require.NoError(t, err)
		req, refusal := saveRequestOf(&workerv1.StepSave{Steps: []*workerv1.StepWrite{{
			Name: "big", Type: "run", State: StepCompleted,
			ResultRef: &workerv1.ValueRef{Uri: ref.Key, SizeBytes: ref.Size, Sha256: sum},
		}}})
		require.Nil(t, refusal)
		_, err = NewSaver(db).Save(t.Context(), caller, req)
		require.NoError(t, err)
		require.Len(t, db.taking, 1)
		assert.JSONEq(t, `{"key":"values/p/v","size":262145,"sha256":"`+ref.SHA256+`"}`, string(db.taking[0].Steps[0].ResultRef))
	})
	t.Run("WFL-046 a save with inline results only shares the statement of the group", func(t *testing.T) {
		t.Parallel()
		db := &takingSaveStore{verdict: store.WorkflowSaved}
		_, err := NewSaver(db).Save(t.Context(), caller, &SaveRequest{Steps: []StepWrite{completed("small", `1`)}})
		require.NoError(t, err)
		assert.Empty(t, db.taking)
		assert.Equal(t, 1, db.grouped)
	})
}
