package workflows

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"strait/internal/domain"
	"strait/internal/store"
)

// ValueLoader reads all bytes of a value the run uploaded or owns, at most domain.MaxValueSize, checking the size and
// hash the reference names. A value the run does not have is store.ErrBlobNotFound, and a reference with another size
// or hash a *store.BigValueIntegrityError. The big values module owns the values (internal/bigvalue, Values.Load);
// the wiring hands the read in, so this module does not import another module's code.
type ValueLoader func(ctx context.Context, projectID, runID string, ref domain.ValueRef) ([]byte, error)

// maxRefInputBytes bounds the referenced inputs one save reads, as the saves queued at a time are bounded. Each one
// is at most domain.MaxValueSize, which the parse of the reference holds.
const maxRefInputBytes = maxQueuedSaveBytes

// SetValueLoader sets how the saver reads the input of an invoke of a workflow sent by reference, to check it against
// the input schema of the child. Without one, a referenced input is not checked.
func (s *Saver) SetValueLoader(load ValueLoader) {
	s.values = load
}

// loadInputRefs reads the referenced input of each invoke of a workflow in the opening, before its transaction, so
// the opening checks it against the input schema of the version it pins the child to, as it checks an inline input.
// A value the run does not have, or whose bytes do not have the reference's size and hash, refuses the save with
// value_missing, as the opening would; nothing is written.
func (s *Saver) loadInputRefs(ctx context.Context, caller Caller, open *store.WorkflowWaitOpening) error {
	if s.values == nil {
		return nil
	}
	refs := inputRefs{read: map[domain.ValueRef][]byte{}}
	for i := range open.Steps {
		for j := range open.Steps[i].Waits {
			target := open.Steps[i].Waits[j].Invoke
			if target == nil || target.Kind != store.InvokeWorkflow || target.InputRef == nil {
				continue
			}
			data, err := refs.load(ctx, s, caller, target)
			if err != nil {
				return err
			}
			target.RefInput = data
		}
	}
	return nil
}

// inputRefs are the referenced inputs one save read, each read once, and their bytes.
type inputRefs struct {
	read  map[domain.ValueRef][]byte
	total int64
}

func (r *inputRefs) load(ctx context.Context, s *Saver, caller Caller, target *store.WorkflowInvokeTarget) ([]byte, error) {
	ref := *target.InputRef
	if data, ok := r.read[ref]; ok {
		return data, nil
	}
	field := strings.TrimSuffix(target.InputField, ".input") + ".input_ref"
	r.total += ref.Size
	if r.total > maxRefInputBytes {
		return nil, refuse(CodeTooLarge, field,
			fmt.Sprintf("the inputs sent by reference in one save have at most %d bytes", maxRefInputBytes))
	}
	data, err := s.loadInputRef(ctx, caller, ref, field)
	if err != nil {
		return nil, err
	}
	r.read[ref] = data
	return data, nil
}

// loadInputRef reads one referenced input and checks that its bytes are the ones the reference names.
func (s *Saver) loadInputRef(ctx context.Context, caller Caller, ref domain.ValueRef, field string) ([]byte, error) {
	data, err := s.values(ctx, caller.ProjectID, caller.RunID, ref)
	_, wrong := errors.AsType[*store.BigValueIntegrityError](err)
	switch {
	case wrong || errors.Is(err, store.ErrBlobNotFound):
		return nil, refuse(CodeValueMissing, field, "the input names a value the run did not upload, that is gone, or that has another size or hash")
	case err != nil:
		return nil, fmt.Errorf("read the input of an invoke: %w", err)
	}
	sum := sha256.Sum256(data)
	if int64(len(data)) != ref.Size || hex.EncodeToString(sum[:]) != ref.SHA256 {
		return nil, refuse(CodeValueMissing, field, "the value of the input does not have the size and hash of its reference")
	}
	return data, nil
}
