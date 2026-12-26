package debug

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// MaxBundleSize is the most bytes of rows a bundle holds. A row that would pass it is left out with all
// that follow, and the bundle says so.
const MaxBundleSize = 256 << 20

// bundleHead holds the fields of a domain.DebugBundle that come before its lists.
type bundleHead struct {
	SchemaVersion int                 `json:"schema_version"`
	ReadAt        time.Time           `json:"read_at"`
	Kind          domain.RunKind      `json:"kind"`
	InProgress    bool                `json:"in_progress"`
	Run           *domain.JobRun      `json:"run,omitempty"`
	PipelineRun   *domain.PipelineRun `json:"pipeline_run,omitempty"`
}

// WriteBundle writes a run's bundle as one domain.DebugBundle in JSON, redacted by r, with one row of it in
// memory at a time. Its head is the only part it writes before it reads a row, so after an error out
// holds a document that no JSON reader accepts. public gives the head and each row the ids the customer knows.
func WriteBundle(out io.Writer, parts *store.DebugBundleParts, r *Redactor, public func(any) any) error {
	return writeBundle(out, parts, r, public, MaxBundleSize)
}

func writeBundle(out io.Writer, parts *store.DebugBundleParts, r *Redactor, public func(any) any, maxSize int) error {
	if parts.Head.Run == nil && parts.Head.PipelineRun == nil {
		return errors.New("debug: a bundle needs its run")
	}
	w := &bundleWriter{out: out, redactor: r, public: public, left: maxSize}
	redacted, err := Redact(r, parts.Head)
	if err != nil {
		return err
	}
	head, err := json.Marshal(public(bundleHead{
		SchemaVersion: domain.DebugBundleSchemaVersion,
		ReadAt:        redacted.ReadAt, Kind: redacted.Kind, InProgress: redacted.InProgress,
		Run: redacted.Run, PipelineRun: redacted.PipelineRun,
	}))
	if err != nil {
		return fmt.Errorf("encode debug bundle: %w", err)
	}
	w.write(bytes.TrimSuffix(head, []byte("}")))

	// The small parts come first, so that a bundle that reaches its size still has them.
	writePart(w, "attempts", parts.Attempts)
	writePart(w, "steps", parts.Steps)
	writePart(w, "step_runs", parts.StepRuns)
	writePart(w, "step_decisions", parts.StepDecisions)
	writePart(w, "events", parts.Events)
	writePart(w, "outputs", parts.Outputs)
	writePart(w, "checkpoints", parts.Checkpoints)
	writePart(w, "resource_snapshots", parts.ResourceSnapshots)
	writeList(w, "truncated", w.truncated)
	writeList(w, "notes", redacted.Notes)
	w.write([]byte("}\n"))
	return w.err
}

// bundleWriter keeps the first error, after which it writes nothing.
type bundleWriter struct {
	out       io.Writer
	redactor  *Redactor
	public    func(any) any
	left      int
	full      bool
	truncated []domain.DebugTruncation
	err       error
}

func (w *bundleWriter) write(text []byte) {
	if w.err != nil {
		return
	}
	if _, err := w.out.Write(text); err != nil {
		w.err = fmt.Errorf("write debug bundle: %w", err)
	}
}

func writePart[T any](w *bundleWriter, name domain.DebugWord, part store.DebugPart[T]) {
	w.write([]byte(`,"` + name + `":[`))
	written := 0
	for row, err := range part.Rows {
		if w.err == nil {
			w.err = err
		}
		if w.err != nil || w.full {
			break
		}
		if writeRow(w, row, written == 0) {
			written++
		}
	}
	w.write([]byte("]"))

	leftOut := max(part.Stored-written, 0) + part.Dropped
	if leftOut == 0 {
		return
	}
	reason := domain.DebugTruncatedLimit
	switch {
	case w.full:
		reason = domain.DebugTruncatedSize
	case part.Dropped > 0:
		reason = domain.DebugTruncatedTimelineFull
	}
	w.truncated = append(w.truncated, domain.DebugTruncation{Part: name, LeftOut: leftOut, Reason: reason})
}

// writeRow redacts and writes one row. It reports false for a row that was not written: the bundle is
// full, or an error ended it.
func writeRow[T any](w *bundleWriter, row T, first bool) bool {
	redacted, err := Redact(w.redactor, row)
	if err != nil {
		w.err = err
		return false
	}
	text, err := json.Marshal(w.public(redacted))
	if err != nil {
		w.err = fmt.Errorf("encode debug bundle: %w", err)
		return false
	}
	if len(text) > w.left {
		w.full = true
		return false
	}
	w.left -= len(text)
	if !first {
		w.write([]byte(","))
	}
	w.write(text)
	return w.err == nil
}

func writeList[T any](w *bundleWriter, name string, rows []T) {
	if rows == nil {
		rows = []T{}
	}
	text, err := json.Marshal(rows)
	if err != nil {
		w.err = errors.Join(w.err, fmt.Errorf("encode debug bundle: %w", err))
		return
	}
	w.write([]byte(`,"` + name + `":`))
	w.write(text)
}
