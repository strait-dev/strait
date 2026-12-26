package bundle

import "fmt"

// ImportFailure marks one diff entry, by index, as failed during apply.
type ImportFailure struct {
	// Index is the position in the diff slice.
	Index int
	Err   error
}

// NewImportResult tallies a diff and its failures into an ImportResult. Every
// diff entry is counted exactly once: an entry with a failure is Failed and
// not also Created or Updated, so Created + Updated + Skipped + Failed always
// equals the number of resources in the diff. A failure whose index is outside
// the diff, or a second failure for the same index, is not counted again.
func NewImportResult(diff []DiffEntry, failures []ImportFailure) ImportResult {
	failed := make(map[int]error, len(failures))
	for _, f := range failures {
		if f.Index < 0 || f.Index >= len(diff) {
			continue
		}
		if _, dup := failed[f.Index]; !dup {
			failed[f.Index] = f.Err
		}
	}

	result := ImportResult{Diff: diff}
	for i := range diff {
		entry := &diff[i]
		if err, isFailed := failed[i]; isFailed {
			result.Failed++
			msg := "unknown error"
			if err != nil {
				msg = err.Error()
			}
			result.Errors = append(result.Errors, fmt.Sprintf("%s %s: %s", entry.ResourceType, entry.Slug, msg))
			continue
		}
		switch entry.Action {
		case DiffCreate:
			result.Created++
		case DiffUpdate:
			result.Updated++
		case DiffSkip:
			result.Skipped++
		default:
			result.Failed++
			result.Errors = append(result.Errors, fmt.Sprintf("%s %s: unknown diff action %q", entry.ResourceType, entry.Slug, entry.Action))
		}
	}
	return result
}

// Total is the number of resources the result accounts for.
func (r ImportResult) Total() int {
	return r.Created + r.Updated + r.Skipped + r.Failed
}
