package record_test

import (
	"reflect"
	"strings"
	"testing"

	"strait/internal/record"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
)

func methodNames(of reflect.Type) []string {
	names := make([]string, of.NumMethod())
	for i := range names {
		names[i] = of.Method(i).Name
	}
	return names
}

func TestRecordCannotEditEntries(t *testing.T) {
	t.Parallel()

	t.Run("REC-013 a Log appends, verifies and exports, and nothing else", func(t *testing.T) {
		t.Parallel()
		assert.ElementsMatch(t, []string{"Append", "Export", "Verify"}, methodNames(reflect.TypeFor[*record.Log]()))
	})

	t.Run("REC-013 no store method updates or deletes an entry", func(t *testing.T) {
		t.Parallel()
		for _, name := range methodNames(reflect.TypeFor[*store.Queries]()) {
			edits := strings.HasPrefix(name, "Update") || strings.HasPrefix(name, "Delete") ||
				strings.HasPrefix(name, "Set") || strings.HasPrefix(name, "Edit")
			entry := strings.Contains(name, "RecordEntr") || strings.HasSuffix(name, "AuditEvent") ||
				strings.HasSuffix(name, "AuditEvents") || strings.Contains(name, "AuditEventsBefore")
			assert.False(t, edits && entry, "store method %s edits Record entries", name)
		}
	})
}
