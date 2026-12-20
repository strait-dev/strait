package rest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// auditActionReferenceAllowlist lists AuditAction* constants that are NOT
// referenced from internal/rest/ nor from the known non-api emitters
// (internal/store/audit_events.go for audit.retention_trimmed,
// internal/store/audit_key_rotation.go for audit.key_rotated, and
// internal/scheduler/audit_reaper.go for audit.deadletter_aged). Every
// entry in this map needs a reason: the default stance is "a defined
// audit action const must be emitted by at least one call site".
var auditActionReferenceAllowlist = map[string]string{
	// Worker connected/disconnected are emitted from internal/workers, which
	// this test does not scan.
	"AuditActionWorkerConnected":     "emitted from internal/workers (outside scanned audit emitter set)",
	"AuditActionWorkerDisconnected":  "emitted from internal/workers (outside scanned audit emitter set)",
	"AuditActionDeadletterAged":      "emitted from internal/store/audit_deadletter.go (outside scanned audit emitter set)",
	"AuditActionCleanupFailed":       "emitted from internal/store/workflow_cleanup.go (outside scanned audit emitter set)",
	"AuditActionLogDrainRunsDropped": "emitted from internal/store/log_drain_cursors.go (outside scanned audit emitter set)",
	"AuditActionLogDrainStopped":     "emitted from internal/store/log_drain_cursors.go (outside scanned audit emitter set)",

	// Entries written before the route of these changes joined another one keep their name.
	"AuditActionProjectBudgetUpdated":      "a project budget is a cost budget now",
	"AuditActionRoleSystemSeeded":          "a project is created with its built-in roles",
	"AuditActionRetentionUpdated":          "retention is one of the project settings",
	"AuditActionRunRestarted":              "a live run is paused and resumed, or replayed",
	"AuditActionPipelineStepRetried":       "a replay from a step is AuditActionPipelineRunSubtreeReplayed",
	"AuditActionRunBulkReplayedDeadletter": "a bulk replay takes dead letters too and is AuditActionRunBulkReplayed",
	"AuditActionWebhookDeliveryRetried":    "a delivery is replayed, which AuditActionWebhookDeliveryReplayed records",

	// The following actions are defined for future use in billing/scheduler
	// hooks and are not yet wired to call sites.
}

// TestEveryAuditActionConstHasCallSite_REC011 walks the full set of files that are
// allowed to emit audit events and asserts that every AuditAction* constant
// defined in internal/domain/audit_actions.go is referenced by at least one
// of them. This guards against "phantom" constants: entries that live in
// the taxonomy and schema but are never emitted in practice.
//
// Scanned files (non-test):
//   - apps/strait/internal/rest/*.go (all handlers)
//   - apps/strait/internal/store/audit_events.go
//   - apps/strait/internal/store/audit_record_retention.go (retention tombstone)
//   - apps/strait/internal/store/audit_key_rotation.go (key rotation anchor)
//   - apps/strait/internal/scheduler/audit_reaper.go (DLQ retention reaper)
//
// A constant that is emitted only from a file outside that set must be added
// to auditActionReferenceAllowlist with a documented reason.
func TestEveryAuditActionConstHasCallSite_REC011(t *testing.T) {
	t.Parallel()

	apiDir, err := filepath.Abs(".")
	require.NoError(t, err)

	// apiDir = .../apps/strait/internal/rest; walk up to apps/strait.
	straitRoot := filepath.Clean(filepath.Join(apiDir, "..", ".."))

	defined := collectAuditActionConsts(t, filepath.Join(straitRoot, "internal", "domain", "audit_actions.go"))
	require.NotEmpty(t, defined)

	scanFiles := []string{
		filepath.Join(straitRoot, "internal", "store", "audit_events.go"),
		filepath.Join(straitRoot, "internal", "store", "audit_record_retention.go"),
		filepath.Join(straitRoot, "internal", "store", "audit_key_rotation.go"),
		filepath.Join(straitRoot, "internal", "store", "audit_record_purge.go"),
		filepath.Join(straitRoot, "internal", "store", "project_delete_alerts.go"),
		filepath.Join(straitRoot, "internal", "scheduler", "audit_reaper.go"),
	}
	// Add every non-test .go in internal/rest.
	apiEntries, err := os.ReadDir(apiDir)
	require.NoError(t, err)

	for _, e := range apiEntries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		scanFiles = append(scanFiles, filepath.Join(apiDir, name))
	}

	referenced := map[string]struct{}{}
	fset := token.NewFileSet()
	for _, path := range scanFiles {
		if _, err := os.Stat(path); err != nil {
			require.Failf(t, "test failure",

				"stat %s: %v", path, err)
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)

		ast.Inspect(file, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			if ident.Name != "domain" {
				return true
			}
			name := sel.Sel.Name
			if strings.HasPrefix(name, "AuditAction") {
				referenced[name] = struct{}{}
			}
			return true
		})
	}

	var missing []string
	for c := range defined {
		if _, ok := referenced[c]; ok {
			continue
		}
		if _, allowed := auditActionReferenceAllowlist[c]; allowed {
			continue
		}
		missing = append(missing, c)
	}

	if len(missing) == 0 {
		return
	}
	sort.Strings(missing)

	var b strings.Builder
	b.WriteString("the following AuditAction* constants are defined in internal/domain/audit_actions.go ")
	b.WriteString("but never referenced from any of the scanned emitter files:\n\n")
	for _, name := range missing {
		b.WriteString("  - ")
		b.WriteString(name)
		b.WriteString("\n")
	}
	b.WriteString("\neither add an emitAuditEventAsync/record.Append call using the const, ")
	b.WriteString("or (if the action is emitted from a file outside the scanned set) add it ")
	b.WriteString("to auditActionReferenceAllowlist with a documented reason.\n")
	require.Fail(t,

		b.String())
}

// collectAuditActionConsts parses audit_actions.go and returns the set of
// const names matching AuditAction*.
func collectAuditActionConsts(t *testing.T, path string) map[string]struct{} {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
	require.NoError(t, err)

	out := map[string]struct{}{}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for _, nameIdent := range vs.Names {
				if strings.HasPrefix(nameIdent.Name, "AuditAction") {
					out[nameIdent.Name] = struct{}{}
				}
			}
		}
	}
	return out
}
