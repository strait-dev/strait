package migrationlint

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// The rules for migrations written on top of the v2 baseline. The big table
// foreign key rule holds for the baseline as well.
const (
	RuleForeignKeyValidated      Rule = "add-foreign-key-without-not-valid"
	RuleCheckValidated           Rule = "add-check-without-not-valid"
	RuleAlterColumnType          Rule = "alter-column-type"
	RuleEnumAddValue             Rule = "alter-type-add-value"
	RuleDropTable                Rule = "drop-table"
	RuleAddColumnVolatileDefault Rule = "add-column-volatile-default"
	RulePgQueSchema              Rule = "pgque-schema"
	RuleHotTableSettings         Rule = "hot-table-settings"
	RuleBigTableForeignKey       Rule = "big-table-foreign-key"
	RuleTenantIndex              Rule = "tenant-index"
)

// v2BaselineMarker is the first file of the v2 baseline. A folder that holds it
// is a v2 history, and every migration numbered above BaselineCutoff follows
// the v2 rules.
const v2BaselineMarker = "000001_extensions_pgque.up.sql"

// hotTables are updated or appended to on every run. Their autovacuum and fill
// factor settings are tuned on purpose.
var hotTables = tableSet(
	"actions", "event_outbox", "outbox", "run_attempts", "run_child_waits", "run_events", "run_slots", "run_timeline_counts", "runs", "timers", "worker_tasks", "workers",
	"webhook_deliveries", "workflow_runs", "workflow_step_runs",
)

// bigTables carry no foreign keys: the application keeps them consistent and
// retention deletes children first.
var bigTables = tableSet(
	"actions", "enqueue_outbox", "enqueue_outbox_history", "event_outbox", "events", "outbox", "pipeline_step_runs", "record_entries",
	"run_attempts", "run_events", "runs", "timers", "webhook_deliveries", "workflow_step_runs", "workflow_steps",
)

func tableSet(names ...string) map[string]bool {
	out := make(map[string]bool, len(names))
	for _, n := range names {
		out[n] = true
	}
	return out
}

// withV2Rules adds the v2 findings of the migration folder dir to found.
func withV2Rules(dir string, found []Violation) ([]Violation, error) {
	if _, err := os.Stat(filepath.Join(dir, v2BaselineMarker)); err != nil {
		if os.IsNotExist(err) {
			return found, nil
		}
		return nil, fmt.Errorf("stat v2 baseline: %w", err)
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	if err != nil {
		return nil, fmt.Errorf("list migrations in %s: %w", dir, err)
	}
	slices.Sort(paths)

	contents := make(map[string][]byte, len(paths))
	for _, path := range paths {
		content, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		contents[path] = content
	}
	tenants := tenantTables(contents)
	for _, path := range paths {
		findings := lintV2File(path, contents[path], tenants)
		if num, ok := migrationNumber(path); ok && num <= BaselineCutoff {
			findings = baselineFindings(findings)
		}
		found = append(found, findings...)
	}
	return found, nil
}

// baselineFindings keeps the findings that hold for the baseline too. The other
// rules are about a statement that runs against a live table, which a file that
// builds the schema from zero never does. A big table without foreign keys is
// about the schema that results.
func baselineFindings(found []Violation) []Violation {
	var out []Violation
	for _, v := range found {
		if v.Rule == RuleBigTableForeignKey {
			v.AnyNumber = true
			out = append(out, v)
		}
	}
	return out
}

const tableName = `((?:"?[A-Za-z_][A-Za-z0-9_]*"?\.)?"?[A-Za-z_][A-Za-z0-9_]*"?)`

var (
	v2CreateTableRE = regexp.MustCompile(`(?i)\bCREATE\s+(?:(?:GLOBAL|LOCAL)\s+)?(?:(?:TEMP|TEMPORARY|UNLOGGED)\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?` + tableName)
	v2AlterTableRE  = regexp.MustCompile(`(?i)\bALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?` + tableName + `\s*(.*)$`)
	v2PartitionRE   = regexp.MustCompile(`(?i)\bPARTITION\s+OF\s+` + tableName)
	projectColumnRE = regexp.MustCompile(`(?i)(?:\(|,|\bADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?)\s*"?project_id"?\s+[A-Za-z]`)

	addForeignKeyRE = regexp.MustCompile(`(?i)^ADD\s+(?:CONSTRAINT\s+\S+\s+)?FOREIGN\s+KEY\b`)
	addCheckRE      = regexp.MustCompile(`(?i)^ADD\s+(?:CONSTRAINT\s+\S+\s+)?CHECK\b`)
	addColumnRE     = regexp.MustCompile(`(?i)^ADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?"?[A-Za-z_][A-Za-z0-9_]*"?\s+[A-Za-z]`)
	addOtherRE      = regexp.MustCompile(`(?i)^ADD\s+(?:CONSTRAINT|FOREIGN|CHECK|UNIQUE|PRIMARY|EXCLUDE)\b`)
	columnTypeRE    = regexp.MustCompile(`(?i)^ALTER\s+(?:COLUMN\s+)?\S+\s+(?:SET\s+DATA\s+)?TYPE\b`)
	notValidRE      = regexp.MustCompile(`(?i)\bNOT\s+VALID\b`)
	referencesRE    = regexp.MustCompile(`(?i)\bREFERENCES\b`)
	volatileRE      = regexp.MustCompile(`(?i)\bDEFAULT\b.*\b(?:random|gen_random_uuid|uuidv4|uuidv7|uuid_generate_v[0-9a-z]+|clock_timestamp|timeofday|nextval|gen_random_bytes)\s*\(`)
	rewritingTypeRE = regexp.MustCompile(`(?i)\b(?:small|big)?serial[248]?\b|\bGENERATED\s+(?:ALWAYS|BY\s+DEFAULT)\s+AS\b`)

	enumAddValueRE = regexp.MustCompile(`(?i)\bALTER\s+TYPE\b.*\bADD\s+VALUE\b`)
	dropTableRE    = regexp.MustCompile(`(?i)\bDROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?` + tableName)
	// pgqueRE matches a statement that changes an object of the pgque schema.
	// Calling a pgque function is not a change.
	pgqueRE = regexp.MustCompile(`(?i)\b(?:` +
		`(?:ALTER|DROP)\s+(?:TABLE|SEQUENCE|FUNCTION|PROCEDURE|TYPE|VIEW|INDEX|TRIGGER|SCHEMA)\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?"?pgque"?\b` +
		`|(?:ALTER|DROP)\s+TRIGGER\s+(?:IF\s+EXISTS\s+)?\S+\s+ON\s+"?pgque"?\.` +
		`|CREATE\s+(?:OR\s+REPLACE\s+)?(?:UNLOGGED\s+)?(?:TABLE|SEQUENCE|FUNCTION|PROCEDURE|TYPE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?"?pgque"?\.` +
		`|CREATE\s+(?:UNIQUE\s+)?(?:INDEX|TRIGGER)\b.*\bON\s+(?:ONLY\s+)?"?pgque"?\.` +
		`|TRUNCATE\s+(?:TABLE\s+)?(?:ONLY\s+)?"?pgque"?\.)`)
	resetSettingsRE   = regexp.MustCompile(`(?i)^RESET\s*\([^)]*(?:autovacuum|fillfactor)`)
	disableVacuumRE   = regexp.MustCompile(`(?i)^SET\s*\([^)]*autovacuum_enabled\s*=\s*'?(?:false|off|0|no)\b`)
	createIndexRE     = regexp.MustCompile(`(?i)\bCREATE\s+(?:UNIQUE\s+)?INDEX\b.*?\bON\s+(?:ONLY\s+)?` + tableName + `\s*(?:USING\s+\w+\s*)?\(\s*(\(|"?[A-Za-z_][A-Za-z0-9_]*"?)`)
	tenantIndexMarkRE = regexp.MustCompile(`(?im)--\s*tenant-index:\s*(?:secret-hash|queue-scan)\b`)
	blockCommentRE    = regexp.MustCompile(`(?s)/\*.*?\*/`)
)

// bareName drops quotes and the public schema from a table name.
func bareName(name string) string {
	name = strings.ToLower(strings.ReplaceAll(name, `"`, ""))
	return strings.TrimPrefix(name, "public.")
}

// tenantTables returns the tables of the history that have a project_id column,
// and the partitions of those tables.
func tenantTables(contents map[string][]byte) map[string]bool {
	out := map[string]bool{}
	partitions := map[string]string{}
	for _, content := range contents {
		for _, stmt := range splitStatements(content) {
			text := v2Normalize(stmt.text)
			table := statementTable(text, partitions)
			if table != "" && projectColumnRE.MatchString(text) {
				out[table] = true
			}
		}
	}
	for partition, parent := range partitions {
		if out[parent] {
			out[partition] = true
		}
	}
	return out
}

// statementTable returns the table a statement creates or alters, and records
// the parent of a partition it creates.
func statementTable(text string, partitions map[string]string) string {
	if m := v2CreateTableRE.FindStringSubmatch(text); m != nil {
		table := bareName(m[1])
		if parent := v2PartitionRE.FindStringSubmatch(text); parent != nil {
			partitions[table] = bareName(parent[1])
		}
		return table
	}
	if m := v2AlterTableRE.FindStringSubmatch(text); m != nil {
		return bareName(m[1])
	}
	return ""
}

func v2Normalize(stmt string) string {
	return normalize(stripCommentsMultiLine(blockCommentRE.ReplaceAllString(stmt, " ")))
}

type v2Finding struct {
	rule    Rule
	message string
}

// lintV2File applies the v2 rules to one up migration. tenants names the tables
// that carry project_id. A statement annotated "safety-ok: reason" is skipped,
// as for the other rules.
func lintV2File(file string, content []byte, tenants map[string]bool) []Violation {
	statements := splitStatements(content)
	created, meaningful := fileShape(statements)

	var out []Violation
	for _, stmt := range statements {
		if isSafetyAllowlisted(stmt.text) {
			continue
		}
		text := v2Normalize(stmt.text)
		if text == "" {
			continue
		}
		found := statementFindings(text, created, tenants, tenantIndexMarkRE.MatchString(stmt.text))
		if meaningful > 1 && enumAddValueRE.MatchString(text) {
			found = append(found, v2Finding{RuleEnumAddValue, "ALTER TYPE ... ADD VALUE shares its transaction with the other statements of the file; put it alone in its own migration"})
		}
		if len(found) == 0 {
			continue
		}
		line := findStatementLine(nil, skipSpace(content, stmt.offset), content)
		for _, f := range found {
			out = append(out, Violation{File: file, Line: line, Rule: f.rule, Message: f.message, Snippet: truncate(text, snippetLength)})
		}
	}
	return out
}

// fileShape returns the tables a migration creates and how many of its
// statements hold SQL.
func fileShape(statements []statement) (created map[string]bool, meaningful int) {
	created = map[string]bool{}
	for _, stmt := range statements {
		text := v2Normalize(stmt.text)
		if text != "" {
			meaningful++
		}
		for _, m := range v2CreateTableRE.FindAllStringSubmatch(text, -1) {
			created[bareName(m[1])] = true
		}
	}
	return created, meaningful
}

type v2Findings []v2Finding

func (f *v2Findings) addf(rule Rule, format string, args ...any) {
	*f = append(*f, v2Finding{rule, fmt.Sprintf(format, args...)}) //nolint:nilaway // every caller passes the address of a local slice variable
}

func statementFindings(text string, created, tenants map[string]bool, indexMarked bool) []v2Finding {
	alters := alterFindings(text, created)
	out := make(v2Findings, 0, len(alters))

	if pgqueRE.MatchString(text) {
		out.addf(RulePgQueSchema, "PgQue is a vendored snapshot; change the pgque schema through its update step, not in a migration")
	}
	for _, m := range dropTableRE.FindAllStringSubmatch(text, -1) {
		if table := bareName(m[1]); !created[table] {
			out.addf(RuleDropTable, "DROP TABLE breaks processes that still read %s; stop using it in one release, then drop it in a later migration marked `-- safety-ok: reason`", table)
		}
	}
	if m := createIndexRE.FindStringSubmatch(text); m != nil {
		table := bareName(m[1])
		if tenants[table] && bareName(m[2]) != "project_id" && !indexMarked {
			out.addf(RuleTenantIndex, "an index on the tenant table %s starts with project_id; mark a lookup by secret hash or a queue scan with `-- tenant-index: secret-hash` or `-- tenant-index: queue-scan`", table)
		}
	}
	if m := v2CreateTableRE.FindStringSubmatch(text); m != nil {
		if table := bareName(m[1]); bigTables[table] && referencesRE.MatchString(text) {
			out.addf(RuleBigTableForeignKey, "%s is a big table and carries no foreign keys; check the reference in the application", table)
		}
	}
	return append(out, alters...)
}

// alterFindings checks every ALTER TABLE action of a statement. A DO block holds
// several statements, each of which may alter a table.
func alterFindings(text string, created map[string]bool) []v2Finding {
	var out []v2Finding
	for part := range strings.SplitSeq(text, ";") {
		m := v2AlterTableRE.FindStringSubmatch(strings.TrimSpace(part))
		if m == nil {
			continue
		}
		table := bareName(m[1])
		for _, action := range splitActions(m[2]) {
			out = append(out, actionFindings(table, action, created[table])...)
		}
	}
	return out
}

// actionFindings checks one action of an ALTER TABLE. A table created in the
// same file is empty and unread, so the locking rules do not apply to it.
func actionFindings(table, action string, isNew bool) []v2Finding {
	var out v2Findings
	addColumn := addColumnRE.MatchString(action) && !addOtherRE.MatchString(action)
	foreignKey := addForeignKeyRE.MatchString(action) || (addColumn && referencesRE.MatchString(action))

	if foreignKey && bigTables[table] {
		out.addf(RuleBigTableForeignKey, "%s is a big table and carries no foreign keys; check the reference in the application", table)
	}
	if (resetSettingsRE.MatchString(action) || disableVacuumRE.MatchString(action)) && hotTables[table] {
		out.addf(RuleHotTableSettings, "%s is a hot table with tuned autovacuum and fill factor; keep them, or SET new values", table)
	}
	// A table the file creates has no readers to block and no rows to rewrite.
	if !isNew {
		out = append(out, existingTableFindings(action, addColumn, foreignKey)...)
	}
	return out
}

// existingTableFindings checks an action against a table that already holds rows.
func existingTableFindings(action string, addColumn, foreignKey bool) []v2Finding {
	var out v2Findings
	if foreignKey && !notValidRE.MatchString(action) {
		out.addf(RuleForeignKeyValidated, "a validated foreign key scans the table under a lock; ADD CONSTRAINT ... FOREIGN KEY ... NOT VALID, then VALIDATE CONSTRAINT in a later migration")
	}
	if addCheckRE.MatchString(action) && !notValidRE.MatchString(action) {
		out.addf(RuleCheckValidated, "a validated CHECK scans the table under ACCESS EXCLUSIVE; ADD CONSTRAINT ... CHECK (...) NOT VALID, then VALIDATE CONSTRAINT in a later migration")
	}
	if columnTypeRE.MatchString(action) {
		out.addf(RuleAlterColumnType, "changing a column type rewrites the table; add a new column, backfill it in batches, and switch the code")
	}
	if addColumn && (volatileRE.MatchString(action) || rewritingTypeRE.MatchString(action)) {
		out.addf(RuleAddColumnVolatileDefault, "a volatile default, serial, identity, or generated column rewrites every row; add the column without it, SET DEFAULT afterwards, and backfill in batches")
	}
	return out
}

// splitActions splits the actions of an ALTER TABLE at the commas outside
// parentheses and quotes.
func splitActions(actions string) []string {
	var out []string
	depth, start := 0, 0
	var quote rune
	for i, c := range actions {
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			out = append(out, strings.TrimSpace(actions[start:i]))
			start = i + 1
		}
	}
	return append(out, strings.TrimSpace(actions[start:]))
}
