package migrationlint

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var v2Tenants = map[string]bool{"jobs": true, "runs": true, "api_keys": true}

func v2Rules(sql string) []Rule {
	var out []Rule //nolint:prealloc // a clean file must give nil, the zero value of ruleCase.want
	for _, v := range lintV2File("000900_x.up.sql", []byte(sql), v2Tenants) {
		out = append(out, v.Rule)
	}
	return out
}

type ruleCase struct {
	name string
	sql  string
	want []Rule
}

func runRuleCases(t *testing.T, id string, cases []ruleCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(id+" "+tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, v2Rules(tc.sql), tc.sql)
		})
	}
}

func TestV2LockingRules(t *testing.T) {
	t.Parallel()
	runRuleCases(t, "TOOL-018", []ruleCase{
		{
			name: "a validated foreign key",
			sql:  `ALTER TABLE jobs ADD CONSTRAINT jobs_group_fk FOREIGN KEY (group_id) REFERENCES job_groups (id);`,
			want: []Rule{RuleForeignKeyValidated},
		},
		{
			name: "a foreign key added NOT VALID",
			sql:  `ALTER TABLE jobs ADD CONSTRAINT jobs_group_fk FOREIGN KEY (group_id) REFERENCES job_groups (id) NOT VALID;`,
		},
		{
			name: "a column that carries a reference",
			sql:  `ALTER TABLE public.jobs ADD COLUMN group_id uuid REFERENCES job_groups (id);`,
			want: []Rule{RuleForeignKeyValidated},
		},
		{
			name: "a validated check",
			sql:  `ALTER TABLE jobs ADD CONSTRAINT jobs_priority CHECK (priority IN (1, 2, 3));`,
			want: []Rule{RuleCheckValidated},
		},
		{
			name: "a check added NOT VALID, then validated",
			sql:  `ALTER TABLE jobs ADD CHECK (priority > 0) NOT VALID; ALTER TABLE jobs VALIDATE CONSTRAINT jobs_priority_check;`,
		},
		{
			name: "one unsafe action among several",
			sql:  `ALTER TABLE jobs ADD COLUMN note text DEFAULT 'a, b', ADD CHECK (note <> '');`,
			want: []Rule{RuleCheckValidated},
		},
		{
			name: "a column type change",
			sql:  `ALTER TABLE jobs ALTER COLUMN priority TYPE bigint;`,
			want: []Rule{RuleAlterColumnType},
		},
		{
			name: "a column type change in its long form",
			sql:  `ALTER TABLE jobs ALTER priority SET DATA TYPE bigint USING priority::bigint;`,
			want: []Rule{RuleAlterColumnType},
		},
		{
			name: "a column default is not a type change",
			sql:  `ALTER TABLE jobs ALTER COLUMN priority SET DEFAULT 1;`,
		},
		{
			name: "an enum value beside another statement",
			sql:  "ALTER TYPE mood ADD VALUE 'fine';\nUPDATE jobs SET mood = 'fine';",
			want: []Rule{RuleEnumAddValue},
		},
		{
			name: "an enum value alone in its file",
			sql:  "-- one statement only\nALTER TYPE mood ADD VALUE IF NOT EXISTS 'fine';",
		},
		{
			name: "dropping a table",
			sql:  `DROP TABLE IF EXISTS job_notes;`,
			want: []Rule{RuleDropTable},
		},
		{
			name: "dropping a table the file created",
			sql:  `CREATE TEMP TABLE staging (id uuid); DROP TABLE staging;`,
		},
		{
			name: "a reviewed drop",
			sql:  "-- safety-ok: unread since the last release\nDROP TABLE job_notes;",
		},
		{
			name: "a volatile default",
			sql:  `ALTER TABLE jobs ADD COLUMN public_id uuid DEFAULT gen_random_uuid();`,
			want: []Rule{RuleAddColumnVolatileDefault},
		},
		{
			name: "a serial column",
			sql:  `ALTER TABLE jobs ADD COLUMN seq bigserial;`,
			want: []Rule{RuleAddColumnVolatileDefault},
		},
		{
			name: "a stable default",
			sql:  `ALTER TABLE jobs ADD COLUMN seen_at timestamptz DEFAULT now();`,
		},
		{
			name: "a table created in the same file takes any constraint",
			sql:  `CREATE TABLE notes (id uuid); ALTER TABLE notes ADD CHECK (id IS NOT NULL), ADD FOREIGN KEY (id) REFERENCES jobs (id);`,
		},
		{
			name: "a statement inside a DO block",
			sql:  `DO $$ BEGIN ALTER TABLE jobs ALTER COLUMN priority TYPE bigint; END $$;`,
			want: []Rule{RuleAlterColumnType},
		},
	})

	t.Run("TOOL-018 each message says the safe form", func(t *testing.T) {
		safe := map[Rule]string{
			RuleForeignKeyValidated:      "NOT VALID",
			RuleCheckValidated:           "NOT VALID",
			RuleAlterColumnType:          "add a new column",
			RuleEnumAddValue:             "its own migration",
			RuleDropTable:                "later migration",
			RuleAddColumnVolatileDefault: "backfill in batches",
		}
		sql := `ALTER TABLE jobs ADD FOREIGN KEY (a) REFERENCES b (id), ADD CHECK (a > 0), ALTER COLUMN a TYPE text, ADD COLUMN c uuid DEFAULT uuidv7();
ALTER TYPE mood ADD VALUE 'fine';
DROP TABLE job_notes;`
		got := map[Rule]string{}
		for _, v := range lintV2File("000900_x.up.sql", []byte(sql), v2Tenants) {
			got[v.Rule] = v.Message
		}
		require.Len(t, got, len(safe))
		for rule, fragment := range safe {
			assert.Contains(t, got[rule], fragment, rule)
		}
	})
}

func TestV2PgQueRule(t *testing.T) {
	t.Parallel()
	pgque := []Rule{RulePgQueSchema}
	runRuleCases(t, "TOOL-019", []ruleCase{
		{name: "altering a pgque table", sql: `ALTER TABLE pgque.tick ADD COLUMN note text;`, want: pgque},
		{name: "dropping a pgque table", sql: `DROP TABLE pgque.subscription; -- gone`, want: []Rule{RulePgQueSchema, RuleDropTable}},
		{name: "dropping the schema", sql: `DROP SCHEMA IF EXISTS pgque CASCADE;`, want: pgque},
		{name: "replacing a pgque function", sql: `CREATE OR REPLACE FUNCTION pgque.ticker() RETURNS void AS $$ BEGIN END $$ LANGUAGE plpgsql;`, want: pgque},
		{name: "indexing a pgque table", sql: `CREATE INDEX CONCURRENTLY tick_idx ON pgque.tick (tick_id);`, want: pgque},
		{name: "truncating a pgque table", sql: `TRUNCATE pgque.event_1;`, want: pgque},
		{name: "calling a pgque function", sql: `SELECT pgque.create_queue('runs_ready');`},
	})
}

func TestV2HotTableSettingsRule(t *testing.T) {
	t.Parallel()
	hot := []Rule{RuleHotTableSettings}
	runRuleCases(t, "TOOL-020", []ruleCase{
		{name: "resetting autovacuum on a hot table", sql: `ALTER TABLE runs RESET (autovacuum_vacuum_scale_factor);`, want: hot},
		{name: "resetting the fill factor", sql: `ALTER TABLE IF EXISTS public.run_slots RESET (fillfactor);`, want: hot},
		{name: "turning autovacuum off", sql: `ALTER TABLE run_attempts SET (autovacuum_enabled = false);`, want: hot},
		{name: "tuning a hot table further", sql: `ALTER TABLE runs SET (autovacuum_vacuum_scale_factor = 0.01, fillfactor = 80);`},
		{name: "resetting a table that is not hot", sql: `ALTER TABLE job_groups RESET (autovacuum_vacuum_scale_factor);`},
	})
}

func TestV2BigTableForeignKeyRule(t *testing.T) {
	t.Parallel()
	big := []Rule{RuleBigTableForeignKey}
	runRuleCases(t, "TOOL-021", []ruleCase{
		{name: "a NOT VALID key on runs", sql: `ALTER TABLE runs ADD FOREIGN KEY (job_id) REFERENCES jobs (id) NOT VALID;`, want: big},
		{name: "a validated key on run_events", sql: `ALTER TABLE run_events ADD CONSTRAINT f FOREIGN KEY (run_id) REFERENCES runs (id);`, want: []Rule{RuleBigTableForeignKey, RuleForeignKeyValidated}},
		{name: "a key declared with the outbox", sql: `CREATE TABLE event_outbox (seq bigint, project_id uuid REFERENCES projects (id));`, want: big},
		{name: "a key on a small table", sql: `CREATE TABLE job_notes (job_id uuid REFERENCES jobs (id));`},
	})
}

func TestV2TenantIndexRule(t *testing.T) {
	t.Parallel()
	tenant := []Rule{RuleTenantIndex}
	runRuleCases(t, "TOOL-022", []ruleCase{
		{name: "project_id missing", sql: `CREATE INDEX CONCURRENTLY idx ON jobs (slug);`, want: tenant},
		{name: "project_id second", sql: `CREATE UNIQUE INDEX CONCURRENTLY idx ON public.jobs USING btree (slug, project_id);`, want: tenant},
		{name: "an expression first", sql: `CREATE INDEX CONCURRENTLY idx ON jobs ((lower(slug)), project_id);`, want: tenant},
		{name: "project_id first", sql: `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx ON jobs (project_id, environment_id, slug);`},
		{name: "a lookup by secret hash", sql: "-- tenant-index: secret-hash\nCREATE UNIQUE INDEX CONCURRENTLY idx ON api_keys (key_hash);"},
		{name: "a queue scan", sql: "-- tenant-index: queue-scan\nCREATE INDEX CONCURRENTLY idx ON runs (state, scheduled_at);"},
		{name: "any other mark", sql: "-- tenant-index: fast\nCREATE INDEX CONCURRENTLY idx ON runs (state);", want: tenant},
		{name: "a table with no tenant", sql: `CREATE INDEX CONCURRENTLY idx ON organizations (slug);`},
	})

	t.Run("TOOL-022 the history says which tables are tenant tables", func(t *testing.T) {
		got := tenantTables(map[string][]byte{
			"a.up.sql": []byte(`CREATE TABLE public.jobs (id uuid, project_id uuid NOT NULL);
CREATE TABLE organizations (id uuid, name text);
CREATE TABLE run_events (project_id uuid, id uuid) PARTITION BY RANGE (id);
CREATE TABLE run_events_default PARTITION OF run_events DEFAULT;
CREATE TABLE notes (id uuid);`),
			"b.up.sql": []byte(`ALTER TABLE notes ADD COLUMN project_id uuid;`),
		})
		assert.Equal(t, map[string]bool{"jobs": true, "run_events": true, "run_events_default": true, "notes": true}, got)
	})
}

// writeHistory writes a migration folder from name and SQL pairs.
func writeHistory(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, sql := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(sql), 0o600))
	}
	return dir
}

func TestV2RulesStartAfterTheBaseline(t *testing.T) {
	t.Parallel()
	next := fmt.Sprintf("%06d_drop.up.sql", BaselineCutoff+1)
	nextDown := fmt.Sprintf("%06d_drop.down.sql", BaselineCutoff+1)
	history := map[string]string{
		v2BaselineMarker:                   "CREATE TABLE jobs (id uuid, project_id uuid, slug text);\nDROP TABLE leftovers;",
		"000001_extensions_pgque.down.sql": "SELECT 1;",
		next:                               "DROP TABLE leftovers;\nCREATE INDEX CONCURRENTLY idx ON jobs (slug);",
		nextDown:                           "SELECT 1;",
	}

	t.Run("TOOL-018 files after the baseline are checked, with the tables the baseline created", func(t *testing.T) {
		t.Parallel()
		var out bytes.Buffer
		code := Run(&out, writeHistory(t, history), BaselineCutoff)
		assert.Equal(t, ExitFindings, code)
		assert.Contains(t, out.String(), next+":1 [drop-table]")
		assert.Contains(t, out.String(), next+":2 [tenant-index]")
		assert.NotContains(t, out.String(), v2BaselineMarker)
	})

	t.Run("TOOL-018 a folder without the v2 baseline is left to the older rules", func(t *testing.T) {
		t.Parallel()
		found, err := LintDir(writeHistory(t, map[string]string{next: "DROP TABLE leftovers;"}))
		require.NoError(t, err)
		assert.Empty(t, found)
	})

	t.Run("TOOL-018 the repository migrations pass the v2 rules", func(t *testing.T) {
		t.Parallel()
		found, err := withV2Rules(filepath.Join("..", "..", "migrations"), nil)
		require.NoError(t, err)
		assert.Empty(t, found)
	})
}

func TestV2BigTableForeignKeyRuleCoversTheBaseline(t *testing.T) {
	t.Parallel()
	lint := func(t *testing.T, baseline string) (int, string) {
		t.Helper()
		var out bytes.Buffer
		code := Run(&out, writeHistory(t, map[string]string{
			v2BaselineMarker:                   baseline,
			"000001_extensions_pgque.down.sql": "SELECT 1;",
		}), BaselineCutoff)
		return code, out.String()
	}

	t.Run("DB-052 a baseline file that gives a big table a foreign key fails", func(t *testing.T) {
		t.Parallel()
		for _, baseline := range []string{
			`CREATE TABLE runs (id uuid, definition_id uuid REFERENCES jobs (id));`,
			"CREATE TABLE enqueue_outbox (id uuid);\nALTER TABLE ONLY enqueue_outbox ADD CONSTRAINT f FOREIGN KEY (id) REFERENCES jobs (id);",
		} {
			code, out := lint(t, baseline)
			assert.Equal(t, ExitFindings, code, baseline)
			assert.Contains(t, out, "[big-table-foreign-key]", baseline)
		}
	})

	t.Run("DB-052 the other rules still start after the baseline", func(t *testing.T) {
		t.Parallel()
		code, out := lint(t, "DROP TABLE leftovers;\nCREATE TABLE jobs (id uuid, project_id uuid);\nCREATE INDEX idx ON jobs (id);")
		assert.Equal(t, ExitClean, code, out)
	})

	t.Run("DB-052 an accepted key carries its reason", func(t *testing.T) {
		t.Parallel()
		code, out := lint(t, "-- safety-ok: P6 rebuilds this table\nCREATE TABLE webhook_deliveries (run_id uuid REFERENCES runs (id));")
		assert.Equal(t, ExitClean, code, out)
	})
}
