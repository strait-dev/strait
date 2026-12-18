package migrationlint

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLintMissedForms proves that a statement that blocks or breaks a live database is a finding
// in every spelling Postgres accepts.
func TestLintMissedForms(t *testing.T) {
	t.Parallel()

	for name, sql := range map[string]string{
		"a unique constraint builds its index under ACCESS EXCLUSIVE": "ALTER TABLE runs ADD CONSTRAINT runs_key UNIQUE (project_id, queue_name);",
		"a primary key builds its index under ACCESS EXCLUSIVE":       "ALTER TABLE runs ADD PRIMARY KEY (id);",
		"an exclusion constraint":                                     "ALTER TABLE timers ADD CONSTRAINT one EXCLUDE USING gist (project_id WITH =);",
		"a dropped column without the word COLUMN":                    "ALTER TABLE runs DROP queue_name;",
		"a renamed column without the word COLUMN":                    "ALTER TABLE runs RENAME queue_name TO queue;",
		"a lock without the word TABLE":                               "LOCK runs IN ACCESS EXCLUSIVE MODE;",
		"a second table in DROP TABLE":                                "CREATE TABLE scratch (id uuid);\nDROP TABLE scratch, runs;",
		"an index on a table a comment says is new":                   "-- CREATE TABLE runs is in 000004.\nCREATE INDEX i ON runs (project_id);",
		"an index on a table with its schema":                         "CREATE TABLE public.scratch (id uuid);\nCREATE INDEX i ON public.runs (project_id);",
		"a constraint validated in the same migration":                "ALTER TABLE jobs ADD CONSTRAINT c CHECK (name <> '') NOT VALID;\nALTER TABLE jobs VALIDATE CONSTRAINT c;",
		"a new NOT NULL column without a default":                     "ALTER TABLE runs ADD COLUMN region text NOT NULL;",
		"a reindex with options":                                      "REINDEX (VERBOSE) TABLE runs;",
		"a truncated table":                                           "TRUNCATE runs;",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			for file, body := range map[string]string{
				v2BaselineMarker: "SELECT 1;", "000001_extensions_pgque.down.sql": "SELECT 1;",
				"000200_x.up.sql": sql, "000200_x.down.sql": "SELECT 1;",
			} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, file), []byte(body), 0o600))
			}
			found, err := LintDir(dir)
			require.NoError(t, err)
			assert.NotEmpty(t, found, sql)
		})
	}
}

// TestTOOL293_FormsThatAreSafe proves that the safe forms beside the refused ones stay allowed.
func TestTOOL293_FormsThatAreSafe(t *testing.T) {
	t.Parallel()

	for name, sql := range map[string]string{
		"a constraint on an index that is built":   "ALTER TABLE jobs ADD CONSTRAINT k UNIQUE USING INDEX jobs_key;",
		"a dropped constraint":                     "ALTER TABLE jobs DROP CONSTRAINT IF EXISTS c;",
		"a renamed constraint":                     "ALTER TABLE jobs RENAME CONSTRAINT a TO b;",
		"a constraint added by an older migration": "ALTER TABLE jobs VALIDATE CONSTRAINT c;",
		"another constraint is validated":          "ALTER TABLE jobs ADD CONSTRAINT c CHECK (name <> '') NOT VALID;\nALTER TABLE jobs VALIDATE CONSTRAINT d;",
		"a nullable column with a check":           "ALTER TABLE jobs ADD COLUMN a text CHECK (a IS NOT NULL OR name <> '');",
		"a column with a constant default":         "ALTER TABLE jobs ADD COLUMN a integer DEFAULT 0;",
		"a table of the same file":                 "CREATE TABLE \"scratch\" (id uuid);\nALTER TABLE public.scratch ADD PRIMARY KEY (id);\nALTER TABLE scratch ADD COLUMN a text NOT NULL;\nCREATE INDEX i ON public.scratch (id);\nTRUNCATE scratch;\nDROP TABLE scratch;",
		"a trigger on truncate":                    "CREATE TRIGGER keep BEFORE TRUNCATE ON jobs FOR EACH STATEMENT EXECUTE FUNCTION refuse();",
		"a row lock and an advisory lock":          "DO $$ BEGIN PERFORM pg_advisory_xact_lock(1); PERFORM 1 FROM jobs FOR UPDATE; END $$;",
		"a reindex that does not lock":             "REINDEX (VERBOSE, CONCURRENTLY) TABLE jobs;",
		"an action in a comment":                   "/* LOCK runs; TRUNCATE runs; */\nSELECT 1;",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			content := []byte(sql)
			assert.Empty(t, append(LintFile("000200_x.up.sql", content), lintV2File("000200_x.up.sql", content, nil)...))
		})
	}
}

// TestTOOL293_OtherSpellings covers the same statements inside a DO block, in quotes and in lists.
func TestTOOL293_OtherSpellings(t *testing.T) {
	t.Parallel()

	for sql, rule := range map[string]Rule{
		"DO $$ BEGIN LOCK runs; END $$;":                                    RuleLockTable,
		"DO $$ BEGIN TRUNCATE ONLY runs; END $$;":                           RuleTruncate,
		"CREATE TABLE a (id uuid);\nTRUNCATE TABLE a, \"public\".\"runs\";": RuleTruncate,
		"ALTER TABLE runs DROP IF EXISTS queue_name;":                       RuleDropColumn,
		"ALTER TABLE runs ADD COLUMN a uuid UNIQUE;":                        RuleConstraintIndex,
		"ALTER TABLE runs ADD region text NOT NULL;":                        RuleAddColumnNotNull,
		"VACUUM (FULL, VERBOSE) runs;":                                      RuleVacuumFull,
		"REINDEX SYSTEM strait;":                                            RuleReindexNonConcurrent,
		"DROP TABLE IF EXISTS runs CASCADE;":                                RuleDropTable,
		"ALTER TABLE public.jobs ADD CONSTRAINT \"c\" CHECK (name <> '') NOT VALID, ADD CONSTRAINT d CHECK (name <> 'x') NOT VALID;\nALTER TABLE jobs VALIDATE CONSTRAINT c;": RuleValidateInSameFile,
	} {
		content := []byte(sql)
		found := append(LintFile("000200_x.up.sql", content), lintV2File("000200_x.up.sql", content, nil)...)
		assertHasRule(t, found, rule)
	}
}

// TestTOOL294_ShippedFindings holds the list of old files to the migrations that shipped, and proves
// that an entry silences its own rule only.
func TestTOOL294_ShippedFindings(t *testing.T) {
	t.Parallel()

	shipped := map[Rule][]string{
		RuleConstraintIndex:    {"000058_usage_daily_shards.up.sql"},
		RuleValidateInSameFile: {"000067_gateway_limits.up.sql", "000103_job_scoped_references.up.sql"},
	}
	require.Len(t, shippedFindings, len(shipped))
	for rule, files := range shipped {
		require.Len(t, shippedFindings[rule], len(files))
		for _, file := range files {
			assert.NotEmpty(t, shippedFindings[rule][file], "%s has no reason", file)
			content, err := os.ReadFile(filepath.Join("..", "..", "migrations", file))
			require.NoError(t, err)
			assertHasRule(t, lintV2File("000200_copy.up.sql", content, nil), rule)
			assertNoRule(t, lintV2File(file, content, nil), rule)
			assertHasRule(t, lintV2File(file, []byte("DROP TABLE runs;"), nil), RuleDropTable)
		}
	}
}
