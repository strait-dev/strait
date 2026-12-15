// Package pipetrace records every move the code makes to a pipeline run and its
// step runs, in the database that makes it, and checks each run against
// specs/pipelinerun with everystate conform.
//
// Triggers write a row for each committed write of runs.state, runs.undo_state,
// the delete of a pipeline run, and each write of pipeline_step_runs.status. A
// row commits with the write it records, so a process killed by SIGKILL leaves
// exactly the moves it committed: a crash test records across the kill without
// doing anything.
package pipetrace

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// install creates the log and its triggers. The log lives in a schema of its
// own: the clean up of the test tables truncates public tables, and TRUNCATE
// fires no row trigger, so a clean up is not a move of the code. The triggers
// run as the owner of the test database, so a write of the application role,
// which has no right on the schema, is logged too.
const install = `
SELECT pg_advisory_xact_lock(hashtext('tracelog.pipeline_moves'));
CREATE SCHEMA IF NOT EXISTS tracelog;
CREATE TABLE IF NOT EXISTS tracelog.pipeline_moves (
    seq      bigserial PRIMARY KEY,
    tx       xid8 NOT NULL DEFAULT pg_current_xact_id(),
    run_id   text NOT NULL,
    step_ref text,
    state    text,
    undo     text,
    version  text,
    created  boolean NOT NULL DEFAULT false
);
ALTER TABLE tracelog.pipeline_moves
    ADD COLUMN IF NOT EXISTS inserted boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS fixture boolean NOT NULL DEFAULT false;
CREATE OR REPLACE FUNCTION tracelog.run_move() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        INSERT INTO tracelog.pipeline_moves (run_id, fixture)
        VALUES (OLD.id::text, coalesce(current_setting('tracelog.fixture', true), '') = 'on');
        RETURN OLD;
    END IF;
    IF TG_OP = 'UPDATE' AND OLD.state IS NOT DISTINCT FROM NEW.state
       AND OLD.undo_state IS NOT DISTINCT FROM NEW.undo_state THEN
        RETURN NEW;
    END IF;
    INSERT INTO tracelog.pipeline_moves (run_id, state, undo, version, created, inserted, fixture)
    VALUES (NEW.id::text, NEW.state, coalesce(NEW.undo_state, 'none'), NEW.pipeline_version_id::text, TG_OP = 'INSERT',
            TG_OP = 'INSERT', coalesce(current_setting('tracelog.fixture', true), '') = 'on');
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION tracelog.step_move() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.status IS NOT DISTINCT FROM NEW.status THEN
        RETURN NEW;
    END IF;
    INSERT INTO tracelog.pipeline_moves (run_id, step_ref, state, inserted, fixture)
    VALUES (NEW.pipeline_run_id::text, NEW.step_ref, NEW.status, TG_OP = 'INSERT',
            coalesce(current_setting('tracelog.fixture', true), '') = 'on');
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER tracelog_pipeline_run_write AFTER INSERT OR UPDATE OF state, undo_state ON runs
    FOR EACH ROW WHEN (NEW.kind = 'pipeline') EXECUTE FUNCTION tracelog.run_move();
CREATE OR REPLACE TRIGGER tracelog_pipeline_run_delete AFTER DELETE ON runs
    FOR EACH ROW WHEN (OLD.kind = 'pipeline') EXECUTE FUNCTION tracelog.run_move();
CREATE OR REPLACE TRIGGER tracelog_pipeline_step_write AFTER INSERT OR UPDATE OF status ON pipeline_step_runs
    FOR EACH ROW EXECUTE FUNCTION tracelog.step_move();
`

// Install creates the log of moves and its triggers in the database of pool. It
// may run again, from several tests at once.
func Install(ctx context.Context, pool *pgxpool.Pool) error {
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, install)
		return err
	})
	if err != nil {
		return fmt.Errorf("install the pipeline move log: %w", err)
	}
	return nil
}

// Mark is the last move logged so far: Check looks at runs created after it.
func Mark(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var seq int64
	if err := pool.QueryRow(ctx, `SELECT coalesce(max(seq), 0) FROM tracelog.pipeline_moves`).Scan(&seq); err != nil {
		return 0, fmt.Errorf("mark the pipeline move log: %w", err)
	}
	return seq, nil
}

// Watch installs the log and checks, when the test ends, every pipeline run the
// test created. The pool must outlive the test's clean up.
func Watch(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	if err := Install(ctx, pool); err != nil {
		t.Fatal(err)
	}
	mark, err := Mark(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { Check(t, pool, mark) })
}

// move is one logged write. A nil state with no step is the delete of the run.
type move struct {
	seq   int64
	tx    string
	step  *string
	state *string
	undo  *string
	// steps is the steps of the version of the run, on the move that created it.
	steps []byte
	// inserted is the insert of the row. fixture is a write a test made with Fixture.
	inserted, fixture bool
}

// Fixture runs sql in a transaction whose writes are the setup of a test and not
// moves of the code: WatchMoves checks the moves after it from the state it
// leaves.
func Fixture(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	ctx := context.Background()
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('tracelog.fixture', 'on', true)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, sql, args...)
		return err
	})
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
}

// Check checks every pipeline run created after mark against specs/pipelinerun.
// A run the test set up with Fixture does not start where the model starts, so
// it is checked against the tables from each setup, as WatchMoves does.
func Check(t *testing.T, pool *pgxpool.Pool, mark int64) {
	t.Helper()
	for _, run := range read(t, pool, mark) {
		if slices.ContainsFunc(run.moves, func(m move) bool { return m.fixture }) {
			CheckMoves(t, run.id, run.moves)
			continue
		}
		CheckRun(t, run.id, run.moves)
	}
}

// loggedRun is the logged moves of one pipeline run, in the order they were made.
type loggedRun struct {
	id    string
	moves []move
}

// read reads the moves of every pipeline run created after mark.
func read(t *testing.T, pool *pgxpool.Pool, mark int64) []loggedRun {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT m.run_id, m.seq, m.tx::text, m.step_ref, m.state, m.undo, m.inserted, m.fixture,
		       CASE WHEN m.created THEN coalesce(
		           (SELECT v.definition -> 'steps' FROM pipeline_versions v WHERE v.version_id = m.version), '[]') END
		FROM tracelog.pipeline_moves m
		WHERE m.run_id IN (SELECT run_id FROM tracelog.pipeline_moves WHERE seq > $1 AND created)
		ORDER BY m.run_id, m.seq`, mark)
	if err != nil {
		t.Errorf("read the pipeline move log: %v", err)
		return nil
	}
	defer rows.Close()
	var runs []loggedRun
	for rows.Next() {
		var id string
		var m move
		if err := rows.Scan(&id, &m.seq, &m.tx, &m.step, &m.state, &m.undo, &m.inserted, &m.fixture, &m.steps); err != nil {
			t.Errorf("read the pipeline move log: %v", err)
			return nil
		}
		if len(runs) == 0 || runs[len(runs)-1].id != id {
			runs = append(runs, loggedRun{id: id})
		}
		runs[len(runs)-1].moves = append(runs[len(runs)-1].moves, m)
	}
	if err := rows.Err(); err != nil {
		t.Errorf("read the pipeline move log: %v", err)
		return nil
	}
	return runs
}
