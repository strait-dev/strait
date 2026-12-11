//go:build crash

package crash

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// DescribeDatabase reports what could keep one engine process from taking
// over another's runs: the statements and transactions open on the stack's
// database, the advisory and ungranted locks, and the state and heartbeat age
// of runIDs. A failed query is part of the text, so the report is always
// readable from a failure message.
func (s *Stack) DescribeDatabase(ctx context.Context, runIDs ...string) string {
	var b strings.Builder
	section := func(title, query string, args ...any) {
		fmt.Fprintf(&b, "%s:\n", title)
		rows, err := s.DB.Query(ctx, query, args...)
		if err != nil {
			fmt.Fprintf(&b, "  query failed: %v\n", err)
			return
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			vals, err := rows.Values()
			if err != nil {
				fmt.Fprintf(&b, "  scan failed: %v\n", err)
				return
			}
			fmt.Fprintf(&b, "  %v\n", vals)
			n++
		}
		if err := rows.Err(); err != nil {
			fmt.Fprintf(&b, "  read failed: %v\n", err)
		}
		if n == 0 {
			b.WriteString("  none\n")
		}
	}
	section("open statements and transactions (pid, state, wait, transaction age, query)", `
		SELECT pid, state, COALESCE(wait_event_type || '/' || wait_event, '-'),
		       COALESCE(to_char(now() - xact_start, 'SS.MS'), '-'), left(query, 90)
		FROM pg_stat_activity
		WHERE datname = current_database() AND pid <> pg_backend_pid()
		  AND (state <> 'idle' OR xact_start IS NOT NULL)
		ORDER BY xact_start NULLS LAST`)
	section("advisory and ungranted locks (type, mode, granted, pid, class, object)", `
		SELECT l.locktype, l.mode, l.granted, l.pid, l.classid, l.objid
		FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE a.datname = current_database() AND (l.locktype = 'advisory' OR NOT l.granted)`)
	if len(runIDs) > 0 {
		section("runs (id, status, attempt, heartbeat age)", `
			SELECT r.id, r.state, r.attempt, COALESCE(to_char(now() - a.heartbeat_at, 'SS.MS'), '-')
			FROM runs r LEFT JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
			WHERE r.id = ANY($1)`, runIDs)
	}
	return b.String()
}

// reaperLockClass and reaperLockObj are the two halves of the reaper's
// advisory lock key (the scheduler's reaperAdvisoryLockID, "StraitRe"), the
// form pg_locks reports it in.
const (
	reaperLockClass int64 = 0x53747261
	reaperLockObj   int64 = 0x69745265
)

// pipelineRepairLock is the scheduler's pipelineRepairLockID, under which the
// reaper repairs the pipelines a stalled process left.
const pipelineRepairLock int64 = 900_100_071

// activateDueRunsLock is the name the queue hashes into the advisory lock of
// the loop that releases due retries and delayed runs.
const activateDueRunsLock = "strait:activate-due-runs"

// takeoverLockHeld reports whether some session holds a lock that another
// process needs to take over a stalled one's runs: either of the reaper's, or
// that of the due-run activation which releases the retry. Only one engine process
// does each at a time, and a process paused (SIGSTOP) while it holds one keeps
// every other process from it.
func (s *Stack) takeoverLockHeld(ctx context.Context) (bool, error) {
	var held bool
	err := s.DB.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
			WHERE a.datname = current_database() AND l.locktype = 'advisory' AND l.granted
			  AND ((l.classid::bigint = $1 AND l.objid::bigint = $2)
			       OR (l.objsubid = 1 AND (l.classid::bigint << 32) | l.objid::bigint IN (hashtextextended($3, 0), $4))))`,
		reaperLockClass, reaperLockObj, activateDueRunsLock, pipelineRepairLock).Scan(&held)
	if err != nil {
		return false, fmt.Errorf("read takeover locks: %w", err)
	}
	return held, nil
}

// PauseOutsideReaperCycle pauses p with SIGSTOP at a moment it holds neither
// the reaper lock nor the due-run activation lock, so the pause measures what
// the other processes do about p's runs and not how long p's locks keep them
// from it. It waits for both to be free, pauses p, and checks they are free for
// a moment: a lock held throughout is p's, taken just before the signal, so it
// resumes p and tries again. The other process holds either only for the length
// of one cycle, so locks free in any sample are not p's.
// A pause inside a cycle is strait-v2-plan#44: no other process does that work
// until p resumes or the database ends p's idle transaction.
//
//nolint:gocognit // crash harness: one scenario read top to bottom, proved only by the kill suite
func (s *Stack) PauseOutsideReaperCycle(ctx context.Context, p *Process) error {
	const (
		attempts = 30
		recheck  = 1500 * time.Millisecond
	)
	for range attempts {
		if err := s.waitTakeoverLocksFree(ctx, 5*time.Second); err != nil {
			return err
		}
		if err := p.Pause(); err != nil {
			return err
		}
		heldThroughout := true
		for deadline := time.Now().Add(recheck); time.Now().Before(deadline); {
			held, err := s.takeoverLockHeld(ctx)
			if err != nil {
				return err
			}
			if !held {
				heldThroughout = false
				break
			}
			if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
				return err
			}
		}
		if !heldThroughout {
			return nil
		}
		if err := p.Resume(); err != nil {
			return err
		}
		if err := sleepCtx(ctx, 500*time.Millisecond); err != nil {
			return err
		}
	}
	return fmt.Errorf("process %s held a takeover lock at each of %d pauses", p.Name(), attempts)
}

// waitTakeoverLocksFree waits up to timeout for both takeover locks to be free.
func (s *Stack) waitTakeoverLocksFree(ctx context.Context, timeout time.Duration) error {
	for deadline := time.Now().Add(timeout); ; {
		held, err := s.takeoverLockHeld(ctx)
		if err != nil {
			return err
		}
		if !held {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("a takeover lock stayed held for %s", timeout)
		}
		if err := sleepCtx(ctx, 5*time.Millisecond); err != nil {
			return err
		}
	}
}
