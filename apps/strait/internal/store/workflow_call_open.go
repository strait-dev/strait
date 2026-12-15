package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// WorkflowCallOpen is what a call of a workflow run is made from: the run, the endpoint of its version and the
// first page of its journal, read in one round trip after the claim committed.
type WorkflowCallOpen struct {
	Run *WorkflowCallRun
	// Endpoint is the address and the secrets of the endpoint of the run's version. EndpointErr says why there is
	// none: ErrWorkflowNotFound for a version without an endpoint of the run's project, as a worker version is, or a
	// secret that does not open. Only a call over HTTP needs it.
	Endpoint    WorkflowSigningSecrets
	EndpointErr error
	// Journal is the first page of the journal, cut at the bytes OpenWorkflowCall was given. JournalErr is the
	// failure of its read, which fails the call and not the open.
	Journal    JournalPage
	JournalErr error
}

// workflowCallOpenSQL is workflowCallRunSQL with the endpoint of the version. The endpoint is matched on the
// project of the run as well as on its id, so a version can only ever reach an endpoint of its own project, as
// OpenWorkflowEndpoint in the scope of that project would.
const workflowCallOpenSQL = `
SELECT ` + workflowCallRunColumns + `,
	e.url, e.signing_secret, CASE WHEN e.previous_secret_expires_at > now() THEN e.previous_signing_secret ELSE '' END` +
	workflowCallRunFrom + `
LEFT JOIN workflow_endpoints e ON e.id = v.endpoint_id AND e.project_id = r.project_id
WHERE r.id = $1::uuid AND r.kind = 'workflow'`

// workflowCallJournalSQL is the first page of workflowJournalPageSQL for the run of a call. It runs in the batch
// that reads the run, before the project is known to the caller, so it takes the project from the run: a row of
// another project under the same run id is never read.
const workflowCallJournalSQL = `
SELECT ` + journalRowColumns + `, total
FROM (
	SELECT s.*, count(*) OVER () AS total,
		sum(s.result_size) OVER (ORDER BY s.step_key ROWS UNBOUNDED PRECEDING) - s.result_size AS before
	FROM workflow_run_steps s
	WHERE s.run_id = $1::uuid
		AND s.project_id = (SELECT r.project_id FROM runs r WHERE r.id = $1::uuid AND r.kind = 'workflow')
) page
WHERE before < $2::bigint
ORDER BY step_key`

// OpenWorkflowCall reads what a call of the workflow run needs in one batch: the run with its version and endpoint,
// and the first page of its journal, cut at maxBytes. It is read by the engine, which works for every project; each
// statement matches its rows on the project of the run. The run is ErrRunNotFound when it is no workflow run.
func (q *Queries) OpenWorkflowCall(ctx context.Context, runID string, maxBytes int) (*WorkflowCallOpen, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.OpenWorkflowCall")
	defer span.End()
	ctx = PlatformContext(ctx, PlatformExecutor)

	batch := &pgx.Batch{}
	batch.Queue(workflowCallOpenSQL, runID)
	batch.Queue(workflowCallJournalSQL, runID, maxBytes)
	var open WorkflowCallOpen
	err := q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		var (
			scan                   callRunScan
			url, current, previous *string
		)
		err := results.QueryRow().Scan(append(scan.dest(), &url, &current, &previous)...)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRunNotFound
		}
		if err != nil {
			return err
		}
		if open.Run, err = scan.run(); err != nil {
			return err
		}
		open.Endpoint, open.EndpointErr = q.openEndpointSecrets(open.Run.ProjectID, url, current, previous)
		open.Journal, open.JournalErr = readJournalPage(results)
		return nil
	})
	switch {
	case errors.Is(err, ErrRunNotFound):
		return nil, ErrRunNotFound
	case err != nil && open.Run != nil && open.JournalErr != nil:
		// The batch reports the failed read of the journal again when it closes: the call fails on it, not the open.
		return &open, nil
	case err != nil:
		return nil, fmt.Errorf("open workflow call: %w", err)
	}
	return &open, nil
}

// openEndpointSecrets opens the secrets of the endpoint row the open read, if it read one.
func (q *Queries) openEndpointSecrets(projectID string, url, current, previous *string) (WorkflowSigningSecrets, error) {
	if url == nil || current == nil {
		return WorkflowSigningSecrets{}, ErrWorkflowNotFound
	}
	secrets := WorkflowSigningSecrets{URL: *url}
	var err error
	if secrets.Current, err = decryptWorkflowSecret(q.secretEncryptionKeyCandidates(), projectID, *current); err != nil {
		return WorkflowSigningSecrets{}, err
	}
	if previous != nil && *previous != "" {
		if secrets.Previous, err = decryptWorkflowSecret(q.secretEncryptionKeyCandidates(), projectID, *previous); err != nil {
			return WorkflowSigningSecrets{}, err
		}
	}
	return secrets, nil
}

// readJournalPage reads the next result of a batch as a page of workflowCallJournalSQL.
func readJournalPage(results pgx.BatchResults) (JournalPage, error) {
	rows, err := results.Query()
	if err != nil {
		return JournalPage{}, fmt.Errorf("read workflow journal: %w", err)
	}
	defer rows.Close()
	var page JournalPage
	for rows.Next() {
		var total int64
		row, err := scanJournalRow(rows, &total)
		if err != nil {
			return JournalPage{}, fmt.Errorf("read workflow journal: %w", err)
		}
		page.Rows = append(page.Rows, row)
		page.Total = int(total)
	}
	if err := rows.Err(); err != nil {
		return JournalPage{}, fmt.Errorf("read workflow journal: %w", err)
	}
	if len(page.Rows) > 0 && len(page.Rows) < page.Total {
		last := page.Rows[len(page.Rows)-1].Key
		page.Next = &last
	}
	return page, nil
}
