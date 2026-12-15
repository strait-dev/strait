package store

import (
	"context"
	"fmt"
	"strings"

	"go.opentelemetry.io/otel"
)

// labelColumns is the number of parameters one label takes in the insert.
const labelColumns = 3

func (q *Queries) CreatePipelineRunLabels(ctx context.Context, pipelineRunID string, labels map[string]string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreatePipelineRunLabels")
	defer span.End()

	if len(labels) == 0 {
		return nil
	}

	var sb strings.Builder
	sb.WriteString(`INSERT INTO pipeline_run_labels (pipeline_run_id, label_key, label_value) VALUES `)
	args := make([]any, 0, len(labels)*labelColumns)
	i := 0
	for k, v := range labels {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "($%d, $%d, $%d)", i*labelColumns+1, i*labelColumns+2, i*labelColumns+3)
		args = append(args, pipelineRunID, k, v)
		i++
	}
	sb.WriteString(` ON CONFLICT (pipeline_run_id, label_key) DO UPDATE SET label_value = EXCLUDED.label_value
		WHERE pipeline_run_labels.label_value IS DISTINCT FROM EXCLUDED.label_value`)

	if _, err := q.db.Exec(ctx, sb.String(), args...); err != nil {
		return fmt.Errorf("batch insert pipeline run labels: %w", err)
	}

	return nil
}

func (q *Queries) ListPipelineRunLabels(ctx context.Context, pipelineRunID string) (map[string]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineRunLabels")
	defer span.End()

	rows, err := q.db.Query(ctx,
		`SELECT label_key, label_value FROM pipeline_run_labels WHERE pipeline_run_id = $1 ORDER BY label_key ASC`,
		pipelineRunID,
	)
	if err != nil {
		return nil, fmt.Errorf("list pipeline run labels: %w", err)
	}
	defer rows.Close()

	labels := make(map[string]string)
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, fmt.Errorf("scan pipeline run labels: %w", err)
		}
		labels[key] = value
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list pipeline run labels rows: %w", err)
	}

	return labels, nil
}
