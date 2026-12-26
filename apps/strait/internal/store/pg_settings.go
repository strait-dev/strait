package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
)

// PostgresSetting is a server setting as pg_settings holds it.
type PostgresSetting struct {
	Name string
	// Setting and Unit are the pg_settings columns; Unit is empty for a setting without one.
	Setting string
	Unit    string
	// Shown is current_setting's text, such as "15min".
	Shown string
}

// PostgresSettings reads the named server settings. A name the server does not have is left out.
func (q *Queries) PostgresSettings(ctx context.Context, names []string) ([]PostgresSetting, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PostgresSettings")
	defer span.End()

	rows, err := q.db.Query(ctx,
		`SELECT name, setting, COALESCE(unit, ''), current_setting(name)
		 FROM pg_settings WHERE name = ANY($1) ORDER BY name`, names)
	if err != nil {
		return nil, fmt.Errorf("read postgres settings: %w", err)
	}
	defer rows.Close()

	var settings []PostgresSetting
	for rows.Next() {
		var s PostgresSetting
		if err := rows.Scan(&s.Name, &s.Setting, &s.Unit, &s.Shown); err != nil {
			return nil, fmt.Errorf("scan postgres setting: %w", err)
		}
		settings = append(settings, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read postgres settings: %w", err)
	}
	return settings, nil
}
