package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// ErrRefused reports that ClickHouse answered an insert, did not take it because of what is in its rows, and kept none of
// them. The same rows get the same answer again. Any other error says nothing about the rows, or even whether they are
// in.
var ErrRefused = errors.New("clickhouse refused the rows")

// refusalCodes are the server errors that are about a value in the rows.
var refusalCodes = map[int32]bool{
	6:   true, // CANNOT_PARSE_TEXT
	25:  true, // CANNOT_PARSE_ESCAPE_SEQUENCE
	26:  true, // CANNOT_PARSE_QUOTED_STRING
	27:  true, // CANNOT_PARSE_INPUT_ASSERTION_FAILED
	38:  true, // CANNOT_PARSE_DATE
	41:  true, // CANNOT_PARSE_DATETIME
	53:  true, // TYPE_MISMATCH
	69:  true, // ARGUMENT_OUT_OF_BOUND
	70:  true, // CANNOT_CONVERT_TYPE
	72:  true, // CANNOT_PARSE_NUMBER
	117: true, // INCORRECT_DATA
	131: true, // TOO_LARGE_STRING_SIZE
	321: true, // VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE
	349: true, // CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN
	407: true, // DECIMAL_OVERFLOW
	469: true, // VIOLATED_CONSTRAINT
}

// Batch names an insert, so that sending it again changes nothing.
type Batch struct {
	// Token is the insert's own. ClickHouse drops a later insert with the same one, whatever rows it carries. Every
	// table, and every table a view fills, remembers tokens by itself.
	Token string
	// InsertedAt is when the batch was made, not when it is sent. Tables are partitioned by its day, and a token is
	// looked for in one partition.
	InsertedAt time.Time
}

// TableOf names the table a record goes to, and is empty for a value that goes to none.
func TableOf(record any) string {
	switch record.(type) {
	case RunEventRecord:
		return tableRunEvents
	case RunAnalyticsRecord:
		return tableRunAnalytics
	case PipelineApprovalEventRecord:
		return tablePipelineApprovals
	case EventTriggerEventRecord:
		return tableEventTriggers
	case PipelineRunAnalyticsRecord:
		return tablePipelineRuns
	case PipelineStepAnalyticsRecord:
		return tablePipelineSteps
	default:
		return ""
	}
}

// Insert writes the records of one table now, bypassing the buffer, for a caller that must know whether they were
// accepted. Sent again with the same batch they land once, in the table and in the tables views fill from it. It returns
// ErrRefused when the rows are at fault.
func (e *Exporter) Insert(ctx context.Context, batch Batch, records []any) error {
	if e == nil {
		return errors.New("clickhouse insert: exporter is not configured")
	}
	if batch.Token == "" || batch.InsertedAt.IsZero() {
		return errors.New("clickhouse insert: the batch has no token or no time")
	}
	if len(records) == 0 {
		return nil
	}
	if err := checkOneTable(records); err != nil {
		return fmt.Errorf("clickhouse insert: %w", err)
	}

	// Its error is never ErrRefused: it says nothing about the rows.
	if err := e.client.EnsureSchema(ctx); err != nil {
		return fmt.Errorf("clickhouse insert: %w", err)
	}
	supersedes, err := e.client.hasDeduplicateInsert(ctx)
	if err != nil {
		return fmt.Errorf("clickhouse insert: %w", err)
	}
	// Each is set, because a profile of the server can turn any of them off.
	settings := clickhouse.Settings{
		"insert_deduplication_token": batch.Token,
		"insert_deduplicate":         1,
		// Without this the tables of the views count a repeat that the table itself dropped.
		"deduplicate_blocks_in_dependent_materialized_views": 1,
		// The answer has to mean that the rows are in, and a batch must not be merged with another one.
		"async_insert": 0,
	}
	if supersedes {
		settings["deduplicate_insert"] = "enable"
	}
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(settings))
	if err := e.insertBatchAt(ctx, batch.InsertedAt, records); err != nil {
		if refused(err) {
			return fmt.Errorf("%w: %w", ErrRefused, err)
		}
		return err
	}
	return nil
}

// checkOneTable reports a record that goes to no table, or not to the first one's.
func checkOneTable(records []any) error {
	table := TableOf(records[0])
	for _, record := range records {
		if t := TableOf(record); t == "" || t != table {
			return fmt.Errorf("a %T does not belong in a batch of %q", record, table)
		}
	}
	return nil
}

// refused reports whether the server judged the rows. An error from a view is none: the rows are in the table by then,
// and only the same batch sent whole again completes the view's table.
func refused(err error) bool {
	var exception *clickhouse.Exception
	return errors.As(err, &exception) && refusalCodes[exception.Code] &&
		!strings.Contains(strings.ToLower(exception.Message), "while pushing to view")
}

// hasDeduplicateInsert reports whether the server has the setting that supersedes insert_deduplicate. A server without
// it refuses a query that names it. The answer is asked for once.
func (c *Client) hasDeduplicateInsert(ctx context.Context) (bool, error) {
	if c == nil || c.db == nil {
		return false, nil
	}
	if known := c.deduplicateInsert.Load(); known != nil {
		return *known, nil
	}
	var n uint64
	if err := c.db.QueryRowContext(ctx, `SELECT count() FROM system.settings WHERE name = 'deduplicate_insert'`).Scan(&n); err != nil {
		return false, fmt.Errorf("read the settings of the server: %w", err)
	}
	has := n > 0
	c.deduplicateInsert.Store(&has)
	return has, nil
}
