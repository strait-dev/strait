-- The analytics export writes each batch down before it sends it, so that a retry sends the same batch again under the
-- same token and ClickHouse drops what it already has. One batch is open at a time: the table has at most one row, and
-- none while nothing is under way.
--
-- It holds ids only, of every project the batch covers, and no rows of a project. Only the relay that holds the fence of
-- event_outbox_relay reads or writes it.
CREATE TABLE event_export_batch (
    id boolean DEFAULT true NOT NULL,
    -- The token of the open batch. NULL between two batches of one set of events.
    batch_id uuid,
    -- What the open batch carries: the rows of the events, or a page of the timelines of their runs.
    kind text NOT NULL,
    -- When the batch was written down. ClickHouse keeps tokens by day, so every send of the batch names this day.
    opened_at timestamp with time zone DEFAULT now() NOT NULL,
    -- The events of the batch, or those whose timelines are still to be copied.
    event_ids uuid[] NOT NULL,
    -- The timeline rows of the open batch. A run can get one later, and a retry must not send it.
    row_ids uuid[] DEFAULT '{}'::uuid[] NOT NULL,
    -- The tables that refused the batch whole and get its rows event by event, each under a token of its own.
    split_tables text[] DEFAULT '{}'::text[] NOT NULL,
    -- No timeline row follows the open batch.
    last_page boolean DEFAULT false NOT NULL,
    -- The last timeline row of the batch: the next page starts after it.
    cursor_run_id uuid,
    cursor_created_at timestamp with time zone,
    cursor_row_id uuid,
    CONSTRAINT event_export_batch_pkey PRIMARY KEY (id),
    CONSTRAINT event_export_batch_single_row CHECK (id),
    CONSTRAINT event_export_batch_kind CHECK (kind IN ('events', 'timeline')),
    CONSTRAINT event_export_batch_cursor CHECK (
        (cursor_run_id IS NULL) = (cursor_created_at IS NULL) AND (cursor_run_id IS NULL) = (cursor_row_id IS NULL))
);
