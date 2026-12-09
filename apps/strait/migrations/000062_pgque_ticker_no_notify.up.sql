-- pgque.ticker(text) sent pg_notify('pgque_<queue>', tick) on every tick it made. Nothing in
-- Strait listens on that channel: the executors are woken by strait_queue_wake, which the wake
-- package sends after a commit that owes it. A NOTIFY wakes every backend that is listening in
-- the database, and each woken backend commits a transaction of its own, so each tick cost one
-- commit for the notifier and one for every listening session (the relay, the timers leader,
-- the queue, webhook and log drain notifiers, the job dependency listener), and the NOTIFY took
-- the database-wide commit lock besides. A forced tick is made by almost every claim, so at light
-- load these wakes were most of the commits the database counted.
--
-- The function is the vendored one with that call removed and nothing else changed. The queue
-- keeps ticking at the same moments; only the notification to listeners that do not exist is gone.
-- safety-ok: the vendored ticker is replaced by the same body without its pg_notify call; the PgQue
-- update step does not exist in this tree, and the down migration restores the vendored text.
create or replace function pgque.ticker(i_queue_name text)
returns bigint as $$
-- ----------------------------------------------------------------------
-- Function: pgque.ticker(1)
--
--     Check if tick is needed for the queue and insert it.
--
--     For pgqadm usage.
--
-- Parameters:
--     i_queue_name     - Name of the queue
--
-- Returns:
--     Tick id or NULL if no tick was done.
-- ----------------------------------------------------------------------
declare
    res bigint;
    q record;
    state record;
    last2 record;
begin
    select queue_id, queue_tick_seq, queue_external_ticker,
            queue_ticker_max_count, queue_ticker_max_lag,
            queue_ticker_idle_period, queue_event_seq,
            pgque.seq_getval(queue_event_seq) as event_seq,
            queue_ticker_paused
        into q
        from pgque.queue where queue_name = i_queue_name;
    if not found then
        raise exception 'no such queue';
    end if;

    if q.queue_external_ticker then
        raise exception 'This queue has external tick source.';
    end if;

    if q.queue_ticker_paused then
        raise exception 'Ticker has been paused for this queue';
    end if;

    -- load state from last tick
    select now() - tick_time as lag,
           q.event_seq - tick_event_seq as new_events,
           tick_id, tick_time, tick_event_seq,
           pg_snapshot_xmax(tick_snapshot)::text::bigint as sxmax,
           pg_snapshot_xmin(tick_snapshot)::text::bigint as sxmin
        into state
        from pgque.tick
        where tick_queue = q.queue_id
        order by tick_queue desc, tick_id desc
        limit 1;

    if found then
        if state.sxmin > pg_current_xact_id()::text::bigint then
            raise exception 'Invalid PgQ state: old xmin=%, old xmax=%, cur txid=%',
                            state.sxmin, state.sxmax, pg_current_xact_id()::text::bigint;
        end if;
        if state.new_events < 0 then
            raise warning 'Negative new_events?  old=% cur=%', state.tick_event_seq, q.event_seq;
        end if;
        if state.sxmax > pg_current_xact_id()::text::bigint then
            raise warning 'Dubious PgQ state: old xmax=%, cur txid=%', state.sxmax, pg_current_xact_id()::text::bigint;
        end if;

        if state.new_events > 0 then
            -- there are new events, should we wait a bit?
            if state.new_events < q.queue_ticker_max_count
                and state.lag < q.queue_ticker_max_lag
            then
                return NULL;
            end if;
        else
            -- no new events, should we apply idle period?
            -- check previous event from the last one.
            select state.tick_time - tick_time as lag
                into last2
                from pgque.tick
                where tick_queue = q.queue_id
                    and tick_id < state.tick_id
                order by tick_queue desc, tick_id desc
                limit 1;
            if found then
                -- gradually decrease the tick frequency
                if (state.lag < q.queue_ticker_max_lag / 2)
                    or
                   (state.lag < last2.lag * 2
                    and state.lag < q.queue_ticker_idle_period)
                then
                    return NULL;
                end if;
            end if;
        end if;
    end if;

    insert into pgque.tick (tick_queue, tick_id, tick_event_seq)
        values (q.queue_id, nextval(q.queue_tick_seq), q.event_seq);

    return currval(q.queue_tick_seq);
end;
$$ language plpgsql security definer set search_path = pgque, pg_catalog;
