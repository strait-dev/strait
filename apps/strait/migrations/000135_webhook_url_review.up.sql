-- The review of new webhook URLs. A project that turns it on has a row in webhook_url_reviews, and a
-- delivery to a URL that is not in webhook_url_approvals waits until a project admin approves the URL.
SELECT set_config('app.platform_scope', 'on', true);

CREATE TABLE webhook_url_reviews (
    project_id uuid NOT NULL,
    enabled_by text NOT NULL,
    enabled_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT webhook_url_reviews_pkey PRIMARY KEY (project_id)
);

-- A URL is kept as its SHA-256: a URL can be longer than an index entry, and its path can hold a secret.
CREATE TABLE webhook_url_approvals (
    project_id uuid NOT NULL,
    url_hash bytea NOT NULL,
    approved_by text NOT NULL,
    approved_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT webhook_url_approvals_pkey PRIMARY KEY (project_id, url_hash)
);

ALTER TABLE webhook_url_reviews ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_url_reviews FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON webhook_url_reviews USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE webhook_url_approvals ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_url_approvals FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON webhook_url_approvals USING (((project_id = rls_project_id()) OR rls_platform()));

-- What a pending delivery waits for, when it waits for a person. Such a row has no next_retry_at, so it
-- is in none of the claim's indexes and a long backlog of them costs the claim nothing.
ALTER TABLE webhook_deliveries ADD COLUMN waiting_for text;
ALTER TABLE webhook_deliveries ADD CONSTRAINT webhook_deliveries_waiting_for_check
    CHECK (waiting_for IS NULL OR (waiting_for = 'url_approval' AND status = 'pending' AND next_retry_at IS NULL)) NOT VALID;
ALTER TABLE webhook_deliveries ADD CONSTRAINT webhook_deliveries_status_check
    CHECK (status IN ('pending', 'delivered', 'failed', 'dead', 'canceled')) NOT VALID;

CREATE FUNCTION webhook_url_hash(p_url text) RETURNS bytea
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    RETURN sha256(convert_to(p_url, 'UTF8'));

CREATE FUNCTION webhook_url_needs_approval(p_project_id uuid, p_url text) RETURNS boolean
    LANGUAGE sql STABLE
    RETURN EXISTS (SELECT 1 FROM webhook_url_reviews r WHERE r.project_id = p_project_id)
        AND NOT EXISTS (SELECT 1 FROM webhook_url_approvals a
                        WHERE a.project_id = p_project_id AND a.url_hash = webhook_url_hash(p_url));

-- The lock between the write of a delivery that has to wait and the approval that lets it go.
CREATE FUNCTION webhook_url_review_lock_key(p_project_id uuid) RETURNS bigint
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    RETURN hashtextextended('webhook_url_review:' || p_project_id::text, 0);

-- Every way to queue a delivery passes here: the relay, the end of a run, a retry and a replay. A
-- project without the review pays one primary key lookup. A delivery to a URL that looks unapproved
-- takes the lock and looks again: without the second look it could wait for ever, written with the
-- answer from before an approval that has already released what waited (specs/webhookreview).
--
-- It runs with the rights of the writer. Row level security lets a session write a delivery only for
-- a project whose review it can also read, so it cannot miss the review of the project it writes for.
CREATE FUNCTION webhook_delivery_await_approval() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NOT webhook_url_needs_approval(NEW.project_id, NEW.webhook_url) THEN
        RETURN NEW;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(webhook_url_review_lock_key(NEW.project_id));
    IF webhook_url_needs_approval(NEW.project_id, NEW.webhook_url) THEN
        NEW.next_retry_at := NULL;
        NEW.waiting_for := 'url_approval';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER webhook_deliveries_await_approval BEFORE INSERT ON webhook_deliveries
    FOR EACH ROW WHEN (NEW.status = 'pending')
    EXECUTE FUNCTION webhook_delivery_await_approval();
-- A retry by hand puts a finished delivery back. The next attempt of a pending one is not looked at:
-- its URL was approved when it was queued.
CREATE TRIGGER webhook_deliveries_await_approval_again BEFORE UPDATE ON webhook_deliveries
    FOR EACH ROW WHEN (OLD.status <> 'pending' AND NEW.status = 'pending')
    EXECUTE FUNCTION webhook_delivery_await_approval();

-- As before, and a delivery that waits for an approval wakes nobody.
CREATE OR REPLACE FUNCTION notify_webhook_delivery() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM inserted
        WHERE status = 'pending' AND waiting_for IS NULL
          AND (next_retry_at IS NULL OR next_retry_at <= clock_timestamp() + interval '1 second')
    ) THEN
        RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_webhook_wake';
    END IF;
    RETURN NULL;
END;
$$;
