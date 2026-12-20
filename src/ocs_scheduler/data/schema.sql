CREATE SCHEMA IF NOT EXISTS ocs;
CREATE TABLE IF NOT EXISTS ocs.obs_requests (
    tel_id bigint NOT NULL,
    request_id text NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (tel_id,request_id)
);
CREATE TABLE IF NOT EXISTS ocs.queue_items (
    qid bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tel_id bigint NOT NULL,
    request_id text NOT NULL,
    sample integer NOT NULL CHECK (sample>0),
    remaining integer NOT NULL CHECK (remaining>=0),
    ready_at timestamptz NOT NULL,
    planned_order integer,
    planned_latest timestamptz,
    status text NOT NULL DEFAULT 'queued',
    FOREIGN KEY (tel_id,request_id) REFERENCES ocs.obs_requests,
    UNIQUE (tel_id,request_id,sample),
    UNIQUE (tel_id,qid)
);
CREATE TABLE IF NOT EXISTS ocs.tasks (
    dispatch_id text PRIMARY KEY,
    tel_id bigint NOT NULL,
    qid bigint NOT NULL,
    inquiry text,
    snapshot jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    result jsonb,
    aaos_task_id text,
    UNIQUE (tel_id,inquiry),
    UNIQUE (tel_id,aaos_task_id),
    FOREIGN KEY (tel_id,qid) REFERENCES ocs.queue_items(tel_id,qid)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_telescope ON ocs.tasks(tel_id) WHERE result IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS one_active_sample ON ocs.tasks(qid) WHERE result IS NULL;
CREATE TABLE IF NOT EXISTS ocs.events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tel_id bigint NOT NULL,
    kind text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    event_id text,
    payload jsonb NOT NULL,
    UNIQUE(tel_id,event_id)
);
CREATE INDEX IF NOT EXISTS event_lookup ON ocs.events(tel_id,kind,id DESC);

CREATE INDEX IF NOT EXISTS task_history ON ocs.tasks(qid,created_at DESC);

-- Upgrade an existing four-table installation in place. Original snapshots stay immutable.
ALTER TABLE ocs.queue_items ADD COLUMN IF NOT EXISTS current_level text
    CHECK(current_level IN ('L0','L1','L2','normal')),
    ADD COLUMN IF NOT EXISTS level_since timestamptz,
    ADD COLUMN IF NOT EXISTS failures integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS compensate_after timestamptz,
    ADD COLUMN IF NOT EXISTS bonus integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS first_start timestamptz;
ALTER TABLE ocs.queue_items DROP CONSTRAINT IF EXISTS queue_items_status_check;
ALTER TABLE ocs.queue_items ADD CONSTRAINT queue_items_status_check
    CHECK(status IN ('queued','running','done','expired','failed','withdrawn'));
CREATE UNIQUE INDEX IF NOT EXISTS one_alert ON ocs.obs_requests(tel_id,(payload->>'alert_id'))
    WHERE payload->>'alert_id' IS NOT NULL;
ALTER TABLE ocs.tasks ADD COLUMN IF NOT EXISTS dispatched_at timestamptz;
