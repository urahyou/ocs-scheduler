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
    status text NOT NULL DEFAULT 'queued' CHECK(status IN ('queued','running','done','expired')),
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
