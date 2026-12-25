BEGIN;

CREATE TABLE outbox_event (
    event_id uuid PRIMARY KEY,
    envelope bytea NOT NULL,
    content_hash bytea NOT NULL,
    event_type text NOT NULL CHECK (length(event_type) > 0),
    source text NOT NULL CHECK (length(source) > 0),
    subject_id text NOT NULL CHECK (length(subject_id) > 0),
    correlation_id text NOT NULL CHECK (length(correlation_id) > 0),
    route text,
    event_version integer NOT NULL CHECK (event_version > 0),
    occurred_at timestamptz NOT NULL,
    stream text NOT NULL,
    topic text NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','publishing','published','failed')),
    retry_count integer NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    version bigint NOT NULL DEFAULT 0,
    lease_owner text,
    lease_until timestamptz,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    last_error text,
    published_at timestamptz,
    observation_version bigint NOT NULL DEFAULT 1,
    reported_observation_version bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (reported_observation_version <= observation_version)
);
CREATE INDEX outbox_event_claim_idx ON outbox_event (created_at, event_id)
    INCLUDE (lease_until, next_attempt_at)
    WHERE status IN ('pending','publishing');
CREATE INDEX outbox_event_observation_idx ON outbox_event (observation_version, event_id)
    WHERE reported_observation_version < observation_version;
CREATE INDEX outbox_event_cleanup_idx ON outbox_event (published_at, event_id)
    WHERE status = 'published' AND reported_observation_version = observation_version;

CREATE TABLE outbox_retry_audit (
    audit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL REFERENCES outbox_event(event_id),
    actor text NOT NULL CHECK (length(actor) > 0),
    reason text NOT NULL CHECK (length(reason) > 0),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE inbox_event (
    consumer text NOT NULL,
    event_id uuid NOT NULL,
    envelope bytea NOT NULL,
    content_hash bytea NOT NULL,
    status text NOT NULL CHECK (status IN ('processed','retryable','rejected','parked')),
    stream text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    source_offset bigint NOT NULL CHECK (source_offset >= 0),
    detail text,
    observation_version bigint NOT NULL DEFAULT 1,
    reported_observation_version bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id),
    CHECK (reported_observation_version <= observation_version)
);
CREATE INDEX inbox_event_observation_idx ON inbox_event (observation_version, consumer, event_id)
    WHERE reported_observation_version < observation_version;

CREATE TABLE inbox_exception (
    exception_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    consumer text NOT NULL,
    event_id uuid,
    envelope bytea NOT NULL,
    content_hash bytea NOT NULL,
    stream text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    source_offset bigint NOT NULL CHECK (source_offset >= 0),
    reason text NOT NULL,
    status text NOT NULL DEFAULT 'isolated' CHECK (status IN ('isolated','resolved')),
    created_at timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    UNIQUE (consumer, stream, topic, partition_id, source_offset, reason)
);

CREATE TABLE inbox_recovery_audit (
    audit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    exception_id bigint REFERENCES inbox_exception(exception_id),
    consumer text NOT NULL,
    stream text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    operation text NOT NULL CHECK (operation IN ('repair','replay')),
    requested_source_offset bigint CHECK (requested_source_offset >= 0),
    before_source_offset bigint CHECK (before_source_offset >= 0),
    after_source_offset bigint CHECK (after_source_offset >= 0),
    operator text NOT NULL,
    reason text NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('requested','succeeded','failed')),
    detail text,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);
CREATE INDEX inbox_recovery_audit_target_idx ON inbox_recovery_audit
    (consumer, stream, topic, partition_id, audit_id);

COMMIT;
