CREATE TABLE inbound_event (
    event_id uuid PRIMARY KEY,
    audit_id bigint GENERATED ALWAYS AS IDENTITY,
    book varchar(32) NOT NULL,
    trade_id varchar(48) NOT NULL,
    payload jsonb NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    decision varchar(24),
    decided_at timestamptz
);

CREATE INDEX pending_publication_idx
    ON inbound_event (accepted_at) WHERE published_at IS NULL;
CREATE INDEX event_audit_idx
    ON inbound_event (book, trade_id, audit_id);

CREATE TABLE reconciliation (
    book varchar(32) NOT NULL,
    trade_id varchar(48) NOT NULL,
    execution jsonb,
    settlement jsonb,
    status varchar(24) NOT NULL DEFAULT 'PENDING',
    differences text[] NOT NULL DEFAULT '{}',
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (book, trade_id)
);

CREATE INDEX exceptions_idx ON reconciliation (book, trade_id)
    WHERE status <> 'MATCHED';
