-- PostgreSQL; apply once through your migration tool.
CREATE TABLE jdbc_inbox_event (
    consumer_scope varchar(255) NOT NULL,
    event_id varchar(255) NOT NULL,
    payload_sha256 bytea NOT NULL CHECK (octet_length(payload_sha256) = 32),
    processed_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (consumer_scope, event_id)
);
