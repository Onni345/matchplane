-- Commit gate schema.
-- Enforces monotonic shard fencing, idempotent event processing, and
-- single active match claims per player at the storage layer.

CREATE TABLE shard_fence (
    pool_shard_id TEXT PRIMARY KEY,
    lease_epoch   BIGINT NOT NULL CHECK (lease_epoch >= 0),
    config_epoch  BIGINT NOT NULL CHECK (config_epoch >= 0),
    owner_id      TEXT NOT NULL DEFAULT '',
    status        TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DRAINING')),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE tickets (
    ticket_id       TEXT PRIMARY KEY,
    party_id        TEXT NOT NULL,
    pool_id         TEXT NOT NULL,
    pool_shard_id   TEXT NOT NULL,
    mmr             INT NOT NULL,
    region          TEXT NOT NULL,
    state           TEXT NOT NULL CHECK (state IN (
                        'SEARCHING',
                        'RESERVED',
                        'MATCHED',
                        'CANCELLED',
                        'TIMED_OUT',
                        'REJECTED'
                    )),
    version         BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
    active_match_id TEXT,
    enqueued_at     TIMESTAMPTZ NOT NULL,
    requeue_count   INT NOT NULL DEFAULT 0 CHECK (requeue_count >= 0),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_tickets_searching
    ON tickets (pool_shard_id, enqueued_at)
    WHERE state = 'SEARCHING';

CREATE INDEX idx_tickets_party
    ON tickets (party_id);

CREATE TABLE ticket_players (
    ticket_id TEXT NOT NULL REFERENCES tickets(ticket_id) ON DELETE CASCADE,
    player_id TEXT NOT NULL,
    PRIMARY KEY (ticket_id, player_id)
);

CREATE INDEX idx_ticket_players_player
    ON ticket_players (player_id);

CREATE TABLE matches (
    match_id          TEXT PRIMARY KEY,
    proposal_id       TEXT NOT NULL UNIQUE,
    pool_id           TEXT NOT NULL,
    pool_shard_id     TEXT NOT NULL,
    lease_epoch       BIGINT NOT NULL CHECK (lease_epoch >= 0),
    config_epoch      BIGINT NOT NULL CHECK (config_epoch >= 0),
    state             TEXT NOT NULL CHECK (state IN ('RESERVED', 'MATCHED', 'ABORTED')),
    ready_deadline_at TIMESTAMPTZ,
    abort_reason      TEXT,
    committed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_matches_shard_epoch
    ON matches (pool_shard_id, lease_epoch);

CREATE TABLE match_members (
    match_id       TEXT NOT NULL REFERENCES matches(match_id) ON DELETE CASCADE,
    ticket_id      TEXT NOT NULL REFERENCES tickets(ticket_id),
    ticket_version BIGINT NOT NULL CHECK (ticket_version >= 1),
    player_id      TEXT NOT NULL,
    team           INT NOT NULL CHECK (team IN (0, 1)),
    ready_state    TEXT NOT NULL DEFAULT 'PENDING' CHECK (ready_state IN (
                       'PENDING',
                       'ACCEPTED',
                       'DECLINED',
                       'TIMED_OUT'
                   )),
    PRIMARY KEY (match_id, player_id)
);

CREATE INDEX idx_match_members_ticket
    ON match_members (ticket_id, match_id);

-- Primary key on player_id prevents double-booking even if an upstream stage
-- emits overlapping proposals or a player ends up on multiple tickets.
CREATE TABLE active_player_claims (
    player_id  TEXT PRIMARY KEY,
    ticket_id  TEXT NOT NULL REFERENCES tickets(ticket_id),
    match_id   TEXT NOT NULL REFERENCES matches(match_id),
    state      TEXT NOT NULL CHECK (state IN ('RESERVED', 'MATCHED')),
    claimed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Deduplication ledger for at-least-once Kafka delivery.
-- Partition or prune by processed_at in long-running deployments.
CREATE TABLE processed_events (
    idempotency_key TEXT PRIMARY KEY,
    event_type      TEXT NOT NULL,
    entity_id       TEXT NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE audit_log (
    id            BIGSERIAL PRIMARY KEY,
    event_type    TEXT NOT NULL,
    entity_id     TEXT NOT NULL,
    pool_shard_id TEXT,
    lease_epoch   BIGINT,
    config_epoch  BIGINT,
    reason        TEXT,
    payload       JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_audit_log_shard
    ON audit_log (pool_shard_id, id);

CREATE INDEX idx_audit_log_entity
    ON audit_log (entity_id, id);
