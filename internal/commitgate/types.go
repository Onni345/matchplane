package commitgate

import "time"

// ShardStatus matches shard_fence.status.
type ShardStatus string

const (
	ShardActive   ShardStatus = "ACTIVE"
	ShardDraining ShardStatus = "DRAINING"
)

// AbortReason identifies why a proposal or command was rejected without committing.
type AbortReason string

const (
	AbortNone                  AbortReason = ""
	AbortInvalidPayload        AbortReason = "invalid_payload"
	AbortUnknownShard          AbortReason = "unknown_shard"
	AbortShardDraining         AbortReason = "shard_draining"
	AbortStaleLeaseEpoch       AbortReason = "stale_lease_epoch"
	AbortUnknownFutureEpoch    AbortReason = "unknown_future_epoch"
	AbortConfigEpochMismatch   AbortReason = "config_epoch_mismatch"
	AbortTicketNotFound        AbortReason = "ticket_not_found"
	AbortWrongShard            AbortReason = "wrong_shard"
	AbortTicketNotSearching    AbortReason = "ticket_not_searching"
	AbortTicketVersionConflict AbortReason = "ticket_version_conflict"
	AbortPartyMembershipDrift  AbortReason = "party_membership_mismatch"
	AbortPlayerAlreadyClaimed  AbortReason = "player_already_claimed"
)

type ShardEpochInput struct {
	PoolShardID string
	LeaseEpoch  int64
	ConfigEpoch int64
	OwnerID     string
	Status      ShardStatus
}

type JoinInput struct {
	IdempotencyKey string
	TicketID       string
	PartyID        string
	PoolID         string
	PoolShardID    string
	MMR            int
	Region         string
	PlayerIDs      []string
	EnqueuedAt     time.Time
}

type JoinResult struct {
	Duplicate bool
	State     string
}

type CancelInput struct {
	IdempotencyKey string
	TicketID       string
	PartyID        string
}

type CancelResult struct {
	Duplicate bool
	Cancelled bool
	State     string
	Reason    string
}

type CommitResult struct {
	Committed       bool
	Duplicate       bool
	MatchID         string
	Reason          AbortReason
	ReadyDeadlineAt time.Time
}

type ReadyCheckInput struct {
	MatchID  string
	PlayerID string
	Accepted bool
}

type RequeueTicket struct {
	TicketID     string    `json:"ticket_id"`
	PoolShardID  string    `json:"pool_shard_id"`
	Version      int64     `json:"version"`
	RequeueCount int       `json:"requeue_count"`
	EnqueuedAt   time.Time `json:"enqueued_at"`
}

type ReadyCheckResult struct {
	MatchID        string          `json:"match_id"`
	MatchState     string          `json:"match_state"`
	Aborted        bool            `json:"aborted"`
	Finalized      bool            `json:"finalized"`
	Reason         string          `json:"reason,omitempty"`
	Requeued       []RequeueTicket `json:"requeued,omitempty"`
	TimedOutTicket []string        `json:"timed_out_tickets,omitempty"`
}
