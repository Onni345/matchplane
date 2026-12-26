package controlplane

import "errors"

var (
	ErrNotLeader        = errors.New("not raft leader")
	ErrLeaseHeld        = errors.New("shard lease held by another owner")
	ErrLeaseNotFound    = errors.New("shard lease not found")
	ErrLeaseEpochStale  = errors.New("lease epoch mismatch")
	ErrLeaseExpired     = errors.New("shard lease expired")
	ErrShardNotActive   = errors.New("shard is not active")
	ErrShardExists      = errors.New("target shard already exists")
	ErrInvalidCommand   = errors.New("invalid control-plane command")
)

type ShardStatus string

const (
	ShardActive   ShardStatus = "ACTIVE"
	ShardDraining ShardStatus = "DRAINING"
)

type ShardLease struct {
	PoolShardID   string      `json:"pool_shard_id"`
	PoolID        string      `json:"pool_id"`
	OwnerID       string      `json:"owner_id"`
	LeaseEpoch    int64       `json:"lease_epoch"`
	ConfigEpoch   int64       `json:"config_epoch"`
	ExpiresAtMs   int64       `json:"expires_at_ms"`
	Status        ShardStatus `json:"status"`
	ParentShardID string      `json:"parent_shard_id,omitempty"`
}

type PoolConfig struct {
	PoolID            string `json:"pool_id"`
	ConfigEpoch       int64  `json:"config_epoch"`
	TeamSize          int    `json:"team_size"`
	BaseMMRSpread     int    `json:"base_mmr_spread"`
	SpreadSlopePerSec int    `json:"spread_slope_per_sec"`
	MaxWaitMs         int64  `json:"max_wait_ms"`
	Compatible        bool   `json:"compatible"`
}

type CommandType string

const (
	CmdAcquireLease  CommandType = "acquire_lease"
	CmdRenewLease    CommandType = "renew_lease"
	CmdExpireLeases  CommandType = "expire_leases"
	CmdProposeConfig CommandType = "propose_config"
	CmdSplitShard    CommandType = "split_shard"
)

// Command is serialized into the Raft log. NowMs is supplied by the leader so
// every node executes the state transition deterministically on replay.
type Command struct {
	Type          CommandType `json:"type"`
	NowMs         int64       `json:"now_ms"`
	PoolShardID   string      `json:"pool_shard_id,omitempty"`
	PoolID        string      `json:"pool_id,omitempty"`
	OwnerID       string      `json:"owner_id,omitempty"`
	ExpectedEpoch int64       `json:"expected_epoch,omitempty"`
	TTLMs         int64       `json:"ttl_ms,omitempty"`
	Config        *PoolConfig `json:"config,omitempty"`
	LeftShardID   string      `json:"left_shard_id,omitempty"`
	RightShardID  string      `json:"right_shard_id,omitempty"`
}

type ApplyResult struct {
	Err            error        `json:"-"`
	Lease          *ShardLease  `json:"lease,omitempty"`
	Config         *PoolConfig  `json:"config,omitempty"`
	ExpiredLeases  []ShardLease `json:"expired_leases,omitempty"`
	CreatedLeases  []ShardLease `json:"created_leases,omitempty"`
}

type StateSnapshot struct {
	Leases  map[string]ShardLease `json:"leases"`
	Configs map[string]PoolConfig `json:"configs"`
}
