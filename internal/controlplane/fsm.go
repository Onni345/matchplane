package controlplane

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

// FSM is the deterministic Raft state machine owning shard leases, monotonic
// fencing epochs, pool config epochs, and shard split transitions.
type FSM struct {
	mu      sync.RWMutex
	leases  map[string]ShardLease
	configs map[string]PoolConfig
}

func NewFSM() *FSM {
	return &FSM{
		leases:  make(map[string]ShardLease),
		configs: make(map[string]PoolConfig),
	}
}

func (f *FSM) Apply(logEntry *raft.Log) any {
	var cmd Command
	if err := json.Unmarshal(logEntry.Data, &cmd); err != nil {
		return ApplyResult{Err: fmt.Errorf("%w: %v", ErrInvalidCommand, err)}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Type {
	case CmdAcquireLease:
		return f.applyAcquireLease(cmd)
	case CmdRenewLease:
		return f.applyRenewLease(cmd)
	case CmdExpireLeases:
		return f.applyExpireLeases(cmd)
	case CmdProposeConfig:
		return f.applyProposeConfig(cmd)
	case CmdSplitShard:
		return f.applySplitShard(cmd)
	default:
		return ApplyResult{Err: fmt.Errorf("%w: unknown type %s", ErrInvalidCommand, cmd.Type)}
	}
}

func (f *FSM) applyAcquireLease(cmd Command) ApplyResult {
	if cmd.PoolShardID == "" || cmd.OwnerID == "" || cmd.TTLMs <= 0 {
		return ApplyResult{Err: ErrInvalidCommand}
	}
	poolID := cmd.PoolID
	if poolID == "" {
		poolID = "default"
	}

	cfgEpoch := int64(1)
	if cfg, ok := f.configs[poolID]; ok {
		cfgEpoch = cfg.ConfigEpoch
	}

	existing, exists := f.leases[cmd.PoolShardID]
	if exists {
		if existing.Status != ShardActive {
			return ApplyResult{Err: ErrShardNotActive}
		}
		if existing.OwnerID != "" && existing.OwnerID != cmd.OwnerID && cmd.NowMs < existing.ExpiresAtMs {
			return ApplyResult{Err: ErrLeaseHeld}
		}
		if existing.ConfigEpoch > cfgEpoch {
			cfgEpoch = existing.ConfigEpoch
		}
	}

	// Strictly bump lease_epoch on every acquisition/takeover so resumed old
	// owners are rejected by commit gate fencing checks.
	nextEpoch := int64(1)
	if exists {
		nextEpoch = existing.LeaseEpoch + 1
	}

	lease := ShardLease{
		PoolShardID:   cmd.PoolShardID,
		PoolID:        poolID,
		OwnerID:       cmd.OwnerID,
		LeaseEpoch:    nextEpoch,
		ConfigEpoch:   cfgEpoch,
		ExpiresAtMs:   cmd.NowMs + cmd.TTLMs,
		Status:        ShardActive,
		ParentShardID: existing.ParentShardID,
	}
	f.leases[cmd.PoolShardID] = lease
	cp := lease
	return ApplyResult{Lease: &cp}
}

func (f *FSM) applyRenewLease(cmd Command) ApplyResult {
	if cmd.PoolShardID == "" || cmd.OwnerID == "" || cmd.TTLMs <= 0 {
		return ApplyResult{Err: ErrInvalidCommand}
	}
	existing, exists := f.leases[cmd.PoolShardID]
	if !exists {
		return ApplyResult{Err: ErrLeaseNotFound}
	}
	if existing.Status != ShardActive {
		return ApplyResult{Err: ErrShardNotActive}
	}
	if existing.LeaseEpoch != cmd.ExpectedEpoch || existing.OwnerID != cmd.OwnerID {
		return ApplyResult{Err: ErrLeaseEpochStale}
	}
	if cmd.NowMs >= existing.ExpiresAtMs {
		return ApplyResult{Err: ErrLeaseExpired}
	}

	existing.ExpiresAtMs = cmd.NowMs + cmd.TTLMs
	if cfg, ok := f.configs[existing.PoolID]; ok && cfg.ConfigEpoch > existing.ConfigEpoch {
		existing.ConfigEpoch = cfg.ConfigEpoch
	}
	f.leases[cmd.PoolShardID] = existing
	cp := existing
	return ApplyResult{Lease: &cp}
}

func (f *FSM) applyExpireLeases(cmd Command) ApplyResult {
	var expired []ShardLease
	for id, lease := range f.leases {
		if lease.Status != ShardActive || lease.OwnerID == "" {
			continue
		}
		if cmd.NowMs >= lease.ExpiresAtMs {
			lease.OwnerID = ""
			lease.LeaseEpoch++
			lease.ExpiresAtMs = 0
			f.leases[id] = lease
			expired = append(expired, lease)
		}
	}
	return ApplyResult{ExpiredLeases: expired}
}

func (f *FSM) applyProposeConfig(cmd Command) ApplyResult {
	if cmd.Config == nil || cmd.Config.PoolID == "" || cmd.Config.TeamSize < 1 {
		return ApplyResult{Err: ErrInvalidCommand}
	}
	cfg := *cmd.Config
	prev, ok := f.configs[cfg.PoolID]
	if ok {
		cfg.ConfigEpoch = prev.ConfigEpoch + 1
	} else if cfg.ConfigEpoch < 1 {
		cfg.ConfigEpoch = 1
	}
	f.configs[cfg.PoolID] = cfg

	// Propagate config_epoch to active shards in this pool.
	for id, lease := range f.leases {
		if lease.PoolID == cfg.PoolID && lease.Status == ShardActive {
			lease.ConfigEpoch = cfg.ConfigEpoch
			f.leases[id] = lease
		}
	}

	cp := cfg
	return ApplyResult{Config: &cp}
}

func (f *FSM) applySplitShard(cmd Command) ApplyResult {
	if cmd.PoolShardID == "" || cmd.LeftShardID == "" || cmd.RightShardID == "" || cmd.LeftShardID == cmd.RightShardID {
		return ApplyResult{Err: ErrInvalidCommand}
	}
	parent, exists := f.leases[cmd.PoolShardID]
	if !exists {
		return ApplyResult{Err: ErrLeaseNotFound}
	}
	if parent.Status != ShardActive {
		return ApplyResult{Err: ErrShardNotActive}
	}
	if _, ok := f.leases[cmd.LeftShardID]; ok {
		return ApplyResult{Err: ErrShardExists}
	}
	if _, ok := f.leases[cmd.RightShardID]; ok {
		return ApplyResult{Err: ErrShardExists}
	}

	cfgEpoch := parent.ConfigEpoch + 1
	if cfg, ok := f.configs[parent.PoolID]; ok {
		if cfg.ConfigEpoch >= cfgEpoch {
			cfgEpoch = cfg.ConfigEpoch + 1
		}
		cfg.ConfigEpoch = cfgEpoch
		cfg.Compatible = false
		f.configs[parent.PoolID] = cfg
	}

	parent.Status = ShardDraining
	parent.OwnerID = ""
	parent.LeaseEpoch++
	parent.ConfigEpoch = cfgEpoch
	parent.ExpiresAtMs = 0
	f.leases[parent.PoolShardID] = parent

	left := ShardLease{
		PoolShardID:   cmd.LeftShardID,
		PoolID:        parent.PoolID,
		LeaseEpoch:    1,
		ConfigEpoch:   cfgEpoch,
		Status:        ShardActive,
		ParentShardID: parent.PoolShardID,
	}
	right := ShardLease{
		PoolShardID:   cmd.RightShardID,
		PoolID:        parent.PoolID,
		LeaseEpoch:    1,
		ConfigEpoch:   cfgEpoch,
		Status:        ShardActive,
		ParentShardID: parent.PoolShardID,
	}
	f.leases[left.PoolShardID] = left
	f.leases[right.PoolShardID] = right

	cp := parent
	return ApplyResult{
		Lease:         &cp,
		CreatedLeases: []ShardLease{left, right},
	}
}

func (f *FSM) SnapshotState() StateSnapshot {
	f.mu.RLock()
	defer f.mu.RUnlock()
	snap := StateSnapshot{
		Leases:  make(map[string]ShardLease, len(f.leases)),
		Configs: make(map[string]PoolConfig, len(f.configs)),
	}
	for k, v := range f.leases {
		snap.Leases[k] = v
	}
	for k, v := range f.configs {
		snap.Configs[k] = v
	}
	return snap
}

func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	data, err := json.Marshal(f.SnapshotState())
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{data: data}, nil
}

func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var snap StateSnapshot
	if err := json.NewDecoder(rc).Decode(&snap); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if snap.Leases == nil {
		snap.Leases = make(map[string]ShardLease)
	}
	if snap.Configs == nil {
		snap.Configs = make(map[string]PoolConfig)
	}
	f.leases = snap.Leases
	f.configs = snap.Configs
	return nil
}

type fsmSnapshot struct {
	data []byte
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}
