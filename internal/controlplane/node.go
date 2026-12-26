package controlplane

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

type NodeConfig struct {
	ID        string
	RaftAddr  string
	DataDir   string
	Bootstrap bool
	Peers     []raft.Server
	LogOutput io.Writer
}

type Node struct {
	raft      *raft.Raft
	fsm       *FSM
	transport *raft.NetworkTransport
	store     *raftboltdb.BoltStore
}

func OpenNode(cfg NodeConfig) (*Node, error) {
	if cfg.ID == "" || cfg.RaftAddr == "" || cfg.DataDir == "" {
		return nil, fmt.Errorf("id, raft addr, and data dir are required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	if cfg.LogOutput == nil {
		cfg.LogOutput = io.Discard
	}

	rCfg := raft.DefaultConfig()
	rCfg.LocalID = raft.ServerID(cfg.ID)
	rCfg.LogOutput = cfg.LogOutput
	// Short timeouts keep local failover experiments snappy while still stable.
	rCfg.HeartbeatTimeout = 300 * time.Millisecond
	rCfg.ElectionTimeout = 300 * time.Millisecond
	rCfg.LeaderLeaseTimeout = 200 * time.Millisecond
	rCfg.CommitTimeout = 25 * time.Millisecond
	rCfg.SnapshotInterval = 30 * time.Second
	rCfg.SnapshotThreshold = 128

	addr, err := net.ResolveTCPAddr("tcp", cfg.RaftAddr)
	if err != nil {
		return nil, err
	}
	transport, err := raft.NewTCPTransport(cfg.RaftAddr, addr, 3, 2*time.Second, cfg.LogOutput)
	if err != nil {
		return nil, err
	}

	boltPath := filepath.Join(cfg.DataDir, "raft.db")
	store, err := raftboltdb.NewBoltStore(boltPath)
	if err != nil {
		_ = transport.Close()
		return nil, err
	}

	snaps, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, cfg.LogOutput)
	if err != nil {
		_ = store.Close()
		_ = transport.Close()
		return nil, err
	}

	fsm := NewFSM()
	r, err := raft.NewRaft(rCfg, fsm, store, store, snaps, transport)
	if err != nil {
		_ = store.Close()
		_ = transport.Close()
		return nil, err
	}

	if cfg.Bootstrap {
		hasState, err := raft.HasExistingState(store, store, snaps)
		if err != nil {
			_ = r.Shutdown().Error()
			_ = store.Close()
			_ = transport.Close()
			return nil, err
		}
		if !hasState {
			servers := cfg.Peers
			if len(servers) == 0 {
				servers = []raft.Server{
					{ID: rCfg.LocalID, Address: transport.LocalAddr()},
				}
			}
			f := r.BootstrapCluster(raft.Configuration{Servers: servers})
			if err := f.Error(); err != nil && err != raft.ErrCantBootstrap {
				_ = r.Shutdown().Error()
				_ = store.Close()
				_ = transport.Close()
				return nil, err
			}
		}
	}

	return &Node{
		raft:      r,
		fsm:       fsm,
		transport: transport,
		store:     store,
	}, nil
}

func (n *Node) IsLeader() bool {
	return n.raft.State() == raft.Leader
}

func (n *Node) LeaderAddr() string {
	addr, _ := n.raft.LeaderWithID()
	return string(addr)
}

func (n *Node) LocalAddr() string {
	return string(n.transport.LocalAddr())
}

func (n *Node) State() StateSnapshot {
	return n.fsm.SnapshotState()
}

func (n *Node) Join(nodeID, addr string) error {
	if !n.IsLeader() {
		return ErrNotLeader
	}
	f := n.raft.AddVoter(raft.ServerID(nodeID), raft.ServerAddress(addr), 0, 5*time.Second)
	return f.Error()
}

func (n *Node) ApplyCommand(cmd Command, timeout time.Duration) (ApplyResult, error) {
	if !n.IsLeader() {
		return ApplyResult{}, ErrNotLeader
	}
	if cmd.NowMs == 0 {
		cmd.NowMs = time.Now().UnixMilli()
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return ApplyResult{}, err
	}
	f := n.raft.Apply(raw, timeout)
	if err := f.Error(); err != nil {
		if err == raft.ErrNotLeader || err == raft.ErrLeadershipLost {
			return ApplyResult{}, ErrNotLeader
		}
		return ApplyResult{}, err
	}
	res, ok := f.Response().(ApplyResult)
	if !ok {
		return ApplyResult{}, fmt.Errorf("unexpected fsm response type %T", f.Response())
	}
	return res, res.Err
}

func (n *Node) AcquireLease(shardID, poolID, ownerID string, ttl time.Duration) (ShardLease, error) {
	res, err := n.ApplyCommand(Command{
		Type:        CmdAcquireLease,
		NowMs:       time.Now().UnixMilli(),
		PoolShardID: shardID,
		PoolID:      poolID,
		OwnerID:     ownerID,
		TTLMs:       ttl.Milliseconds(),
	}, 5*time.Second)
	if err != nil {
		return ShardLease{}, err
	}
	return *res.Lease, nil
}

func (n *Node) RenewLease(shardID, ownerID string, expectedEpoch int64, ttl time.Duration) (ShardLease, error) {
	res, err := n.ApplyCommand(Command{
		Type:          CmdRenewLease,
		NowMs:         time.Now().UnixMilli(),
		PoolShardID:   shardID,
		OwnerID:       ownerID,
		ExpectedEpoch: expectedEpoch,
		TTLMs:         ttl.Milliseconds(),
	}, 5*time.Second)
	if err != nil {
		return ShardLease{}, err
	}
	return *res.Lease, nil
}

func (n *Node) ProposeConfig(cfg PoolConfig) (PoolConfig, error) {
	res, err := n.ApplyCommand(Command{
		Type:   CmdProposeConfig,
		NowMs:  time.Now().UnixMilli(),
		Config: &cfg,
	}, 5*time.Second)
	if err != nil {
		return PoolConfig{}, err
	}
	return *res.Config, nil
}

func (n *Node) SplitShard(parentShardID, leftShardID, rightShardID string) (ShardLease, []ShardLease, error) {
	res, err := n.ApplyCommand(Command{
		Type:         CmdSplitShard,
		NowMs:        time.Now().UnixMilli(),
		PoolShardID:  parentShardID,
		LeftShardID:  leftShardID,
		RightShardID: rightShardID,
	}, 5*time.Second)
	if err != nil {
		return ShardLease{}, nil, err
	}
	return *res.Lease, res.CreatedLeases, nil
}

func (n *Node) StartLeaseExpiryLoop(ctx context.Context, interval time.Duration, onExpired func([]ShardLease)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !n.IsLeader() {
				continue
			}
			snap := n.State()
			nowMs := time.Now().UnixMilli()
			needsSweep := false
			for _, l := range snap.Leases {
				if l.Status == ShardActive && l.OwnerID != "" && nowMs >= l.ExpiresAtMs {
					needsSweep = true
					break
				}
			}
			if !needsSweep {
				continue
			}
			res, err := n.ApplyCommand(Command{Type: CmdExpireLeases, NowMs: nowMs}, 2*time.Second)
			if err != nil {
				continue
			}
			if len(res.ExpiredLeases) > 0 && onExpired != nil {
				onExpired(res.ExpiredLeases)
			}
		}
	}
}

func (n *Node) Snapshot() error {
	return n.raft.Snapshot().Error()
}

func (n *Node) Shutdown() error {
	err := n.raft.Shutdown().Error()
	_ = n.transport.Close()
	_ = n.store.Close()
	return err
}
