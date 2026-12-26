package controlplane

import (
	"bytes"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func freePortAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func waitLeader(t *testing.T, nodes []*Node) *Node {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n != nil && n.IsLeader() {
				return n
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for raft leader")
	return nil
}

func startCluster(t *testing.T) []*Node {
	t.Helper()
	ids := []string{"node-1", "node-2", "node-3"}
	addrs := []string{freePortAddr(t), freePortAddr(t), freePortAddr(t)}
	peers := make([]raft.Server, 3)
	for i := range ids {
		peers[i] = raft.Server{ID: raft.ServerID(ids[i]), Address: raft.ServerAddress(addrs[i])}
	}

	nodes := make([]*Node, 3)
	for i := range ids {
		n, err := OpenNode(NodeConfig{
			ID:        ids[i],
			RaftAddr:  addrs[i],
			DataDir:   t.TempDir(),
			Bootstrap: i == 0,
			Peers:     peers,
		})
		if err != nil {
			t.Fatalf("open node %s: %v", ids[i], err)
		}
		nodes[i] = n
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Shutdown()
			}
		}
	})
	return nodes
}

func TestThreeNodeLeasesFailoverAndSplit(t *testing.T) {
	nodes := startCluster(t)
	leader := waitLeader(t, nodes)

	// Propose initial config epoch.
	cfg, err := leader.ProposeConfig(PoolConfig{
		PoolID:            "ranked-1v1",
		TeamSize:          1,
		BaseMMRSpread:     100,
		SpreadSlopePerSec: 15,
		MaxWaitMs:         60000,
		Compatible:        true,
	})
	if err != nil || cfg.ConfigEpoch != 1 {
		t.Fatalf("propose config: cfg=%+v err=%v", cfg, err)
	}

	// Acquire lease -> epoch 1.
	l1, err := leader.AcquireLease("na-gold-0", "ranked-1v1", "worker-a", 300*time.Millisecond)
	if err != nil || l1.LeaseEpoch != 1 {
		t.Fatalf("acquire lease: %+v err=%v", l1, err)
	}

	// Competing worker rejected while lease valid.
	if _, err := leader.AcquireLease("na-gold-0", "ranked-1v1", "worker-b", 300*time.Millisecond); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld, got %v", err)
	}

	// Renew preserves epoch 1.
	l1r, err := leader.RenewLease("na-gold-0", "worker-a", 1, 300*time.Millisecond)
	if err != nil || l1r.LeaseEpoch != 1 {
		t.Fatalf("renew lease: %+v err=%v", l1r, err)
	}

	// Wait past TTL -> takeover bumps epoch to 2.
	time.Sleep(350 * time.Millisecond)
	l2, err := leader.AcquireLease("na-gold-0", "ranked-1v1", "worker-b", 5*time.Second)
	if err != nil || l2.LeaseEpoch != 2 {
		t.Fatalf("expected epoch 2 takeover, got %+v err=%v", l2, err)
	}

	// Stale renewal from worker-a rejected.
	if _, err := leader.RenewLease("na-gold-0", "worker-a", 1, 5*time.Second); !errors.Is(err, ErrLeaseEpochStale) {
		t.Fatalf("expected ErrLeaseEpochStale, got %v", err)
	}

	// Snapshot before killing leader.
	if err := leader.Snapshot(); err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}

	// Kill leader and verify remaining quorum elects new leader with monotonic epoch.
	var survivors []*Node
	for _, n := range nodes {
		if n == leader {
			_ = n.Shutdown()
			continue
		}
		survivors = append(survivors, n)
	}
	// Clear killed slot so Cleanup doesn't double-shutdown.
	for i := range nodes {
		if nodes[i] == leader {
			nodes[i] = nil
		}
	}

	newLeader := waitLeader(t, survivors)
	time.Sleep(150 * time.Millisecond)
	snap := newLeader.State()
	got, ok := snap.Leases["na-gold-0"]
	if !ok || got.LeaseEpoch != 2 || got.OwnerID != "worker-b" {
		t.Fatalf("expected replicated lease epoch 2 owned by worker-b, got %+v ok=%v", got, ok)
	}

	// Split hot shard -> parent DRAINING (epoch 3), two active children.
	parent, children, err := newLeader.SplitShard("na-gold-0", "na-gold-0a", "na-gold-0b")
	if err != nil {
		t.Fatalf("split shard: %v", err)
	}
	if parent.Status != ShardDraining || parent.LeaseEpoch != 3 || len(children) != 2 {
		t.Fatalf("unexpected split result: parent=%+v children=%+v", parent, children)
	}
}

func TestFSMSnapshotRestoreRoundTrip(t *testing.T) {
	src := NewFSM()
	src.applyProposeConfig(Command{
		Config: &PoolConfig{PoolID: "ranked-5v5", TeamSize: 5, BaseMMRSpread: 120},
	})
	src.applyAcquireLease(Command{
		NowMs: 1000, PoolShardID: "eu-plat-0", PoolID: "ranked-5v5", OwnerID: "w1", TTLMs: 5000,
	})

	snap, err := src.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	sink := &memSink{Buffer: &buf}
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}

	dst := NewFSM()
	if err := dst.Restore(&nopCloser{Buffer: &buf}); err != nil {
		t.Fatal(err)
	}
	state := dst.SnapshotState()
	if state.Leases["eu-plat-0"].LeaseEpoch != 1 || state.Configs["ranked-5v5"].TeamSize != 5 {
		t.Fatalf("restore mismatch: %+v", state)
	}
}

type memSink struct{ *bytes.Buffer }

func (m *memSink) ID() string    { return "mem" }
func (m *memSink) Cancel() error { return nil }
func (m *memSink) Close() error  { return nil }

type nopCloser struct{ *bytes.Buffer }

func (n *nopCloser) Close() error { return nil }
