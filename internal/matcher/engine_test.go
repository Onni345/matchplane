package matcher

import (
	"testing"
	"time"
)

func TestLifecycleDedupAndCancelTombstone(t *testing.T) {
	f := NewLifecycleFilter(time.Minute)
	now := time.Now()

	// Cancel arrives before delayed join -> tombstone drops ghost join.
	if !f.RecordCancel("c:t-1", "t-1", now) {
		t.Fatal("expected first cancel accepted")
	}
	if f.AllowJoin("j:t-1", "t-1", now.Add(time.Second)) {
		t.Fatal("expected delayed join dropped by tombstone")
	}
	if f.TombstoneHits.Load() != 1 {
		t.Fatalf("expected 1 tombstone hit, got %d", f.TombstoneHits.Load())
	}

	// Duplicate join ignored.
	if !f.AllowJoin("j:t-2", "t-2", now) {
		t.Fatal("expected first join allowed")
	}
	if f.AllowJoin("j:t-2", "t-2", now) {
		t.Fatal("expected duplicate join dropped")
	}
	if f.DedupHits.Load() != 1 {
		t.Fatalf("expected 1 dedup hit, got %d", f.DedupHits.Load())
	}
}

func TestWaitTimeExpansionAndPartyBalance(t *testing.T) {
	q := NewShardQueue()
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	q.Upsert(Candidate{TicketID: "t-1", PartyID: "p-1", PoolID: "2v2", PoolShardID: "s0", MMR: 1200, Version: 1, PlayerIDs: []string{"a", "b"}, EnqueuedAt: baseTime})
	q.Upsert(Candidate{TicketID: "t-2", PartyID: "p-2", PoolID: "2v2", PoolShardID: "s0", MMR: 1450, Version: 1, PlayerIDs: []string{"c"}, EnqueuedAt: baseTime})
	q.Upsert(Candidate{TicketID: "t-3", PartyID: "p-3", PoolID: "2v2", PoolShardID: "s0", MMR: 1460, Version: 1, PlayerIDs: []string{"d"}, EnqueuedAt: baseTime})

	rule := ExpansionRule{TeamSize: 2, BaseMMRSpread: 100, SpreadSlopePerSec: 20}

	// At t+0s max spread is 100 -> 1200 cannot match 1450/1460.
	if props := q.FormProposals("2v2", "s0", 1, 1, rule, baseTime); len(props) != 0 {
		t.Fatalf("expected 0 proposals before expansion, got %d", len(props))
	}

	// At t+10s max spread is 300 -> party {a,b} vs solos {c,d} matches cleanly.
	props := q.FormProposals("2v2", "s0", 3, 2, rule, baseTime.Add(10*time.Second))
	if len(props) != 1 {
		t.Fatalf("expected 1 proposal after expansion, got %d", len(props))
	}
	if props[0].LeaseEpoch != 3 || props[0].ConfigEpoch != 2 || len(props[0].Members) != 4 {
		t.Fatalf("unexpected proposal: %+v", props[0])
	}
}
