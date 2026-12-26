package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Onni345/matchplane/internal/controlplane"
	"github.com/Onni345/matchplane/internal/events"
	"github.com/Onni345/matchplane/internal/matcher"
)

// loadgen drives a skewed, bursty workload with duplicates, cancel-before-join
// races, overlapping/stale proposals, and ready-check declines against the live
// Raft control plane and Postgres commit gate.
func main() {
	var (
		gateURL       = flag.String("commit-gate", "http://127.0.0.1:8081", "Commit-gate base URL")
		cpURL         = flag.String("control-plane", "http://127.0.0.1:8091", "Control-plane HTTP URL")
		poolID        = flag.String("pool", "ranked-1v1", "Pool ID")
		shardID       = flag.String("shard", "na-gold-0", "Pool shard ID")
		totalJoins    = flag.Int("joins", 600, "Total unique join tickets")
		dupPct        = flag.Int("dup-pct", 15, "Percent of duplicate join commands")
		cancelPct     = flag.Int("cancel-pct", 10, "Percent of tickets cancelled (some before join)")
		declinePct    = flag.Int("decline-pct", 10, "Percent of committed matches receiving a ready-check decline")
		staleInject   = flag.Int("stale-proposals", 20, "Number of stale-epoch proposals injected to verify fencing")
		overlapInject = flag.Int("overlap-proposals", 20, "Number of racing duplicate-player proposals injected")
		seed          = flag.Int64("seed", 42, "Deterministic RNG seed")
	)
	flag.Parse()

	rng := rand.New(rand.NewSource(*seed))
	ctx := context.Background()

	// Ensure pool config and lease exist on Raft leader.
	_, _ = postJSON(ctx, *cpURL+"/v1/config", controlplane.PoolConfig{
		PoolID: *poolID, TeamSize: 1, BaseMMRSpread: 120, SpreadSlopePerSec: 40, MaxWaitMs: 30000, Compatible: true,
	})
	status, body := postJSON(ctx, *cpURL+"/v1/leases/acquire", map[string]any{
		"pool_shard_id": *shardID, "pool_id": *poolID, "owner_id": "loadgen-a", "ttl_ms": 15000,
	})
	if status != http.StatusOK {
		log.Fatalf("acquire lease failed (%d): %s", status, body)
	}
	var lease controlplane.ShardLease
	if err := json.Unmarshal([]byte(body), &lease); err != nil {
		log.Fatalf("decode lease: %v", err)
	}

	// Force one epoch advance if starting from 1 so stale-epoch injection uses a realistic prior epoch.
	if lease.LeaseEpoch < 2 {
		time.Sleep(10 * time.Millisecond)
		st2, b2 := postJSON(ctx, *cpURL+"/v1/leases/acquire", map[string]any{
			"pool_shard_id": *shardID, "pool_id": *poolID, "owner_id": "loadgen-a", "ttl_ms": 15000,
		})
		if st2 == http.StatusOK {
			_ = json.Unmarshal([]byte(b2), &lease)
		}
	}
	// Ensure commit-gate has synced this exact epoch.
	postJSON(ctx, *gateURL+"/v1/shards/epoch", map[string]any{
		"PoolShardID": lease.PoolShardID,
		"LeaseEpoch":  lease.LeaseEpoch,
		"ConfigEpoch": lease.ConfigEpoch,
		"OwnerID":     lease.OwnerID,
		"Status":      lease.Status,
	})

	start := time.Now()
	filter := matcher.NewLifecycleFilter(5 * time.Minute)
	queue := matcher.NewShardQueue()

	var (
		joinsSent       atomic.Int64
		dupsSent        atomic.Int64
		cancelsSent     atomic.Int64
		staleRejected   atomic.Int64
		overlapRejected atomic.Int64
		committed       atomic.Int64
		finalized       atomic.Int64
		declined        atomic.Int64
	)

	type ticketInfo struct {
		id       string
		partyID  string
		playerID string
		mmr      int
		enqueued time.Time
	}
	tickets := make([]ticketInfo, 0, *totalJoins)

	// Generate skewed MMR tickets (bimodal mid-bracket + sparse high tail).
	for i := 0; i < *totalJoins; i++ {
		mmr := skewedMMR(rng)
		tid := fmt.Sprintf("t-%05d", i)
		pid := fmt.Sprintf("party-%05d", i)
		player := fmt.Sprintf("p-%05d", i)
		enq := time.Now().UTC().Add(-time.Duration(rng.Intn(3000)) * time.Millisecond)
		tickets = append(tickets, ticketInfo{id: tid, partyID: pid, playerID: player, mmr: mmr, enqueued: enq})

		// Cancel-before-join race for half of cancelled tickets.
		preCancel := rng.Intn(100) < *cancelPct && i%2 == 0
		if preCancel {
			cancelsSent.Add(1)
			filter.RecordCancel("cancel:"+tid, tid, time.Now().UTC())
		}

		joinKey := "join:" + tid
		if filter.AllowJoin(joinKey, tid, time.Now().UTC()) {
			st, _ := postJSON(ctx, *gateURL+"/v1/tickets/join", map[string]any{
				"IdempotencyKey": joinKey, "TicketID": tid, "PartyID": pid,
				"PoolID": *poolID, "PoolShardID": *shardID, "MMR": mmr, "Region": "na-east",
				"PlayerIDs": []string{player}, "EnqueuedAt": enq,
			})
			if st == http.StatusOK {
				joinsSent.Add(1)
				queue.Upsert(matcher.Candidate{
					TicketID: tid, PartyID: pid, PoolID: *poolID, PoolShardID: *shardID,
					MMR: mmr, Version: 1, PlayerIDs: []string{player}, EnqueuedAt: enq,
				})
			}
		}

		// Duplicate join injection.
		if rng.Intn(100) < *dupPct {
			dupsSent.Add(1)
			if filter.AllowJoin(joinKey, tid, time.Now().UTC()) {
				log.Fatalf("lifecycle filter failed to block duplicate %s", joinKey)
			}
			// Also send duplicate directly to commit-gate to verify DB idempotency.
			postJSON(ctx, *gateURL+"/v1/tickets/join", map[string]any{
				"IdempotencyKey": joinKey, "TicketID": tid, "PartyID": pid,
				"PoolID": *poolID, "PoolShardID": *shardID, "MMR": mmr, "Region": "na-east",
				"PlayerIDs": []string{player}, "EnqueuedAt": enq,
			})
		}

		// Post-join cancel injection.
		if !preCancel && rng.Intn(100) < *cancelPct {
			cancelsSent.Add(1)
			queue.Remove(tid)
			postJSON(ctx, *gateURL+"/v1/tickets/cancel", map[string]any{
				"IdempotencyKey": "cancel:" + tid, "TicketID": tid, "PartyID": pid,
			})
		}
	}

	// Inject stale-epoch proposals simulating a resumed paused worker (epoch - 1).
	for i := 0; i < *staleInject && i*2+1 < len(tickets); i++ {
		a, b := tickets[i*2], tickets[i*2+1]
		st, _ := postJSON(ctx, *gateURL+"/v1/proposals/commit", events.MatchProposedPayload{
			ProposalID: "stale-" + uuid.NewString(), PoolID: *poolID, PoolShardID: *shardID,
			LeaseEpoch: lease.LeaseEpoch - 1, ConfigEpoch: lease.ConfigEpoch,
			Members: []events.ProposalMember{
				{TicketID: a.id, TicketVersion: 1, PlayerID: a.playerID, Team: 0},
				{TicketID: b.id, TicketVersion: 1, PlayerID: b.playerID, Team: 1},
			},
		})
		if st == http.StatusConflict {
			staleRejected.Add(1)
		}
	}

	// Form matches across the live queue with concurrent overlap races.
	rule := matcher.ExpansionRule{TeamSize: 1, BaseMMRSpread: 120, SpreadSlopePerSec: 120}
	props := queue.FormProposals(*poolID, *shardID, lease.LeaseEpoch, lease.ConfigEpoch, rule, time.Now().UTC().Add(15*time.Second))

	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for idx, p := range props {
		// For first overlapInject proposals, race two conflicting commits concurrently.
		if idx < *overlapInject {
			wg.Add(1)
			go func(base events.MatchProposedPayload) {
				defer wg.Done()
				race := base
				race.ProposalID = "overlap-" + uuid.NewString()
				st, _ := postJSON(ctx, *gateURL+"/v1/proposals/commit", race)
				if st == http.StatusConflict {
					overlapRejected.Add(1)
				}
			}(p)
		}

		sem <- struct{}{}
		wg.Add(1)
		go func(prop events.MatchProposedPayload) {
			defer wg.Done()
			defer func() { <-sem }()
			st, resp := postJSON(ctx, *gateURL+"/v1/proposals/commit", prop)
			if st != http.StatusOK {
				if st == http.StatusConflict {
					overlapRejected.Add(1)
				}
				return
			}
			var res struct {
				Committed bool   `json:"Committed"`
				MatchID   string `json:"MatchID"`
			}
			if err := json.Unmarshal([]byte(resp), &res); err != nil || !res.Committed {
				return
			}
			committed.Add(1)

			// Ready-check settlement: decline a configurable slice to exercise requeues.
			if rng.Intn(100) < *declinePct {
				declined.Add(1)
				postJSON(ctx, *gateURL+"/v1/matches/ready", map[string]any{
					"MatchID": res.MatchID, "PlayerID": prop.Members[0].PlayerID, "Accepted": true,
				})
				postJSON(ctx, *gateURL+"/v1/matches/ready", map[string]any{
					"MatchID": res.MatchID, "PlayerID": prop.Members[1].PlayerID, "Accepted": false,
				})
				return
			}
			for _, m := range prop.Members {
				postJSON(ctx, *gateURL+"/v1/matches/ready", map[string]any{
					"MatchID": res.MatchID, "PlayerID": m.PlayerID, "Accepted": true,
				})
			}
			finalized.Add(1)
		}(p)
	}
	wg.Wait()

	elapsed := time.Since(start)
	summary := map[string]any{
		"elapsed_ms":        elapsed.Milliseconds(),
		"joins_accepted":    joinsSent.Load(),
		"dups_injected":     dupsSent.Load(),
		"dedup_hits":        filter.DedupHits.Load(),
		"tombstone_hits":    filter.TombstoneHits.Load(),
		"cancels_injected":  cancelsSent.Load(),
		"stale_rejected":    staleRejected.Load(),
		"overlap_rejected":  overlapRejected.Load(),
		"matches_committed": committed.Load(),
		"matches_finalized": finalized.Load(),
		"matches_declined":  declined.Load(),
		"lease_epoch":       lease.LeaseEpoch,
		"config_epoch":      lease.ConfigEpoch,
	}
	out, _ := json.MarshalIndent(summary, "", "  ")
	fmt.Println(string(out))
}

func skewedMMR(rng *rand.Rand) int {
	// 85% clustered around 1200-1700 (hot bracket), 15% sparse high tail (2000-2900).
	if rng.Float64() < 0.85 {
		return int(math.Round(1450 + rng.NormFloat64()*140))
	}
	return 2000 + rng.Intn(900)
}

func postJSON(ctx context.Context, url string, payload any) (int, string) {
	raw, _ := json.Marshal(payload)
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return 0, err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.String()
}
