package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Onni345/matchplane/internal/controlplane"
	"github.com/Onni345/matchplane/internal/events"
	"github.com/Onni345/matchplane/internal/matcher"
)

func main() {
	var (
		workerID   = flag.String("id", "worker-1", "Worker ID")
		poolID     = flag.String("pool", "ranked-1v1", "Pool ID")
		shardID    = flag.String("shard", "na-gold-0", "Pool shard ID")
		cpURLs     = flag.String("control-plane", "http://127.0.0.1:8091", "Comma-separated control-plane HTTP URLs")
		gateURL    = flag.String("commit-gate", "http://127.0.0.1:8081", "Commit-gate HTTP base URL")
		brokers    = flag.String("kafka", "localhost:9092", "Comma-separated Kafka brokers")
		leaseTTL   = flag.Duration("lease-ttl", 2*time.Second, "Shard lease TTL")
		teamSize   = flag.Int("team-size", 1, "Team size")
		baseSpread = flag.Int("base-spread", 120, "Initial MMR spread")
		slope      = flag.Int("spread-slope", 30, "MMR spread growth per second waited")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cpList := splitCSV(*cpURLs)
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(splitCSV(*brokers)...),
		kgo.ConsumerGroup(fmt.Sprintf("matcher-%s", *shardID)),
		kgo.ConsumeTopics("mm.commands.v1", "mm.requeue.v1"),
	)
	if err != nil {
		log.Fatalf("kafka consumer: %v", err)
	}
	defer consumer.Close()

	filter := matcher.NewLifecycleFilter(5 * time.Minute)
	queue := matcher.NewShardQueue()

	var (
		mu    sync.RWMutex
		lease controlplane.ShardLease
		held  bool
	)

	// Lease acquisition and renewal loop against Raft control plane.
	go func() {
		ticker := time.NewTicker(*leaseTTL / 3)
		defer ticker.Stop()
		for {
			mu.RLock()
			cur := lease
			isHeld := held
			mu.RUnlock()

			var next controlplane.ShardLease
			var err error
			if !isHeld {
				next, err = acquireLease(ctx, cpList, *shardID, *poolID, *workerID, *leaseTTL)
			} else {
				next, err = renewLease(ctx, cpList, *shardID, *workerID, cur.LeaseEpoch, *leaseTTL)
				if err != nil {
					next, err = acquireLease(ctx, cpList, *shardID, *poolID, *workerID, *leaseTTL)
				}
			}

			mu.Lock()
			if err != nil {
				held = false
			} else {
				lease = next
				held = true
			}
			mu.Unlock()

			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	// Match formation loop emitting fenced proposals to commit-gate.
	rule := matcher.ExpansionRule{TeamSize: *teamSize, BaseMMRSpread: *baseSpread, SpreadSlopePerSec: *slope}
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				mu.RLock()
				cur := lease
				isHeld := held
				mu.RUnlock()
				if !isHeld || cur.Status != controlplane.ShardActive {
					continue
				}
				props := queue.FormProposals(*poolID, *shardID, cur.LeaseEpoch, cur.ConfigEpoch, rule, time.Now().UTC())
				for _, p := range props {
					status, body := postJSON(ctx, *gateURL+"/v1/proposals/commit", p)
					if status == http.StatusConflict {
						log.Printf("[%s] proposal aborted (epoch=%d): %s", *workerID, cur.LeaseEpoch, body)
					}
				}
			}
		}
	}()

	log.Printf("matcher %s watching shard=%s pool=%s", *workerID, *shardID, *poolID)
	for {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			if rec.Topic == "mm.requeue.v1" {
				var rq struct {
					TicketID    string    `json:"ticket_id"`
					PoolShardID string    `json:"pool_shard_id"`
					Version     int64     `json:"version"`
					EnqueuedAt  time.Time `json:"enqueued_at"`
				}
				if err := json.Unmarshal(rec.Value, &rq); err == nil && rq.PoolShardID == *shardID {
					queue.Upsert(matcher.Candidate{
						TicketID:    rq.TicketID,
						PoolID:      *poolID,
						PoolShardID: rq.PoolShardID,
						Version:     rq.Version,
						EnqueuedAt:  rq.EnqueuedAt,
					})
				}
				return
			}

			var env events.Envelope
			if err := json.Unmarshal(rec.Value, &env); err != nil {
				return
			}
			now := time.Now().UTC()
			switch env.EventType {
			case events.EventJoinRequested:
				var j events.JoinPayload
				if err := env.DecodePayload(&j); err != nil || j.PoolShardID != *shardID {
					return
				}
				if !filter.AllowJoin(env.IdempotencyKey, j.TicketID, now) {
					return
				}
				postJSON(ctx, *gateURL+"/v1/tickets/join", map[string]any{
					"IdempotencyKey": env.IdempotencyKey,
					"TicketID":       j.TicketID,
					"PartyID":        j.PartyID,
					"PoolID":         j.PoolID,
					"PoolShardID":    j.PoolShardID,
					"MMR":            j.MMR,
					"Region":         j.Region,
					"PlayerIDs":      j.PlayerIDs,
					"EnqueuedAt":     time.UnixMilli(env.EventTimeMs).UTC(),
				})
				queue.Upsert(matcher.Candidate{
					TicketID:    j.TicketID,
					PartyID:     j.PartyID,
					PoolID:      j.PoolID,
					PoolShardID: j.PoolShardID,
					MMR:         j.MMR,
					Version:     1,
					PlayerIDs:   j.PlayerIDs,
					EnqueuedAt:  time.UnixMilli(env.EventTimeMs).UTC(),
				})
			case events.EventCancelRequest:
				var c events.CancelPayload
				if err := env.DecodePayload(&c); err != nil {
					return
				}
				if !filter.RecordCancel(env.IdempotencyKey, c.TicketID, now) {
					return
				}
				queue.Remove(c.TicketID)
				postJSON(ctx, *gateURL+"/v1/tickets/cancel", map[string]any{
					"IdempotencyKey": env.IdempotencyKey,
					"TicketID":       c.TicketID,
					"PartyID":        c.PartyID,
				})
			}
		})
	}
}

func acquireLease(ctx context.Context, cpURLs []string, shardID, poolID, ownerID string, ttl time.Duration) (controlplane.ShardLease, error) {
	var lastErr error
	for _, base := range cpURLs {
		status, body := postJSON(ctx, strings.TrimRight(base, "/")+"/v1/leases/acquire", map[string]any{
			"pool_shard_id": shardID,
			"pool_id":       poolID,
			"owner_id":      ownerID,
			"ttl_ms":        ttl.Milliseconds(),
		})
		if status == http.StatusOK {
			var lease controlplane.ShardLease
			if err := json.Unmarshal([]byte(body), &lease); err == nil {
				return lease, nil
			}
		}
		lastErr = fmt.Errorf("%s returned %d: %s", base, status, body)
	}
	return controlplane.ShardLease{}, lastErr
}

func renewLease(ctx context.Context, cpURLs []string, shardID, ownerID string, epoch int64, ttl time.Duration) (controlplane.ShardLease, error) {
	var lastErr error
	for _, base := range cpURLs {
		status, body := postJSON(ctx, strings.TrimRight(base, "/")+"/v1/leases/renew", map[string]any{
			"pool_shard_id":  shardID,
			"owner_id":       ownerID,
			"expected_epoch": epoch,
			"ttl_ms":         ttl.Milliseconds(),
		})
		if status == http.StatusOK {
			var lease controlplane.ShardLease
			if err := json.Unmarshal([]byte(body), &lease); err == nil {
				return lease, nil
			}
		}
		lastErr = fmt.Errorf("%s returned %d: %s", base, status, body)
	}
	return controlplane.ShardLease{}, lastErr
}

func postJSON(ctx context.Context, url string, payload any) (int, string) {
	raw, _ := json.Marshal(payload)
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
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
	return resp.StatusCode, strings.TrimSpace(buf.String())
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
