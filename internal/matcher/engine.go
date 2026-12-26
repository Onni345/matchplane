package matcher

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Onni345/matchplane/internal/events"
)

// ExpansionRule controls how allowable MMR spread grows with ticket wait time.
type ExpansionRule struct {
	TeamSize          int
	BaseMMRSpread     int
	SpreadSlopePerSec int
}

func (r ExpansionRule) MaxSpread(wait time.Duration) int {
	secs := int(wait.Seconds())
	if secs < 0 {
		secs = 0
	}
	return r.BaseMMRSpread + r.SpreadSlopePerSec*secs
}

// LifecycleFilter implements Stage 1 (keyed conceptually by party_id):
// idempotency deduplication and cancel tombstones for cancel-before-join races.
type LifecycleFilter struct {
	mu            sync.Mutex
	seenKeys      map[string]int64
	tombstones    map[string]int64
	ttl           time.Duration
	DedupHits     atomic.Int64
	TombstoneHits atomic.Int64
}

func NewLifecycleFilter(ttl time.Duration) *LifecycleFilter {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &LifecycleFilter{
		seenKeys:   make(map[string]int64),
		tombstones: make(map[string]int64),
		ttl:        ttl,
	}
}

func (l *LifecycleFilter) AllowJoin(idempotencyKey, ticketID string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	nowMs := now.UnixMilli()
	l.gcLocked(nowMs)

	if _, dup := l.seenKeys[idempotencyKey]; dup {
		l.DedupHits.Add(1)
		return false
	}
	l.seenKeys[idempotencyKey] = nowMs + l.ttl.Milliseconds()

	if _, cancelled := l.tombstones[ticketID]; cancelled {
		l.TombstoneHits.Add(1)
		return false
	}
	return true
}

func (l *LifecycleFilter) RecordCancel(idempotencyKey, ticketID string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	nowMs := now.UnixMilli()
	l.gcLocked(nowMs)

	if _, dup := l.seenKeys[idempotencyKey]; dup {
		l.DedupHits.Add(1)
		return false
	}
	l.seenKeys[idempotencyKey] = nowMs + l.ttl.Milliseconds()
	l.tombstones[ticketID] = nowMs + l.ttl.Milliseconds()
	return true
}

func (l *LifecycleFilter) gcLocked(nowMs int64) {
	if len(l.seenKeys) > 10000 {
		for k, exp := range l.seenKeys {
			if nowMs >= exp {
				delete(l.seenKeys, k)
			}
		}
	}
	if len(l.tombstones) > 10000 {
		for k, exp := range l.tombstones {
			if nowMs >= exp {
				delete(l.tombstones, k)
			}
		}
	}
}

// Candidate represents an active searching ticket inside a single shard matcher.
type Candidate struct {
	TicketID    string
	PartyID     string
	PoolID      string
	PoolShardID string
	MMR         int
	Version     int64
	PlayerIDs   []string
	EnqueuedAt  time.Time
}

// ShardQueue implements Stage 2 (keyed by pool_shard_id): maintains active
// candidates ordered by wait time and forms MMR-balanced two-team proposals.
type ShardQueue struct {
	mu         sync.Mutex
	candidates map[string]Candidate
}

func NewShardQueue() *ShardQueue {
	return &ShardQueue{candidates: make(map[string]Candidate)}
}

func (q *ShardQueue) Upsert(c Candidate) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if prev, ok := q.candidates[c.TicketID]; ok && prev.Version > c.Version {
		return
	}
	q.candidates[c.TicketID] = c
}

func (q *ShardQueue) Remove(ticketID string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.candidates, ticketID)
}

func (q *ShardQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.candidates)
}

// FormProposals greedily forms balanced two-team match proposals respecting
// each ticket's wait-time expanded MMR spread window.
func (q *ShardQueue) FormProposals(poolID, shardID string, leaseEpoch, configEpoch int64, rule ExpansionRule, now time.Time) []events.MatchProposedPayload {
	q.mu.Lock()
	defer q.mu.Unlock()

	if rule.TeamSize < 1 || len(q.candidates) < 2 {
		return nil
	}

	sorted := make([]Candidate, 0, len(q.candidates))
	for _, c := range q.candidates {
		if c.PoolShardID == shardID {
			sorted = append(sorted, c)
		}
	}
	// Oldest waiting ticket first preserves requeue priority and reduces starvation.
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].EnqueuedAt.Equal(sorted[j].EnqueuedAt) {
			return sorted[i].EnqueuedAt.Before(sorted[j].EnqueuedAt)
		}
		return sorted[i].TicketID < sorted[j].TicketID
	})

	used := make(map[string]bool, len(sorted))
	var proposals []events.MatchProposedPayload

	for i := 0; i < len(sorted); i++ {
		anchor := sorted[i]
		if used[anchor.TicketID] {
			continue
		}
		if len(anchor.PlayerIDs) > rule.TeamSize {
			continue
		}

		maxSpread := rule.MaxSpread(now.Sub(anchor.EnqueuedAt))
		team0 := []Candidate{anchor}
		team1 := []Candidate{}
		size0 := len(anchor.PlayerIDs)
		size1 := 0

		for j := i + 1; j < len(sorted); j++ {
			cand := sorted[j]
			if used[cand.TicketID] {
				continue
			}
			diff := anchor.MMR - cand.MMR
			if diff < 0 {
				diff = -diff
			}
			if diff > maxSpread {
				continue
			}
			partyLen := len(cand.PlayerIDs)
			// Place party onto the smaller eligible team to keep teams balanced.
			if size1 < size0 && size1+partyLen <= rule.TeamSize {
				team1 = append(team1, cand)
				size1 += partyLen
			} else if size0+partyLen <= rule.TeamSize {
				team0 = append(team0, cand)
				size0 += partyLen
			} else if size1+partyLen <= rule.TeamSize {
				team1 = append(team1, cand)
				size1 += partyLen
			}
			if size0 == rule.TeamSize && size1 == rule.TeamSize {
				break
			}
		}

		if size0 != rule.TeamSize || size1 != rule.TeamSize {
			continue
		}

		members := make([]events.ProposalMember, 0, 2*rule.TeamSize)
		for _, c := range team0 {
			used[c.TicketID] = true
			delete(q.candidates, c.TicketID)
			for _, pid := range c.PlayerIDs {
				members = append(members, events.ProposalMember{
					TicketID: c.TicketID, TicketVersion: c.Version, PlayerID: pid, Team: 0,
				})
			}
		}
		for _, c := range team1 {
			used[c.TicketID] = true
			delete(q.candidates, c.TicketID)
			for _, pid := range c.PlayerIDs {
				members = append(members, events.ProposalMember{
					TicketID: c.TicketID, TicketVersion: c.Version, PlayerID: pid, Team: 1,
				})
			}
		}

		proposals = append(proposals, events.MatchProposedPayload{
			ProposalID:  fmt.Sprintf("prop-%s", uuid.NewString()),
			PoolID:      poolID,
			PoolShardID: shardID,
			LeaseEpoch:  leaseEpoch,
			ConfigEpoch: configEpoch,
			Members:     members,
		})
	}

	return proposals
}
