//go:build integration

package commitgate_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Onni345/matchplane/internal/commitgate"
	"github.com/Onni345/matchplane/internal/events"
)

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://matchplane:matchplane@localhost:5432/matchplane?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	db.SetMaxOpenConns(24)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping db: %v", err)
	}
	resetTables(t, db)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func resetTables(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.Exec(`TRUNCATE audit_log, processed_events, active_player_claims, match_members, matches, ticket_players, tickets, shard_fence RESTART IDENTITY CASCADE`)
	if err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

func TestFencingRejectsStaleAndFutureEpochs(t *testing.T) {
	db := openTestDB(t)
	g := commitgate.New(db)
	ctx := context.Background()

	advanced, err := g.RegisterShardEpoch(ctx, commitgate.ShardEpochInput{
		PoolShardID: "na-gold-0",
		LeaseEpoch:  5,
		ConfigEpoch: 2,
		OwnerID:     "worker-a",
		Status:      commitgate.ShardActive,
	})
	if err != nil || !advanced {
		t.Fatalf("expected shard epoch advance, got advanced=%v err=%v", advanced, err)
	}

	// Regressing epoch must be ignored.
	advanced, err = g.RegisterShardEpoch(ctx, commitgate.ShardEpochInput{
		PoolShardID: "na-gold-0",
		LeaseEpoch:  4,
		ConfigEpoch: 2,
		OwnerID:     "worker-old",
		Status:      commitgate.ShardActive,
	})
	if err != nil || advanced {
		t.Fatalf("expected stale epoch ignored, got advanced=%v err=%v", advanced, err)
	}

	joinPair(t, g, "t-1", "p-1", "na-gold-0")
	joinPair(t, g, "t-2", "p-2", "na-gold-0")

	staleRes, err := g.CommitProposal(ctx, proposal("prop-stale", "na-gold-0", 4, 2, "t-1", "p-1", "t-2", "p-2"), "m-stale")
	if err != nil || staleRes.Committed || staleRes.Reason != commitgate.AbortStaleLeaseEpoch {
		t.Fatalf("expected stale_lease_epoch abort, got %+v err=%v", staleRes, err)
	}

	futureRes, err := g.CommitProposal(ctx, proposal("prop-future", "na-gold-0", 6, 2, "t-1", "p-1", "t-2", "p-2"), "m-future")
	if err != nil || futureRes.Committed || futureRes.Reason != commitgate.AbortUnknownFutureEpoch {
		t.Fatalf("expected unknown_future_epoch abort, got %+v err=%v", futureRes, err)
	}

	okRes, err := g.CommitProposal(ctx, proposal("prop-ok", "na-gold-0", 5, 2, "t-1", "p-1", "t-2", "p-2"), "m-ok")
	if err != nil || !okRes.Committed {
		t.Fatalf("expected commit success, got %+v err=%v", okRes, err)
	}

	// Replay same proposal_id is idempotent.
	dupRes, err := g.CommitProposal(ctx, proposal("prop-ok", "na-gold-0", 5, 2, "t-1", "p-1", "t-2", "p-2"), "m-ok-retry")
	if err != nil || !dupRes.Committed || !dupRes.Duplicate || dupRes.MatchID != "m-ok" {
		t.Fatalf("expected idempotent duplicate commit, got %+v err=%v", dupRes, err)
	}
}

func TestConcurrentOverlappingProposalsNoDoubleBooking(t *testing.T) {
	db := openTestDB(t)
	g := commitgate.New(db)
	ctx := context.Background()

	_, err := g.RegisterShardEpoch(ctx, commitgate.ShardEpochInput{
		PoolShardID: "na-gold-0",
		LeaseEpoch:  1,
		ConfigEpoch: 1,
		OwnerID:     "worker-a",
	})
	if err != nil {
		t.Fatal(err)
	}

	// 10 overlapping proposals all include t-0/p-0 paired with different opponents.
	joinPair(t, g, "t-0", "p-0", "na-gold-0")
	for i := 1; i <= 10; i++ {
		joinPair(t, g, fmt.Sprintf("t-%d", i), fmt.Sprintf("p-%d", i), "na-gold-0")
	}

	var commits atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 1; i <= 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			prop := proposal(fmt.Sprintf("prop-%d", i), "na-gold-0", 1, 1, "t-0", "p-0", fmt.Sprintf("t-%d", i), fmt.Sprintf("p-%d", i))
			if i%2 == 0 {
				// Reverse member order to exercise deadlock-free lock sorting.
				prop.Members[0], prop.Members[1] = prop.Members[1], prop.Members[0]
			}
			res, err := g.CommitProposal(ctx, prop, fmt.Sprintf("m-%d", i))
			if err != nil {
				t.Errorf("proposal %d error: %v", i, err)
				return
			}
			if res.Committed {
				commits.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if got := commits.Load(); got != 1 {
		t.Fatalf("expected exactly 1 commit under overlap race, got %d", got)
	}
}

func TestCancelVsCommitAndPartialReadyCheckRequeue(t *testing.T) {
	db := openTestDB(t)
	g := commitgate.New(db)
	ctx := context.Background()

	_, _ = g.RegisterShardEpoch(ctx, commitgate.ShardEpochInput{
		PoolShardID: "na-gold-0", LeaseEpoch: 1, ConfigEpoch: 1, OwnerID: "worker-a",
	})

	enqueued := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	_, err := g.JoinTicket(ctx, commitgate.JoinInput{
		IdempotencyKey: "j-a", TicketID: "t-a", PartyID: "pa", PoolID: "ranked-1v1",
		PoolShardID: "na-gold-0", MMR: 1500, Region: "na-east", PlayerIDs: []string{"p-a"}, EnqueuedAt: enqueued,
	})
	if err != nil {
		t.Fatal(err)
	}
	joinPair(t, g, "t-b", "p-b", "na-gold-0")

	// Commit match, then cancel must be rejected as already_reserved.
	res, err := g.CommitProposal(ctx, proposal("p-rc", "na-gold-0", 1, 1, "t-a", "p-a", "t-b", "p-b"), "m-rc")
	if err != nil || !res.Committed {
		t.Fatalf("commit failed: %+v %v", res, err)
	}
	cancelRes, err := g.CancelTicket(ctx, commitgate.CancelInput{IdempotencyKey: "c-a", TicketID: "t-a", PartyID: "pa"})
	if err != nil || cancelRes.Cancelled || cancelRes.Reason != "already_reserved" {
		t.Fatalf("expected already_reserved cancel rejection, got %+v err=%v", cancelRes, err)
	}

	// p-a accepts, p-b declines -> t-a requeues with original enqueued_at preserved.
	if _, err := g.RespondReadyCheck(ctx, commitgate.ReadyCheckInput{MatchID: "m-rc", PlayerID: "p-a", Accepted: true}); err != nil {
		t.Fatal(err)
	}
	rcRes, err := g.RespondReadyCheck(ctx, commitgate.ReadyCheckInput{MatchID: "m-rc", PlayerID: "p-b", Accepted: false})
	if err != nil || !rcRes.Aborted || len(rcRes.Requeued) != 1 || len(rcRes.TimedOutTicket) != 1 {
		t.Fatalf("unexpected ready check abort result: %+v err=%v", rcRes, err)
	}
	if rcRes.Requeued[0].TicketID != "t-a" || !rcRes.Requeued[0].EnqueuedAt.Equal(enqueued) {
		t.Fatalf("expected t-a requeued preserving enqueued_at=%v, got %+v", enqueued, rcRes.Requeued[0])
	}
}

func joinPair(t *testing.T, g *commitgate.Gate, ticketID, playerID, shardID string) {
	t.Helper()
	_, err := g.JoinTicket(context.Background(), commitgate.JoinInput{
		IdempotencyKey: "join:" + ticketID,
		TicketID:       ticketID,
		PartyID:        "party:" + ticketID,
		PoolID:         "ranked-1v1",
		PoolShardID:    shardID,
		MMR:            1500,
		Region:         "na-east",
		PlayerIDs:      []string{playerID},
	})
	if err != nil {
		t.Fatalf("join %s: %v", ticketID, err)
	}
}

func proposal(propID, shardID string, leaseEpoch, cfgEpoch int64, t1, p1, t2, p2 string) events.MatchProposedPayload {
	return events.MatchProposedPayload{
		ProposalID:  propID,
		PoolID:      "ranked-1v1",
		PoolShardID: shardID,
		LeaseEpoch:  leaseEpoch,
		ConfigEpoch: cfgEpoch,
		Members: []events.ProposalMember{
			{TicketID: t1, TicketVersion: 1, PlayerID: p1, Team: 0},
			{TicketID: t2, TicketVersion: 1, PlayerID: p2, Team: 1},
		},
	}
}
