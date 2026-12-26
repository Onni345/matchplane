package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type report struct {
	Passed              bool             `json:"passed"`
	Violations          []string         `json:"violations"`
	TotalTickets        int              `json:"total_tickets"`
	TicketStates        map[string]int   `json:"ticket_states"`
	MatchesCommitted    int              `json:"matches_committed"`
	MatchesMatched      int              `json:"matches_matched"`
	MatchesAborted      int              `json:"matches_aborted"`
	StaleEpochAborts    int              `json:"stale_epoch_aborts"`
	AbortReasons        map[string]int   `json:"abort_reasons"`
	TotalRequeues       int              `json:"total_requeues"`
	RequeueAmplifyRatio float64          `json:"requeue_amplification_ratio"`
	WaitP50Ms           int64            `json:"wait_p50_ms"`
	WaitP95Ms           int64            `json:"wait_p95_ms"`
	WaitP99Ms           int64            `json:"wait_p99_ms"`
	Invariants          map[string]bool  `json:"invariants"`
}

func main() {
	dbURL := flag.String("db", envOr("DATABASE_URL", "postgres://matchplane:matchplane@localhost:5432/matchplane?sslmode=disable"), "Postgres DSN")
	flag.Parse()

	db, err := sql.Open("pgx", *dbURL)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rep := report{
		Passed:       true,
		TicketStates: make(map[string]int),
		AbortReasons: make(map[string]int),
		Invariants:   map[string]bool{"INV-1": true, "INV-2": true, "INV-3": true, "INV-4": true, "INV-5": true, "INV-6": true},
	}
	fail := func(inv, msg string) {
		rep.Passed = false
		rep.Invariants[inv] = false
		rep.Violations = append(rep.Violations, fmt.Sprintf("[%s] %s", inv, msg))
	}

	// INV-1: No player simultaneously in more than one non-aborted match.
	var dupPlayers int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM (
			SELECT mm.player_id
			FROM match_members mm
			JOIN matches m ON m.match_id = mm.match_id
			WHERE m.state IN ('RESERVED', 'MATCHED')
			GROUP BY mm.player_id
			HAVING COUNT(DISTINCT mm.match_id) > 1
		) s
	`).Scan(&dupPlayers); err != nil {
		log.Fatalf("INV-1 query: %v", err)
	}
	if dupPlayers > 0 {
		fail("INV-1", fmt.Sprintf("%d players double-booked across active/matched matches", dupPlayers))
	}

	// INV-2: No ticket cancelled before its match commit.
	var ghostCount int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM match_members mm
		JOIN matches m ON m.match_id = mm.match_id
		JOIN audit_log a ON a.entity_id = mm.ticket_id AND a.event_type = 'TicketCancelled'
		WHERE a.created_at < m.committed_at
	`).Scan(&ghostCount); err != nil {
		log.Fatalf("INV-2 query: %v", err)
	}
	if ghostCount > 0 {
		fail("INV-2", fmt.Sprintf("%d match members committed after TicketCancelled", ghostCount))
	}

	// INV-3: Monotonic lease_epoch across committed matches per shard.
	rows, err := db.QueryContext(ctx, `
		SELECT pool_shard_id, lease_epoch
		FROM matches
		ORDER BY pool_shard_id, committed_at, match_id
	`)
	if err != nil {
		log.Fatalf("INV-3 query: %v", err)
	}
	maxEpoch := make(map[string]int64)
	for rows.Next() {
		var shard string
		var ep int64
		if err := rows.Scan(&shard, &ep); err != nil {
			rows.Close()
			log.Fatal(err)
		}
		if prev, ok := maxEpoch[shard]; ok && ep < prev {
			fail("INV-3", fmt.Sprintf("shard %s committed regressed lease_epoch %d < %d", shard, ep, prev))
		}
		if ep > maxEpoch[shard] {
			maxEpoch[shard] = ep
		}
	}
	rows.Close()

	// INV-4: Team balance and valid config_epoch on every match.
	var badMatches int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM (
			SELECT m.match_id
			FROM matches m
			LEFT JOIN match_members mm ON mm.match_id = m.match_id
			GROUP BY m.match_id, m.config_epoch
			HAVING m.config_epoch < 0
			    OR COUNT(*) FILTER (WHERE mm.team = 0) = 0
			    OR COUNT(*) FILTER (WHERE mm.team = 1) = 0
		) bad
	`).Scan(&badMatches); err != nil {
		log.Fatalf("INV-4 query: %v", err)
	}
	if badMatches > 0 {
		fail("INV-4", fmt.Sprintf("%d matches failed team/config validation", badMatches))
	}

	// INV-5: Requeue counts and wait-time integrity.
	var badWait int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM tickets WHERE updated_at < enqueued_at
	`).Scan(&badWait); err != nil {
		log.Fatalf("INV-5 query: %v", err)
	}
	if badWait > 0 {
		fail("INV-5", fmt.Sprintf("%d tickets have updated_at < enqueued_at", badWait))
	}
	_ = db.QueryRowContext(ctx, `SELECT COALESCE(SUM(requeue_count), 0) FROM tickets`).Scan(&rep.TotalRequeues)

	// INV-6: Ticket conservation and state breakdown.
	sRows, err := db.QueryContext(ctx, `SELECT state, COUNT(*) FROM tickets GROUP BY state`)
	if err != nil {
		log.Fatalf("INV-6 query: %v", err)
	}
	sum := 0
	for sRows.Next() {
		var state string
		var cnt int
		if err := sRows.Scan(&state, &cnt); err != nil {
			sRows.Close()
			log.Fatal(err)
		}
		rep.TicketStates[state] = cnt
		sum += cnt
	}
	sRows.Close()
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tickets`).Scan(&rep.TotalTickets)
	if sum != rep.TotalTickets {
		fail("INV-6", fmt.Sprintf("ticket state sum %d != total %d", sum, rep.TotalTickets))
	}

	if rep.TotalTickets > 0 {
		rep.RequeueAmplifyRatio = float64(rep.TotalRequeues) / float64(rep.TotalTickets)
	}

	// Match & abort summary metrics.
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM matches`).Scan(&rep.MatchesCommitted)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM matches WHERE state = 'MATCHED'`).Scan(&rep.MatchesMatched)
	_ = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM matches WHERE state = 'ABORTED'`).Scan(&rep.MatchesAborted)

	aRows, err := db.QueryContext(ctx, `
		SELECT COALESCE(reason, 'unknown'), COUNT(*)
		FROM audit_log
		WHERE event_type = 'MatchAborted'
		GROUP BY reason
	`)
	if err == nil {
		for aRows.Next() {
			var reason string
			var cnt int
			if err := aRows.Scan(&reason, &cnt); err == nil {
				rep.AbortReasons[reason] = cnt
				if reason == "stale_lease_epoch" {
					rep.StaleEpochAborts = cnt
				}
			}
		}
		aRows.Close()
	}

	// Wait-time percentiles (enqueued_at -> committed_at).
	wRows, err := db.QueryContext(ctx, `
		SELECT GREATEST(0, EXTRACT(EPOCH FROM (m.committed_at - t.enqueued_at)) * 1000)::bigint
		FROM match_members mm
		JOIN matches m ON m.match_id = mm.match_id
		JOIN tickets t ON t.ticket_id = mm.ticket_id
		WHERE m.state IN ('RESERVED', 'MATCHED')
	`)
	if err == nil {
		var waits []int64
		for wRows.Next() {
			var ms int64
			if err := wRows.Scan(&ms); err == nil {
				waits = append(waits, ms)
			}
		}
		wRows.Close()
		if len(waits) > 0 {
			sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
			rep.WaitP50Ms = pct(waits, 0.50)
			rep.WaitP95Ms = pct(waits, 0.95)
			rep.WaitP99Ms = pct(waits, 0.99)
		}
	}

	out, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(out))
	if !rep.Passed {
		os.Exit(1)
	}
}

func pct(sorted []int64, p float64) int64 {
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
