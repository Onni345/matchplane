package commitgate

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/Onni345/matchplane/internal/events"
)

const DefaultReadyCheckTTL = 15 * time.Second

// Gate enforces linearizable shard fencing, ticket state transitions, and
// single active player claims against PostgreSQL.
type Gate struct {
	db            *sql.DB
	readyCheckTTL time.Duration
	now           func() time.Time
}

func New(db *sql.DB) *Gate {
	return &Gate{
		db:            db,
		readyCheckTTL: DefaultReadyCheckTTL,
		now:           time.Now,
	}
}

func (g *Gate) WithReadyCheckTTL(ttl time.Duration) *Gate {
	if ttl > 0 {
		g.readyCheckTTL = ttl
	}
	return g
}

// RegisterShardEpoch advances shard_fence strictly monotonically.
// Only the control plane (Raft) should call this; proposals never bump epochs.
func (g *Gate) RegisterShardEpoch(ctx context.Context, in ShardEpochInput) (bool, error) {
	if in.PoolShardID == "" {
		return false, errors.New("pool_shard_id is required")
	}
	if in.LeaseEpoch < 0 || in.ConfigEpoch < 0 {
		return false, errors.New("epochs must be non-negative")
	}
	if in.Status == "" {
		in.Status = ShardActive
	}
	if in.Status != ShardActive && in.Status != ShardDraining {
		return false, fmt.Errorf("invalid shard status: %s", in.Status)
	}

	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer rollbackQuietly(tx)

	res, err := tx.ExecContext(ctx, `
		INSERT INTO shard_fence (pool_shard_id, lease_epoch, config_epoch, owner_id, status, updated_at)
		VALUES ($1, $2, $3, $4, $5, now())
		ON CONFLICT (pool_shard_id) DO UPDATE
		SET lease_epoch  = EXCLUDED.lease_epoch,
		    config_epoch = EXCLUDED.config_epoch,
		    owner_id     = EXCLUDED.owner_id,
		    status       = EXCLUDED.status,
		    updated_at   = now()
		WHERE EXCLUDED.lease_epoch > shard_fence.lease_epoch
		   OR (EXCLUDED.lease_epoch = shard_fence.lease_epoch AND EXCLUDED.config_epoch > shard_fence.config_epoch)
		   OR (EXCLUDED.lease_epoch = shard_fence.lease_epoch AND EXCLUDED.config_epoch = shard_fence.config_epoch AND EXCLUDED.status <> shard_fence.status)
	`, in.PoolShardID, in.LeaseEpoch, in.ConfigEpoch, in.OwnerID, string(in.Status))
	if err != nil {
		return false, fmt.Errorf("upsert shard_fence: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}

	eventType := "ShardEpochAdvanced"
	reason := ""
	if affected == 0 {
		eventType = "ShardEpochIgnored"
		reason = "stale_or_unchanged"
	}
	if err := insertAuditTx(ctx, tx, eventType, in.PoolShardID, in.PoolShardID, in.LeaseEpoch, in.ConfigEpoch, reason, map[string]any{
		"owner_id": in.OwnerID,
		"status":   in.Status,
	}); err != nil {
		return false, err
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}
	return affected > 0, nil
}

// JoinTicket inserts a new SEARCHING ticket idempotently.
func (g *Gate) JoinTicket(ctx context.Context, in JoinInput) (JoinResult, error) {
	p := events.JoinPayload{
		TicketID:    in.TicketID,
		PartyID:     in.PartyID,
		PoolID:      in.PoolID,
		PoolShardID: in.PoolShardID,
		MMR:         in.MMR,
		Region:      in.Region,
		PlayerIDs:   in.PlayerIDs,
	}
	if err := p.Validate(); err != nil {
		return JoinResult{}, err
	}
	if in.IdempotencyKey == "" {
		return JoinResult{}, errors.New("idempotency_key is required")
	}
	if in.EnqueuedAt.IsZero() {
		in.EnqueuedAt = g.now().UTC()
	}

	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return JoinResult{}, err
	}
	defer rollbackQuietly(tx)

	inserted, err := claimIdempotencyKey(ctx, tx, in.IdempotencyKey, string(events.EventJoinRequested), in.TicketID)
	if err != nil {
		return JoinResult{}, err
	}
	if !inserted {
		var state string
		err := tx.QueryRowContext(ctx, `SELECT state FROM tickets WHERE ticket_id = $1`, in.TicketID).Scan(&state)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return JoinResult{}, err
		}
		return JoinResult{Duplicate: true, State: state}, tx.Commit()
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO tickets (ticket_id, party_id, pool_id, pool_shard_id, mmr, region, state, version, enqueued_at, requeue_count, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, 'SEARCHING', 1, $7, 0, now())
	`, in.TicketID, in.PartyID, in.PoolID, in.PoolShardID, in.MMR, in.Region, in.EnqueuedAt.UTC()); err != nil {
		return JoinResult{}, fmt.Errorf("insert ticket: %w", err)
	}

	sortedPlayers := sortedCopy(in.PlayerIDs)
	for _, pid := range sortedPlayers {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO ticket_players (ticket_id, player_id) VALUES ($1, $2)
		`, in.TicketID, pid); err != nil {
			return JoinResult{}, fmt.Errorf("insert ticket_player: %w", err)
		}
	}

	if err := insertAuditTx(ctx, tx, string(events.EventTicketActive), in.TicketID, in.PoolShardID, 0, 0, "", map[string]any{
		"party_id":   in.PartyID,
		"mmr":        in.MMR,
		"player_ids": sortedPlayers,
	}); err != nil {
		return JoinResult{}, err
	}

	if err := tx.Commit(); err != nil {
		return JoinResult{}, err
	}
	return JoinResult{State: "SEARCHING"}, nil
}

// CancelTicket transitions a SEARCHING ticket to CANCELLED.
// Once RESERVED into a committed match, cancels are rejected so the player
// must decline ready-check rather than violating cancel/commit ordering.
func (g *Gate) CancelTicket(ctx context.Context, in CancelInput) (CancelResult, error) {
	p := events.CancelPayload{TicketID: in.TicketID, PartyID: in.PartyID}
	if err := p.Validate(); err != nil {
		return CancelResult{}, err
	}
	if in.IdempotencyKey == "" {
		return CancelResult{}, errors.New("idempotency_key is required")
	}

	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return CancelResult{}, err
	}
	defer rollbackQuietly(tx)

	inserted, err := claimIdempotencyKey(ctx, tx, in.IdempotencyKey, string(events.EventCancelRequest), in.TicketID)
	if err != nil {
		return CancelResult{}, err
	}
	if !inserted {
		var state string
		err := tx.QueryRowContext(ctx, `SELECT state FROM tickets WHERE ticket_id = $1`, in.TicketID).Scan(&state)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return CancelResult{}, err
		}
		return CancelResult{Duplicate: true, Cancelled: state == "CANCELLED", State: state}, tx.Commit()
	}

	var (
		state   string
		version int64
		shardID string
		partyID string
	)
	err = tx.QueryRowContext(ctx, `
		SELECT state, version, pool_shard_id, party_id
		FROM tickets
		WHERE ticket_id = $1
		FOR UPDATE
	`, in.TicketID).Scan(&state, &version, &shardID, &partyID)
	if errors.Is(err, sql.ErrNoRows) {
		if err := insertAuditTx(ctx, tx, "CancelRejected", in.TicketID, "", 0, 0, "ticket_not_found", nil); err != nil {
			return CancelResult{}, err
		}
		if err := tx.Commit(); err != nil {
			return CancelResult{}, err
		}
		return CancelResult{Cancelled: false, Reason: "ticket_not_found"}, nil
	}
	if err != nil {
		return CancelResult{}, fmt.Errorf("lock ticket for cancel: %w", err)
	}
	if partyID != in.PartyID {
		return CancelResult{}, fmt.Errorf("party_id mismatch for ticket %s", in.TicketID)
	}

	if state != "SEARCHING" {
		reason := "already_terminal"
		if state == "RESERVED" {
			reason = "already_reserved"
		}
		if err := insertAuditTx(ctx, tx, "CancelRejected", in.TicketID, shardID, 0, 0, reason, map[string]any{
			"state":   state,
			"version": version,
		}); err != nil {
			return CancelResult{}, err
		}
		if err := tx.Commit(); err != nil {
			return CancelResult{}, err
		}
		return CancelResult{Cancelled: false, State: state, Reason: reason}, nil
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE tickets
		SET state = 'CANCELLED', version = version + 1, updated_at = now()
		WHERE ticket_id = $1 AND state = 'SEARCHING' AND version = $2
	`, in.TicketID, version); err != nil {
		return CancelResult{}, fmt.Errorf("cancel ticket: %w", err)
	}

	if err := insertAuditTx(ctx, tx, string(events.EventTicketCancel), in.TicketID, shardID, 0, 0, "", map[string]any{
		"prev_version": version,
		"new_version":  version + 1,
	}); err != nil {
		return CancelResult{}, err
	}

	if err := tx.Commit(); err != nil {
		return CancelResult{}, err
	}
	return CancelResult{Cancelled: true, State: "CANCELLED"}, nil
}

// CommitProposal validates the shard fencing token and atomically claims all
// referenced tickets and players inside a single Postgres transaction.
// Locks are acquired in sorted ticket_id / player_id order to avoid deadlocks.
func (g *Gate) CommitProposal(ctx context.Context, proposal events.MatchProposedPayload, matchID string) (CommitResult, error) {
	if err := proposal.Validate(); err != nil {
		_ = g.recordAbort(ctx, proposal, AbortInvalidPayload)
		return CommitResult{Reason: AbortInvalidPayload}, err
	}
	if matchID == "" {
		return CommitResult{}, errors.New("match_id is required")
	}

	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return CommitResult{}, err
	}
	defer rollbackQuietly(tx)

	// 1. Idempotency check on proposal_id.
	var existingMatchID, existingState string
	err = tx.QueryRowContext(ctx, `
		SELECT match_id, state FROM matches WHERE proposal_id = $1
	`, proposal.ProposalID).Scan(&existingMatchID, &existingState)
	if err == nil {
		return CommitResult{
			Committed: existingState == "RESERVED" || existingState == "MATCHED",
			Duplicate: true,
			MatchID:   existingMatchID,
		}, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return CommitResult{}, fmt.Errorf("lookup proposal: %w", err)
	}

	// 2. Lock and verify shard fencing epoch and config epoch.
	var (
		fenceLeaseEpoch  int64
		fenceConfigEpoch int64
		fenceStatus      string
	)
	err = tx.QueryRowContext(ctx, `
		SELECT lease_epoch, config_epoch, status
		FROM shard_fence
		WHERE pool_shard_id = $1
		FOR UPDATE
	`, proposal.PoolShardID).Scan(&fenceLeaseEpoch, &fenceConfigEpoch, &fenceStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return g.abortAfterRollback(ctx, tx, proposal, AbortUnknownShard)
	}
	if err != nil {
		return CommitResult{}, fmt.Errorf("lock shard_fence: %w", err)
	}
	if fenceStatus != string(ShardActive) {
		return g.abortAfterRollback(ctx, tx, proposal, AbortShardDraining)
	}
	if proposal.LeaseEpoch < fenceLeaseEpoch {
		return g.abortAfterRollback(ctx, tx, proposal, AbortStaleLeaseEpoch)
	}
	if proposal.LeaseEpoch > fenceLeaseEpoch {
		return g.abortAfterRollback(ctx, tx, proposal, AbortUnknownFutureEpoch)
	}
	if proposal.ConfigEpoch != fenceConfigEpoch {
		return g.abortAfterRollback(ctx, tx, proposal, AbortConfigEpochMismatch)
	}

	// 3. Sort tickets & players deterministically to eliminate lock-order deadlocks.
	expectedVersions, sortedTicketIDs, sortedMembers := indexProposal(proposal.Members)

	// 4. Lock and verify every ticket's shard, state, and exact version.
	ticketSet := make(map[string]struct{}, len(sortedTicketIDs))
	for _, tid := range sortedTicketIDs {
		ticketSet[tid] = struct{}{}
		var (
			shardID string
			state   string
			version int64
		)
		err := tx.QueryRowContext(ctx, `
			SELECT pool_shard_id, state, version
			FROM tickets
			WHERE ticket_id = $1
			FOR UPDATE
		`, tid).Scan(&shardID, &state, &version)
		if errors.Is(err, sql.ErrNoRows) {
			return g.abortAfterRollback(ctx, tx, proposal, AbortTicketNotFound)
		}
		if err != nil {
			return CommitResult{}, fmt.Errorf("lock ticket %s: %w", tid, err)
		}
		if shardID != proposal.PoolShardID {
			return g.abortAfterRollback(ctx, tx, proposal, AbortWrongShard)
		}
		if state != "SEARCHING" {
			return g.abortAfterRollback(ctx, tx, proposal, AbortTicketNotSearching)
		}
		if version != expectedVersions[tid] {
			return g.abortAfterRollback(ctx, tx, proposal, AbortTicketVersionConflict)
		}
	}

	// 5. Verify proposal members exactly match stored ticket_players for each ticket.
	if err := verifyMembership(ctx, tx, sortedTicketIDs, sortedMembers); err != nil {
		if errors.Is(err, errMembershipMismatch) {
			return g.abortAfterRollback(ctx, tx, proposal, AbortPartyMembershipDrift)
		}
		return CommitResult{}, err
	}

	// 6. Create match record.
	readyDeadline := g.now().UTC().Add(g.readyCheckTTL)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO matches (match_id, proposal_id, pool_id, pool_shard_id, lease_epoch, config_epoch, state, ready_deadline_at, committed_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, 'RESERVED', $7, now(), now())
	`, matchID, proposal.ProposalID, proposal.PoolID, proposal.PoolShardID, proposal.LeaseEpoch, proposal.ConfigEpoch, readyDeadline); err != nil {
		return CommitResult{}, fmt.Errorf("insert match: %w", err)
	}

	// 7. Insert match members and claim active_player_claims in sorted player_id order.
	for _, m := range sortedMembers {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO match_members (match_id, ticket_id, ticket_version, player_id, team, ready_state)
			VALUES ($1, $2, $3, $4, $5, 'PENDING')
		`, matchID, m.TicketID, m.TicketVersion, m.PlayerID, m.Team); err != nil {
			return CommitResult{}, fmt.Errorf("insert match_member: %w", err)
		}

		res, err := tx.ExecContext(ctx, `
			INSERT INTO active_player_claims (player_id, ticket_id, match_id, state, claimed_at)
			VALUES ($1, $2, $3, 'RESERVED', now())
			ON CONFLICT (player_id) DO NOTHING
		`, m.PlayerID, m.TicketID, matchID)
		if err != nil {
			return CommitResult{}, fmt.Errorf("claim player %s: %w", m.PlayerID, err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return CommitResult{}, err
		}
		if affected != 1 {
			return g.abortAfterRollback(ctx, tx, proposal, AbortPlayerAlreadyClaimed)
		}
	}

	// 8. Transition tickets atomically using expected version CAS.
	for _, tid := range sortedTicketIDs {
		res, err := tx.ExecContext(ctx, `
			UPDATE tickets
			SET state = 'RESERVED',
			    version = version + 1,
			    active_match_id = $2,
			    updated_at = now()
			WHERE ticket_id = $1 AND state = 'SEARCHING' AND version = $3
		`, tid, matchID, expectedVersions[tid])
		if err != nil {
			return CommitResult{}, fmt.Errorf("reserve ticket %s: %w", tid, err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return CommitResult{}, err
		}
		if affected != 1 {
			return g.abortAfterRollback(ctx, tx, proposal, AbortTicketVersionConflict)
		}
	}

	if err := insertAuditTx(ctx, tx, string(events.EventMatchCommitted), matchID, proposal.PoolShardID, proposal.LeaseEpoch, proposal.ConfigEpoch, "", map[string]any{
		"proposal_id": proposal.ProposalID,
		"tickets":     len(ticketSet),
		"players":     len(sortedMembers),
	}); err != nil {
		return CommitResult{}, err
	}

	if err := tx.Commit(); err != nil {
		return CommitResult{}, err
	}
	return CommitResult{
		Committed:       true,
		MatchID:         matchID,
		ReadyDeadlineAt: readyDeadline,
	}, nil
}

// RespondReadyCheck records a player's accept/decline decision.
// When every member accepts, the match transitions to MATCHED.
// When any member declines, the match aborts, claims are released, the
// declining ticket times out, and innocent tickets requeue with enqueued_at preserved.
func (g *Gate) RespondReadyCheck(ctx context.Context, in ReadyCheckInput) (ReadyCheckResult, error) {
	if in.MatchID == "" || in.PlayerID == "" {
		return ReadyCheckResult{}, errors.New("match_id and player_id are required")
	}

	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return ReadyCheckResult{}, err
	}
	defer rollbackQuietly(tx)

	var (
		matchState string
		shardID    string
		leaseEpoch int64
		cfgEpoch   int64
	)
	err = tx.QueryRowContext(ctx, `
		SELECT state, pool_shard_id, lease_epoch, config_epoch
		FROM matches
		WHERE match_id = $1
		FOR UPDATE
	`, in.MatchID).Scan(&matchState, &shardID, &leaseEpoch, &cfgEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return ReadyCheckResult{}, fmt.Errorf("match not found: %s", in.MatchID)
	}
	if err != nil {
		return ReadyCheckResult{}, err
	}
	if matchState != "RESERVED" {
		return ReadyCheckResult{MatchID: in.MatchID, MatchState: matchState}, tx.Commit()
	}

	newState := "ACCEPTED"
	if !in.Accepted {
		newState = "DECLINED"
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE match_members
		SET ready_state = $3
		WHERE match_id = $1 AND player_id = $2
	`, in.MatchID, in.PlayerID, newState)
	if err != nil {
		return ReadyCheckResult{}, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return ReadyCheckResult{}, err
	}
	if affected == 0 {
		return ReadyCheckResult{}, fmt.Errorf("player %s not in match %s", in.PlayerID, in.MatchID)
	}

	if !in.Accepted {
		result, err := abortMatchLocked(ctx, tx, in.MatchID, shardID, leaseEpoch, cfgEpoch, "ready_declined")
		if err != nil {
			return ReadyCheckResult{}, err
		}
		return result, tx.Commit()
	}

	var pendingCount int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM match_members
		WHERE match_id = $1 AND ready_state <> 'ACCEPTED'
	`, in.MatchID).Scan(&pendingCount); err != nil {
		return ReadyCheckResult{}, err
	}
	if pendingCount > 0 {
		if err := insertAuditTx(ctx, tx, string(events.EventReadyAccepted), in.MatchID, shardID, leaseEpoch, cfgEpoch, "", map[string]any{
			"player_id": in.PlayerID,
		}); err != nil {
			return ReadyCheckResult{}, err
		}
		return ReadyCheckResult{MatchID: in.MatchID, MatchState: "RESERVED"}, tx.Commit()
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE matches SET state = 'MATCHED', updated_at = now() WHERE match_id = $1
	`, in.MatchID); err != nil {
		return ReadyCheckResult{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE active_player_claims SET state = 'MATCHED' WHERE match_id = $1
	`, in.MatchID); err != nil {
		return ReadyCheckResult{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE tickets
		SET state = 'MATCHED', version = version + 1, updated_at = now()
		WHERE active_match_id = $1 AND state = 'RESERVED'
	`, in.MatchID); err != nil {
		return ReadyCheckResult{}, err
	}
	if err := insertAuditTx(ctx, tx, "MatchFinalized", in.MatchID, shardID, leaseEpoch, cfgEpoch, "", nil); err != nil {
		return ReadyCheckResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return ReadyCheckResult{}, err
	}
	return ReadyCheckResult{MatchID: in.MatchID, MatchState: "MATCHED", Finalized: true}, nil
}

// ExpireReadyChecks aborts RESERVED matches past ready_deadline_at, timing out
// non-accepting tickets and requeueing accepted innocent tickets.
func (g *Gate) ExpireReadyChecks(ctx context.Context, limit int) ([]ReadyCheckResult, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := g.db.QueryContext(ctx, `
		SELECT match_id FROM matches
		WHERE state = 'RESERVED' AND ready_deadline_at <= $1
		ORDER BY ready_deadline_at
		LIMIT $2
	`, g.now().UTC(), limit)
	if err != nil {
		return nil, err
	}
	var matchIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		matchIDs = append(matchIDs, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	var results []ReadyCheckResult
	for _, mid := range matchIDs {
		tx, err := g.db.BeginTx(ctx, nil)
		if err != nil {
			return results, err
		}
		var (
			state      string
			shardID    string
			leaseEpoch int64
			cfgEpoch   int64
		)
		err = tx.QueryRowContext(ctx, `
			SELECT state, pool_shard_id, lease_epoch, config_epoch
			FROM matches WHERE match_id = $1 FOR UPDATE
		`, mid).Scan(&state, &shardID, &leaseEpoch, &cfgEpoch)
		if err != nil || state != "RESERVED" {
			rollbackQuietly(tx)
			continue
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE match_members SET ready_state = 'TIMED_OUT'
			WHERE match_id = $1 AND ready_state = 'PENDING'
		`, mid); err != nil {
			rollbackQuietly(tx)
			return results, err
		}
		res, err := abortMatchLocked(ctx, tx, mid, shardID, leaseEpoch, cfgEpoch, "ready_timeout")
		if err != nil {
			rollbackQuietly(tx)
			return results, err
		}
		if err := tx.Commit(); err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

func abortMatchLocked(ctx context.Context, tx *sql.Tx, matchID, shardID string, leaseEpoch, cfgEpoch int64, reason string) (ReadyCheckResult, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT ticket_id, bool_or(ready_state IN ('DECLINED', 'TIMED_OUT')) AS guilty
		FROM match_members
		WHERE match_id = $1
		GROUP BY ticket_id
		ORDER BY ticket_id
	`, matchID)
	if err != nil {
		return ReadyCheckResult{}, err
	}
	type ticketFate struct {
		id     string
		guilty bool
	}
	var fates []ticketFate
	for rows.Next() {
		var f ticketFate
		if err := rows.Scan(&f.id, &f.guilty); err != nil {
			rows.Close()
			return ReadyCheckResult{}, err
		}
		fates = append(fates, f)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ReadyCheckResult{}, err
	}

	if _, err := tx.ExecContext(ctx, `
		DELETE FROM active_player_claims WHERE match_id = $1
	`, matchID); err != nil {
		return ReadyCheckResult{}, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE matches SET state = 'ABORTED', abort_reason = $2, updated_at = now()
		WHERE match_id = $1
	`, matchID, reason); err != nil {
		return ReadyCheckResult{}, err
	}

	result := ReadyCheckResult{
		MatchID:    matchID,
		MatchState: "ABORTED",
		Aborted:    true,
		Reason:     reason,
	}

	for _, f := range fates {
		if f.guilty {
			if _, err := tx.ExecContext(ctx, `
				UPDATE tickets
				SET state = 'TIMED_OUT', version = version + 1, active_match_id = NULL, updated_at = now()
				WHERE ticket_id = $1 AND active_match_id = $2
			`, f.id, matchID); err != nil {
				return ReadyCheckResult{}, err
			}
			result.TimedOutTicket = append(result.TimedOutTicket, f.id)
			continue
		}

		// Preserve enqueued_at so innocent tickets retain their wait-time priority.
		var rq RequeueTicket
		if err := tx.QueryRowContext(ctx, `
			UPDATE tickets
			SET state = 'SEARCHING',
			    version = version + 1,
			    requeue_count = requeue_count + 1,
			    active_match_id = NULL,
			    updated_at = now()
			WHERE ticket_id = $1 AND active_match_id = $2
			RETURNING ticket_id, pool_shard_id, version, requeue_count, enqueued_at
		`, f.id, matchID).Scan(&rq.TicketID, &rq.PoolShardID, &rq.Version, &rq.RequeueCount, &rq.EnqueuedAt); err != nil {
			return ReadyCheckResult{}, err
		}
		result.Requeued = append(result.Requeued, rq)
	}

	eventType := string(events.EventReadyDeclined)
	if reason == "ready_timeout" {
		eventType = string(events.EventReadyTimedOut)
	}
	if err := insertAuditTx(ctx, tx, eventType, matchID, shardID, leaseEpoch, cfgEpoch, reason, map[string]any{
		"requeued_count":  len(result.Requeued),
		"timed_out_count": len(result.TimedOutTicket),
	}); err != nil {
		return ReadyCheckResult{}, err
	}
	return result, nil
}

var errMembershipMismatch = errors.New("proposal membership mismatch")

func verifyMembership(ctx context.Context, tx *sql.Tx, sortedTicketIDs []string, sortedMembers []events.ProposalMember) error {
	expected := make(map[string]string, len(sortedMembers))
	for _, m := range sortedMembers {
		expected[m.PlayerID] = m.TicketID
	}

	count := 0
	for _, tid := range sortedTicketIDs {
		rows, err := tx.QueryContext(ctx, `
			SELECT player_id FROM ticket_players WHERE ticket_id = $1 ORDER BY player_id
		`, tid)
		if err != nil {
			return fmt.Errorf("query ticket_players for %s: %w", tid, err)
		}
		for rows.Next() {
			var pid string
			if err := rows.Scan(&pid); err != nil {
				rows.Close()
				return err
			}
			count++
			if owner, ok := expected[pid]; !ok || owner != tid {
				rows.Close()
				return errMembershipMismatch
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
	}
	if count != len(expected) {
		return errMembershipMismatch
	}
	return nil
}

func (g *Gate) abortAfterRollback(ctx context.Context, tx *sql.Tx, proposal events.MatchProposedPayload, reason AbortReason) (CommitResult, error) {
	rollbackQuietly(tx)
	if err := g.recordAbort(ctx, proposal, reason); err != nil {
		return CommitResult{Reason: reason}, err
	}
	return CommitResult{Committed: false, Reason: reason}, nil
}

func (g *Gate) recordAbort(ctx context.Context, proposal events.MatchProposedPayload, reason AbortReason) error {
	payload, _ := json.Marshal(map[string]any{
		"proposal_id": proposal.ProposalID,
		"member_cnt":  len(proposal.Members),
	})
	_, err := g.db.ExecContext(ctx, `
		INSERT INTO audit_log (event_type, entity_id, pool_shard_id, lease_epoch, config_epoch, reason, payload)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
	`, string(events.EventMatchAborted), proposal.ProposalID, proposal.PoolShardID, proposal.LeaseEpoch, proposal.ConfigEpoch, string(reason), string(payload))
	return err
}

func claimIdempotencyKey(ctx context.Context, tx *sql.Tx, key, eventType, entityID string) (bool, error) {
	res, err := tx.ExecContext(ctx, `
		INSERT INTO processed_events (idempotency_key, event_type, entity_id, processed_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (idempotency_key) DO NOTHING
	`, key, eventType, entityID)
	if err != nil {
		return false, fmt.Errorf("claim idempotency key: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

func insertAuditTx(ctx context.Context, tx *sql.Tx, eventType, entityID, shardID string, leaseEpoch, configEpoch int64, reason string, payload map[string]any) error {
	if payload == nil {
		payload = map[string]any{}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO audit_log (event_type, entity_id, pool_shard_id, lease_epoch, config_epoch, reason, payload)
		VALUES ($1, $2, NULLIF($3, ''), $4, $5, NULLIF($6, ''), $7::jsonb)
	`, eventType, entityID, shardID, leaseEpoch, configEpoch, reason, string(raw))
	return err
}

func indexProposal(members []events.ProposalMember) (map[string]int64, []string, []events.ProposalMember) {
	expectedVersions := make(map[string]int64, len(members))
	for _, m := range members {
		expectedVersions[m.TicketID] = m.TicketVersion
	}

	sortedTicketIDs := make([]string, 0, len(expectedVersions))
	for tid := range expectedVersions {
		sortedTicketIDs = append(sortedTicketIDs, tid)
	}
	sort.Strings(sortedTicketIDs)

	sortedMembers := make([]events.ProposalMember, len(members))
	copy(sortedMembers, members)
	sort.Slice(sortedMembers, func(i, j int) bool {
		return sortedMembers[i].PlayerID < sortedMembers[j].PlayerID
	})

	return expectedVersions, sortedTicketIDs, sortedMembers
}

func sortedCopy(in []string) []string {
	out := make([]string, len(in))
	copy(out, in)
	sort.Strings(out)
	return out
}

func rollbackQuietly(tx *sql.Tx) {
	if tx != nil {
		_ = tx.Rollback()
	}
}
