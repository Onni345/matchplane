package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const SchemaVersion = 1

type EventType string

const (
	EventJoinRequested  EventType = "JoinRequested"
	EventCancelRequest  EventType = "CancelRequested"
	EventTicketActive   EventType = "TicketActivated"
	EventTicketCancel   EventType = "TicketCancelled"
	EventMatchProposed  EventType = "MatchProposed"
	EventMatchCommitted EventType = "MatchCommitted"
	EventMatchAborted   EventType = "MatchAborted"
	EventReadyAccepted  EventType = "ReadyAccepted"
	EventReadyDeclined  EventType = "ReadyDeclined"
	EventReadyTimedOut  EventType = "ReadyTimedOut"
)

// Envelope wraps every Kafka message with routing/idempotency metadata.
type Envelope struct {
	SchemaVersion  int             `json:"schema_version"`
	EventID        string          `json:"event_id"`
	EventType      EventType       `json:"event_type"`
	IdempotencyKey string          `json:"idempotency_key"`
	TraceID        string          `json:"trace_id,omitempty"`
	EventTimeMs    int64           `json:"event_time_ms"`
	Payload        json.RawMessage `json:"payload"`
}

func NewEnvelope(eventID string, eventType EventType, idempotencyKey, traceID string, eventTimeMs int64, payload any) (Envelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("marshal payload: %w", err)
	}
	env := Envelope{
		SchemaVersion:  SchemaVersion,
		EventID:        eventID,
		EventType:      eventType,
		IdempotencyKey: idempotencyKey,
		TraceID:        traceID,
		EventTimeMs:    eventTimeMs,
		Payload:        raw,
	}
	if err := env.Validate(); err != nil {
		return Envelope{}, err
	}
	return env, nil
}

func (e Envelope) Validate() error {
	if e.SchemaVersion != SchemaVersion {
		return fmt.Errorf("unsupported schema_version: %d", e.SchemaVersion)
	}
	if strings.TrimSpace(e.EventID) == "" {
		return errors.New("event_id is required")
	}
	if strings.TrimSpace(string(e.EventType)) == "" {
		return errors.New("event_type is required")
	}
	if strings.TrimSpace(e.IdempotencyKey) == "" {
		return errors.New("idempotency_key is required")
	}
	if e.EventTimeMs <= 0 {
		return errors.New("event_time_ms must be positive")
	}
	if len(e.Payload) == 0 || !json.Valid(e.Payload) {
		return errors.New("payload must be valid JSON")
	}
	return nil
}

func (e Envelope) DecodePayload(dst any) error {
	if err := json.Unmarshal(e.Payload, dst); err != nil {
		return fmt.Errorf("decode %s payload: %w", e.EventType, err)
	}
	return nil
}

type JoinPayload struct {
	TicketID    string   `json:"ticket_id"`
	PartyID     string   `json:"party_id"`
	PoolID      string   `json:"pool_id"`
	PoolShardID string   `json:"pool_shard_id"`
	MMR         int      `json:"mmr"`
	Region      string   `json:"region"`
	PlayerIDs   []string `json:"player_ids"`
}

func (p JoinPayload) Validate() error {
	if strings.TrimSpace(p.TicketID) == "" ||
		strings.TrimSpace(p.PartyID) == "" ||
		strings.TrimSpace(p.PoolID) == "" ||
		strings.TrimSpace(p.PoolShardID) == "" ||
		strings.TrimSpace(p.Region) == "" {
		return errors.New("ticket_id, party_id, pool_id, pool_shard_id, and region are required")
	}
	if len(p.PlayerIDs) == 0 {
		return errors.New("player_ids must not be empty")
	}
	seen := make(map[string]struct{}, len(p.PlayerIDs))
	for _, id := range p.PlayerIDs {
		if strings.TrimSpace(id) == "" {
			return errors.New("player_id must not be empty")
		}
		if _, dup := seen[id]; dup {
			return fmt.Errorf("duplicate player_id in party: %s", id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

type CancelPayload struct {
	TicketID string `json:"ticket_id"`
	PartyID  string `json:"party_id"`
}

func (p CancelPayload) Validate() error {
	if strings.TrimSpace(p.TicketID) == "" || strings.TrimSpace(p.PartyID) == "" {
		return errors.New("ticket_id and party_id are required")
	}
	return nil
}

type ProposalMember struct {
	TicketID      string `json:"ticket_id"`
	TicketVersion int64  `json:"ticket_version"`
	PlayerID      string `json:"player_id"`
	Team          int    `json:"team"`
}

type MatchProposedPayload struct {
	ProposalID  string           `json:"proposal_id"`
	PoolID      string           `json:"pool_id"`
	PoolShardID string           `json:"pool_shard_id"`
	LeaseEpoch  int64            `json:"lease_epoch"`
	ConfigEpoch int64            `json:"config_epoch"`
	Members     []ProposalMember `json:"members"`
}

func (p MatchProposedPayload) Validate() error {
	if strings.TrimSpace(p.ProposalID) == "" ||
		strings.TrimSpace(p.PoolID) == "" ||
		strings.TrimSpace(p.PoolShardID) == "" {
		return errors.New("proposal_id, pool_id, and pool_shard_id are required")
	}
	if p.LeaseEpoch < 0 || p.ConfigEpoch < 0 {
		return errors.New("lease_epoch and config_epoch must be non-negative")
	}
	if len(p.Members) < 2 {
		return errors.New("proposal requires at least 2 members")
	}

	seenPlayers := make(map[string]struct{}, len(p.Members))
	ticketVersions := make(map[string]int64, len(p.Members))
	var team0, team1 int

	for _, m := range p.Members {
		if strings.TrimSpace(m.TicketID) == "" || strings.TrimSpace(m.PlayerID) == "" {
			return errors.New("member ticket_id and player_id are required")
		}
		if m.TicketVersion < 1 {
			return fmt.Errorf("invalid ticket_version %d for ticket %s", m.TicketVersion, m.TicketID)
		}
		if _, dup := seenPlayers[m.PlayerID]; dup {
			return fmt.Errorf("duplicate player_id in proposal: %s", m.PlayerID)
		}
		seenPlayers[m.PlayerID] = struct{}{}

		if prev, ok := ticketVersions[m.TicketID]; ok && prev != m.TicketVersion {
			return fmt.Errorf("conflicting versions for ticket %s: %d vs %d", m.TicketID, prev, m.TicketVersion)
		}
		ticketVersions[m.TicketID] = m.TicketVersion

		switch m.Team {
		case 0:
			team0++
		case 1:
			team1++
		default:
			return fmt.Errorf("invalid team %d for player %s", m.Team, m.PlayerID)
		}
	}
	if team0 == 0 || team1 == 0 {
		return errors.New("both teams must have at least one player")
	}
	return nil
}

type MatchCommittedPayload struct {
	MatchID         string           `json:"match_id"`
	ProposalID      string           `json:"proposal_id"`
	PoolID          string           `json:"pool_id"`
	PoolShardID     string           `json:"pool_shard_id"`
	LeaseEpoch      int64            `json:"lease_epoch"`
	ConfigEpoch     int64            `json:"config_epoch"`
	ReadyDeadlineMs int64            `json:"ready_deadline_ms"`
	Members         []ProposalMember `json:"members"`
}

type MatchAbortedPayload struct {
	ProposalID  string `json:"proposal_id"`
	PoolShardID string `json:"pool_shard_id"`
	LeaseEpoch  int64  `json:"lease_epoch"`
	ConfigEpoch int64  `json:"config_epoch"`
	Reason      string `json:"reason"`
}
