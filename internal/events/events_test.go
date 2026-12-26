package events

import "testing"

func TestEnvelopeRoundTrip(t *testing.T) {
	payload := JoinPayload{
		TicketID:    "t-1",
		PartyID:     "party-1",
		PoolID:      "ranked-5v5",
		PoolShardID: "na-gold-0",
		MMR:         1500,
		Region:      "na-east",
		PlayerIDs:   []string{"p-1", "p-2"},
	}
	if err := payload.Validate(); err != nil {
		t.Fatalf("expected valid join payload: %v", err)
	}

	env, err := NewEnvelope("evt-1", EventJoinRequested, "party-1:1", "trace-1", 1700000000000, payload)
	if err != nil {
		t.Fatalf("NewEnvelope failed: %v", err)
	}

	var decoded JoinPayload
	if err := env.DecodePayload(&decoded); err != nil {
		t.Fatalf("DecodePayload failed: %v", err)
	}
	if decoded.TicketID != payload.TicketID || len(decoded.PlayerIDs) != 2 {
		t.Fatalf("unexpected decoded payload: %+v", decoded)
	}
}

func TestMatchProposedValidation(t *testing.T) {
	valid := MatchProposedPayload{
		ProposalID:  "prop-1",
		PoolID:      "ranked-1v1",
		PoolShardID: "na-gold-0",
		LeaseEpoch:  2,
		ConfigEpoch: 1,
		Members: []ProposalMember{
			{TicketID: "t-1", TicketVersion: 1, PlayerID: "p-1", Team: 0},
			{TicketID: "t-2", TicketVersion: 1, PlayerID: "p-2", Team: 1},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid proposal: %v", err)
	}

	dupPlayer := valid
	dupPlayer.Members = []ProposalMember{
		{TicketID: "t-1", TicketVersion: 1, PlayerID: "p-1", Team: 0},
		{TicketID: "t-2", TicketVersion: 1, PlayerID: "p-1", Team: 1},
	}
	if err := dupPlayer.Validate(); err == nil {
		t.Fatal("expected error for duplicate player_id")
	}

	singleTeam := valid
	singleTeam.Members = []ProposalMember{
		{TicketID: "t-1", TicketVersion: 1, PlayerID: "p-1", Team: 0},
		{TicketID: "t-2", TicketVersion: 1, PlayerID: "p-2", Team: 0},
	}
	if err := singleTeam.Validate(); err == nil {
		t.Fatal("expected error when only one team is populated")
	}

	conflictingVersion := valid
	conflictingVersion.Members = []ProposalMember{
		{TicketID: "t-1", TicketVersion: 1, PlayerID: "p-1", Team: 0},
		{TicketID: "t-1", TicketVersion: 2, PlayerID: "p-2", Team: 1},
	}
	if err := conflictingVersion.Validate(); err == nil {
		t.Fatal("expected error for conflicting ticket versions")
	}
}
