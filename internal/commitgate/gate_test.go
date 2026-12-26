package commitgate

import (
	"reflect"
	"testing"

	"github.com/Onni345/matchplane/internal/events"
)

func TestIndexProposalDeterministicOrdering(t *testing.T) {
	members := []events.ProposalMember{
		{TicketID: "t-9", TicketVersion: 3, PlayerID: "p-z", Team: 1},
		{TicketID: "t-2", TicketVersion: 1, PlayerID: "p-b", Team: 0},
		{TicketID: "t-2", TicketVersion: 1, PlayerID: "p-a", Team: 0},
	}

	versions, ticketIDs, sortedMembers := indexProposal(members)

	wantTickets := []string{"t-2", "t-9"}
	if !reflect.DeepEqual(ticketIDs, wantTickets) {
		t.Fatalf("ticketIDs = %v, want %v", ticketIDs, wantTickets)
	}
	if versions["t-2"] != 1 || versions["t-9"] != 3 {
		t.Fatalf("unexpected versions: %v", versions)
	}

	wantPlayers := []string{"p-a", "p-b", "p-z"}
	gotPlayers := []string{sortedMembers[0].PlayerID, sortedMembers[1].PlayerID, sortedMembers[2].PlayerID}
	if !reflect.DeepEqual(gotPlayers, wantPlayers) {
		t.Fatalf("sortedMembers players = %v, want %v", gotPlayers, wantPlayers)
	}

	// Verify caller slice was not mutated.
	if members[0].PlayerID != "p-z" {
		t.Fatalf("expected input slice to remain unmodified, got %v", members)
	}
}
