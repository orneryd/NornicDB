package mcp

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/stretchr/testify/require"
)

func TestRecallSinceComparesInstantsAndCreationFallback(t *testing.T) {
	cut := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	recent := cut.Add(30 * time.Minute)
	old := cut.Add(-30 * time.Minute)
	newYork := time.FixedZone("New York", -5*60*60)
	tokyo := time.FixedZone("Tokyo", 9*60*60)
	db, ids := seedMCPDiscoverGraph(t, []mcpDiscoverNodeSeed{
		{label: "Memory", props: map[string]interface{}{"title": "recent NY", "created_at": recent.In(newYork).Format(time.RFC3339)}},
		{label: "Memory", props: map[string]interface{}{"title": "old Tokyo", "created_at": old.In(tokyo).Format(time.RFC3339)}},
		{label: "Memory", props: map[string]interface{}{"title": "recent temporal", "created_at": cypher.CypherDateTime{Time: recent}}},
		{label: "Memory", props: map[string]interface{}{"title": "no property"}},
	}, nil)
	server := NewServer(db, nil)
	for _, transport := range nor100RecallTransports() {
		t.Run(transport.name, func(t *testing.T) {
			for _, since := range []string{cut.Format(time.RFC3339), cut.In(newYork).Format(time.RFC3339), cut.In(tokyo).Format(time.RFC3339)} {
				t.Run(since, func(t *testing.T) {
					got := nor100DecodeRecall(t, transport.call(t, server, map[string]interface{}{"since": since, "limit": 10}))
					require.ElementsMatch(t, []string{ids[0], ids[2], ids[3]}, nor100RecallIDs(got))
				})
			}
		})
	}
	_, err := server.handleRecall(context.Background(), map[string]interface{}{"since": "not an RFC3339 instant"})
	require.Error(t, err)
}
