package antlr

import (
	"testing"

	"github.com/antlr4-go/antlr/v4"
	"github.com/stretchr/testify/require"
)

func TestRelationshipEndpointProductions(t *testing.T) {
	for query, want := range map[string]int{
		"MATCH [a]-->[b] RETURN a,b":                                         2,
		"MATCH (a)-[r:T]-[b] WHERE [b]<-[:T]-(a) RETURN r":                   2,
		"MATCH [a]-[r:T]->[b] SET r.hit = EXISTS { [a]-->[b] } REMOVE a.old": 4,
		"MATCH [a]-[r:T]->[b] DELETE r":                                      2,
		"MATCH [a]--[b] RETURN COUNT { [a]-->[b] }, [[a]-->[f] | f.x]":       6,
		"CREATE [a]-[:NEW]->(b)":                                             1,
		"MERGE (a)-[r:NEW]->[b] ON MATCH SET r.v = 2":                        1,
		"FOREACH (x IN [1] | CREATE [a]-[:NEW]->[b])":                        2,
		"CALL (a,b) { CREATE [a]-[r:NEW]->[b] RETURN r } RETURN r":           2,
		"MATCH p=ANY SHORTEST [a]<--[b] RETURN p":                            2,
		"MATCH p=[a] ([u]-[:STEP]->[v]){1,2} [b] RETURN p":                   4,
		"MATCH (a)-[r:T]->(b) RETURN [a], [r], [b]":                          0,
	} {
		t.Run(query, func(t *testing.T) {
			result, err := Parse(query)
			require.NoError(t, err)
			require.Empty(t, result.Errors)
			visitor := &countEndpointListener{BaseCypherParserListener: &BaseCypherParserListener{}}
			antlr.ParseTreeWalkerDefault.Walk(visitor, result.Tree)
			require.Equal(t, want, visitor.count)
		})
	}
}

type countEndpointListener struct {
	*BaseCypherParserListener
	count int
}

func (l *countEndpointListener) EnterRelationshipEndpoint(*RelationshipEndpointContext) {
	l.count++
}
