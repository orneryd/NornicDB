package cypher

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
)

func TestL8_H2_011_SelfLoopSkipLimit(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		for _, c := range []struct {
			q     string
			max   int
			rows  int
			check bool
		}{
			{"MATCH (p:P)-[:SELF]->(p) RETURN p.id SKIP 1 LIMIT 1", 2, 1, true},
			{"MATCH (p:P)-[:SELF]->(p) RETURN p.id SKIP 0 LIMIT 1", 1, 1, false},
			{"MATCH (p:P)-[:SELF]->(p) RETURN p.id LIMIT 1", 1, 1, false},
			{"MATCH (p:P)-[:SELF]->(p) WITH p SKIP 1 LIMIT 1 RETURN p.id", 2, 1, false},
			{"MATCH (a:P)-[:SELF]->(b) RETURN a.id SKIP 1 LIMIT 1", 2, 1, false},
		} {
			spy := newRepeatedEndpointReadSpy(repeatedEndpointStore(t, true))
			exec := NewStorageExecutor(spy, QueryCachePolicy{MaxEntries: 0, TTL: 0})
			result, err := exec.Execute(context.Background(), c.q, nil)
			rows := -1
			if err == nil {
				rows = len(result.Rows)
			}
			data, _ := json.Marshal(map[string]any{"parser": config.GetParserType(), "query": c.q, "adjacency_reads": spy.calls, "rows": rows, "err": fmt.Sprint(err)})
			t.Logf("L8_SELFLOOP %s", data)
			if c.check {
				if err != nil || rows != c.rows {
					t.Errorf("%q: rows %d err %v", c.q, rows, err)
				}
				if spy.calls > c.max {
					t.Errorf("%q: %d adjacency reads, bound %d", c.q, spy.calls, c.max)
				}
			}
		}
	})
}
