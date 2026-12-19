package graphql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testutil"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// N152-924: updateRelationship and mergeRelationship deleted the relationship
// and created a new one, so the relationship was lost when the new one was
// refused or the client gave up, its ID changed on every success, another
// client saw no relationship meanwhile, and an update named by a value of the
// property `id` removed every relationship that shared that value.
//
// Every scenario below drives the public GraphQL HTTP handler over a real
// database: the mutations and queries are the ones a client sends, resolved by
// the real resolvers and executed by the Cypher executor.

const (
	// n152_924RequestTimeout bounds one request so a blocked write fails the
	// test with a message instead of hanging it.
	n152_924RequestTimeout = 20 * time.Second

	n152_924UpdateMutation = `mutation N152924Update($id: ID!, $properties: JSON) {
  updateRelationship(input: {id: $id, properties: $properties}) { id internalId type properties }
}`
	n152_924MergeMutation = `mutation N152924Merge($startNodeId: ID!, $endNodeId: ID!, $type: String!, $properties: JSON) {
  mergeRelationship(startNodeId: $startNodeId, endNodeId: $endNodeId, type: $type, properties: $properties) { id internalId type properties }
}`
	n152_924RelationshipQuery = `query N152924Relationship($id: ID!) {
  relationship(id: $id) { id internalId type properties }
}`
	n152_924AllRelationshipsQuery = `query N152924AllRelationships($limit: Int!) {
  allRelationships(limit: $limit) { id internalId type properties }
}`
	n152_924CreateNodeMutation = `mutation N152924CreateNode($labels: [String!]!, $properties: JSON!) {
  createNode(input: {labels: $labels, properties: $properties}) { id }
}`
	n152_924CypherMutation = `mutation N152924Cypher($statement: String!, $parameters: JSON) {
  executeCypher(input: {statement: $statement, parameters: $parameters}) { columns rows rowCount }
}`
)

// n152_924ForEachParser runs one scenario under both Cypher parsers, which the
// report exercised alike.
func n152_924ForEachParser(t *testing.T, run func(t *testing.T)) {
	t.Helper()
	previous := config.GetParserType()
	t.Cleanup(func() { config.SetParserType(previous) })
	for _, parser := range []string{"nornic", "antlr"} {
		config.SetParserType(parser)
		t.Run(parser+" parser", run)
	}
}

// n152_924Harness is the public GraphQL HTTP handler over one database.
type n152_924Harness struct {
	handler http.Handler
}

func n152_924NewHarness(t *testing.T) *n152_924Harness {
	t.Helper()
	db := testDB(t)
	return &n152_924Harness{handler: NewHandler(db, testutil.DatabaseManager(t, db))}
}

type n152_924Envelope struct {
	Data   map[string]interface{} `json:"data"`
	Errors []struct {
		Message string `json:"message"`
	} `json:"errors"`
}

// post sends one GraphQL request and returns its data object and the messages
// of every GraphQL error, so a refusal is observed as a client observes it.
func (h *n152_924Harness) post(ctx context.Context, query string, variables map[string]interface{}) (map[string]interface{}, []string, error) {
	body := map[string]interface{}{"query": query}
	if variables != nil {
		body["variables"] = variables
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, nil, err
	}
	request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(raw)).WithContext(ctx)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	h.handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		return nil, nil, fmt.Errorf("GraphQL transport returned status %d", recorder.Code)
	}
	var envelope n152_924Envelope
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		return nil, nil, fmt.Errorf("GraphQL response could not be decoded: %w", err)
	}
	messages := make([]string, 0, len(envelope.Errors))
	for _, graphqlError := range envelope.Errors {
		messages = append(messages, graphqlError.Message)
	}
	return envelope.Data, messages, nil
}

func (h *n152_924Harness) mustPost(t *testing.T, query string, variables map[string]interface{}) map[string]interface{} {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), n152_924RequestTimeout)
	defer cancel()
	data, messages, err := h.post(ctx, query, variables)
	require.NoError(t, err)
	require.Empty(t, messages, "unexpected GraphQL error")
	return data
}

// n152_924Relationship is one relationship as the GraphQL API reports it.
type n152_924Relationship struct {
	ID         string
	InternalID string
	Type       string
	Properties map[string]interface{}
}

func n152_924DecodeRelationship(value interface{}) (*n152_924Relationship, error) {
	object, ok := value.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("relationship is not a JSON object")
	}
	id, _ := object["id"].(string)
	if id == "" {
		return nil, fmt.Errorf("relationship has no id")
	}
	internalID, _ := object["internalId"].(string)
	relType, _ := object["type"].(string)
	properties, _ := object["properties"].(map[string]interface{})
	if properties == nil {
		properties = map[string]interface{}{}
	}
	return &n152_924Relationship{ID: id, InternalID: internalID, Type: relType, Properties: properties}, nil
}

// readRelationship asks the public query for one relationship. found is false
// when the API reports none.
func (h *n152_924Harness) readRelationship(ctx context.Context, id string) (*n152_924Relationship, bool, []string, error) {
	data, messages, err := h.post(ctx, n152_924RelationshipQuery, map[string]interface{}{"id": id})
	if err != nil || len(messages) != 0 {
		return nil, false, messages, err
	}
	value, ok := data["relationship"]
	if !ok {
		return nil, false, nil, fmt.Errorf("response carries no relationship field")
	}
	if value == nil {
		return nil, false, nil, nil
	}
	relationship, decodeErr := n152_924DecodeRelationship(value)
	if decodeErr != nil {
		return nil, false, nil, decodeErr
	}
	return relationship, true, nil, nil
}

// n152_924Seed is the starting point of one change: the two nodes and the one
// relationship between them.
type n152_924Seed struct {
	StartID string
	EndID   string
	ID      string
	Type    string
}

// update requests updateRelationship for the seed's relationship.
func (h *n152_924Harness) update(ctx context.Context, seed n152_924Seed, properties map[string]interface{}) (*n152_924Relationship, []string, error) {
	return h.relationshipMutation(ctx, "updateRelationship", n152_924UpdateMutation, map[string]interface{}{
		"id":         seed.ID,
		"properties": properties,
	})
}

// merge requests mergeRelationship from the seed's start node to its end node.
func (h *n152_924Harness) merge(ctx context.Context, seed n152_924Seed, properties map[string]interface{}) (*n152_924Relationship, []string, error) {
	return h.relationshipMutation(ctx, "mergeRelationship", n152_924MergeMutation, map[string]interface{}{
		"startNodeId": seed.StartID,
		"endNodeId":   seed.EndID,
		"type":        seed.Type,
		"properties":  properties,
	})
}

func (h *n152_924Harness) relationshipMutation(ctx context.Context, field, query string, variables map[string]interface{}) (*n152_924Relationship, []string, error) {
	data, messages, err := h.post(ctx, query, variables)
	if err != nil || len(messages) != 0 {
		return nil, messages, err
	}
	value, ok := data[field]
	if !ok || value == nil {
		return nil, nil, fmt.Errorf("response carries no %s", field)
	}
	relationship, decodeErr := n152_924DecodeRelationship(value)
	if decodeErr != nil {
		return nil, nil, decodeErr
	}
	return relationship, nil, nil
}

// n152_924RequestMutation runs the named GraphQL mutation field against the
// seed.
func n152_924RequestMutation(ctx context.Context, h *n152_924Harness, mutation string, seed n152_924Seed, properties map[string]interface{}) (*n152_924Relationship, []string, error) {
	switch mutation {
	case "updateRelationship":
		return h.update(ctx, seed, properties)
	case "mergeRelationship":
		return h.merge(ctx, seed, properties)
	}
	return nil, nil, fmt.Errorf("unknown mutation %q", mutation)
}

// n152_924RunCypher runs one statement through the public GraphQL Cypher
// mutation and returns the rows it reports.
func n152_924RunCypher(ctx context.Context, h *n152_924Harness, statement string, parameters map[string]interface{}) ([][]interface{}, []string, error) {
	data, messages, err := h.post(ctx, n152_924CypherMutation, map[string]interface{}{
		"statement":  statement,
		"parameters": parameters,
	})
	if err != nil || len(messages) != 0 {
		return nil, messages, err
	}
	result, ok := data["executeCypher"].(map[string]interface{})
	if !ok {
		return nil, nil, fmt.Errorf("executeCypher returned no result")
	}
	rawRows, ok := result["rows"].([]interface{})
	if !ok {
		return nil, nil, fmt.Errorf("executeCypher returned no rows")
	}
	rows := make([][]interface{}, 0, len(rawRows))
	for _, rawRow := range rawRows {
		cells, ok := rawRow.([]interface{})
		if !ok {
			return nil, nil, fmt.Errorf("Cypher row is not a list")
		}
		row := make([]interface{}, 0, len(cells))
		row = append(row, cells...)
		rows = append(rows, row)
	}
	return rows, nil, nil
}

func n152_924MustCypher(t *testing.T, h *n152_924Harness, statement string, parameters map[string]interface{}) [][]interface{} {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), n152_924RequestTimeout)
	defer cancel()
	rows, messages, err := n152_924RunCypher(ctx, h, statement, parameters)
	require.NoError(t, err)
	require.Empty(t, messages, "Cypher statement was refused: %s", statement)
	return rows
}

// n152_924ScalarValue reads one scalar cell: the GraphQL schema reports a cell
// that is not a JSON object as {"value": ...}.
func n152_924ScalarValue(t *testing.T, cell interface{}) interface{} {
	t.Helper()
	wrapped, ok := cell.(map[string]interface{})
	require.True(t, ok, "Cypher cell is not a JSON object")
	value, ok := wrapped["value"]
	require.True(t, ok, "Cypher cell carries no value")
	return value
}

func n152_924CreateNode(t *testing.T, h *n152_924Harness, label string) string {
	t.Helper()
	data := h.mustPost(t, n152_924CreateNodeMutation, map[string]interface{}{
		"labels":     []string{label},
		"properties": map[string]interface{}{"tag": label},
	})
	node, ok := data["createNode"].(map[string]interface{})
	require.True(t, ok, "createNode returned no node")
	id, _ := node["id"].(string)
	require.NotEmpty(t, id, "createNode returned no id")
	return id
}

// n152_924SeedRelationship creates two nodes and one relationship written as
// writtenType and writtenProps, which are Cypher text: a type or a property
// name that needs backticks is written with them.
func n152_924SeedRelationship(t *testing.T, h *n152_924Harness, writtenType, writtenProps string) (n152_924Seed, *n152_924Relationship) {
	t.Helper()
	seed := n152_924Seed{
		StartID: n152_924CreateNode(t, h, "N152924Start"),
		EndID:   n152_924CreateNode(t, h, "N152924End"),
	}
	statement := fmt.Sprintf(
		"MATCH (a), (b) WHERE id(a) = $start AND id(b) = $end CREATE (a)-[r:%s %s]->(b) RETURN id(r)",
		writtenType, writtenProps)
	rows := n152_924MustCypher(t, h, statement, map[string]interface{}{"start": seed.StartID, "end": seed.EndID})
	require.Len(t, rows, 1, "the seed statement returned no row")
	require.Len(t, rows[0], 1, "the seed statement returned no id")
	id, _ := n152_924ScalarValue(t, rows[0][0]).(string)
	require.NotEmpty(t, id, "the created relationship has no id")
	seed.ID = id
	relationship := n152_924RequireRelationship(t, h, seed.ID)
	seed.Type = relationship.Type
	return seed, relationship
}

func n152_924AllRelationships(t *testing.T, h *n152_924Harness) []*n152_924Relationship {
	t.Helper()
	data := h.mustPost(t, n152_924AllRelationshipsQuery, map[string]interface{}{"limit": 200})
	raw, ok := data["allRelationships"].([]interface{})
	require.True(t, ok, "allRelationships returned no list")
	relationships := make([]*n152_924Relationship, 0, len(raw))
	for _, item := range raw {
		relationship, err := n152_924DecodeRelationship(item)
		require.NoError(t, err)
		relationships = append(relationships, relationship)
	}
	return relationships
}

func n152_924RequireRelationship(t *testing.T, h *n152_924Harness, id string) *n152_924Relationship {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), n152_924RequestTimeout)
	defer cancel()
	relationship, found, messages, err := h.readRelationship(ctx, id)
	require.NoError(t, err)
	require.Empty(t, messages)
	require.True(t, found, "relationship %q is missing", id)
	require.Equal(t, id, relationship.ID)
	return relationship
}

// n152_924RequireUnchanged asserts the relationship is still there with its own
// ID, its type and every property it had.
func n152_924RequireUnchanged(t *testing.T, h *n152_924Harness, id string, before *n152_924Relationship) {
	t.Helper()
	after := n152_924RequireRelationship(t, h, id)
	require.Equal(t, before.ID, after.ID, "the relationship keeps its ID")
	require.Equal(t, before.Type, after.Type)
	require.Equal(t, before.Properties, after.Properties)
}

func n152_924Number(t *testing.T, properties map[string]interface{}, key string) float64 {
	t.Helper()
	value, ok := properties[key]
	require.True(t, ok, "property %q is missing", key)
	number, ok := value.(float64)
	require.True(t, ok, "property %q is not a JSON number: %T", key, value)
	return number
}

// n152_924GuardedScenario is the reported starting point for a refused value:
// one relationship KNOWS {since: 1, note: 'kept'} and a constraint that `since`
// is an integer.
func n152_924GuardedScenario(t *testing.T) (*n152_924Harness, n152_924Seed, *n152_924Relationship) {
	t.Helper()
	h := n152_924NewHarness(t)
	n152_924MustCypher(t, h,
		"CREATE CONSTRAINT n152_924_since_is_integer FOR ()-[r:KNOWS]-() REQUIRE r.since IS :: INTEGER", nil)
	seed, before := n152_924SeedRelationship(t, h, "KNOWS", "{since: 1, note: 'kept'}")
	return h, seed, before
}

// A refused change leaves the relationship as it was: the reported refusals are
// a map property value and a value a constraint refuses, through both
// mutations. Before the fix each of them deleted the relationship.
func TestN152_924RefusedRelationshipChangeKeepsRelationship(t *testing.T) {
	n152_924ForEachParser(t, n152_924RefusedRelationshipChangeKeepsRelationship)
}

func n152_924RefusedRelationshipChangeKeepsRelationship(t *testing.T) {
	refusals := []struct {
		name       string
		properties map[string]interface{}
	}{
		{"map property value", map[string]interface{}{"place": map[string]interface{}{"city": "X"}}},
		{"integer constraint violation", map[string]interface{}{"since": "yesterday"}},
	}

	for _, mutation := range []string{"updateRelationship", "mergeRelationship"} {
		for _, refusal := range refusals {
			t.Run(mutation+"/"+refusal.name, func(t *testing.T) {
				h, seed, before := n152_924GuardedScenario(t)

				_, messages, err := n152_924RequestMutation(context.Background(), h, mutation, seed, refusal.properties)
				require.NoError(t, err)
				require.NotEmpty(t, messages, "the refused change must be reported")

				n152_924RequireUnchanged(t, h, seed.ID, before)
			})
		}
	}

	// The reported control: the same refused value through Cypher SET leaves the
	// relationship as it was, so the refusal above is the constraint's and the
	// expectation is not an artefact of the test's setup.
	t.Run("control: Cypher SET is refused and keeps the relationship", func(t *testing.T) {
		h, seed, before := n152_924GuardedScenario(t)

		ctx, cancel := context.WithTimeout(context.Background(), n152_924RequestTimeout)
		defer cancel()
		_, messages, err := n152_924RunCypher(ctx, h,
			"MATCH ()-[r:KNOWS]->() WHERE id(r) = $edgeId SET r.since = 'yesterday'",
			map[string]interface{}{"edgeId": seed.ID})
		require.NoError(t, err)
		require.NotEmpty(t, messages, "the constraint must refuse the value")

		n152_924RequireUnchanged(t, h, seed.ID, before)
	})

	// A property name that needs backticks is a valid change. Whether the
	// implementation refuses it or applies it, the relationship must still be
	// there: unchanged when refused, carrying the change when applied. Before the
	// fix the name was written into a CREATE unquoted and the relationship was
	// deleted.
	for _, mutation := range []string{"updateRelationship", "mergeRelationship"} {
		t.Run(mutation+"/property name needing backticks", func(t *testing.T) {
			h, seed, before := n152_924GuardedScenario(t)

			updated, messages, err := n152_924RequestMutation(context.Background(), h, mutation, seed, map[string]interface{}{"valid-from": 5})
			require.NoError(t, err)

			after := n152_924RequireRelationship(t, h, seed.ID)
			require.Equal(t, before.Type, after.Type)
			require.Equal(t, float64(1), n152_924Number(t, after.Properties, "since"))
			require.Equal(t, "kept", after.Properties["note"])

			if len(messages) != 0 {
				require.Equal(t, before.Properties, after.Properties, "a refused change leaves the relationship as it was")
				return
			}
			require.NotNil(t, updated)
			require.Equal(t, seed.ID, updated.ID, "the relationship keeps its ID")
			require.Equal(t, float64(5), n152_924Number(t, after.Properties, "valid-from"))
		})
	}
}

// A correct change changes the relationship and keeps its ID, its type and the
// properties it did not name, also when the type or a stored property name
// needs backticks. Before the fix every successful change replaced the
// relationship with a new one of a new ID, and a stored name that needed
// backticks made the change fail after the old relationship was deleted.
func TestN152_924CorrectRelationshipChangeKeepsIdentity(t *testing.T) {
	n152_924ForEachParser(t, n152_924CorrectRelationshipChangeKeepsIdentity)
}

func n152_924CorrectRelationshipChangeKeepsIdentity(t *testing.T) {
	cases := []struct {
		name         string
		writtenType  string
		writtenProps string
		mutation     string
		given        map[string]interface{}
		wantType     string
		wantProps    map[string]interface{}
	}{
		{
			name:         "updateRelationship plain",
			writtenType:  "KNOWS",
			writtenProps: "{since: 1, note: 'kept'}",
			mutation:     "updateRelationship",
			given:        map[string]interface{}{"since": 2},
			wantType:     "KNOWS",
			wantProps:    map[string]interface{}{"since": float64(2), "note": "kept"},
		},
		{
			name:         "mergeRelationship plain",
			writtenType:  "KNOWS",
			writtenProps: "{since: 1, note: 'kept'}",
			mutation:     "mergeRelationship",
			given:        map[string]interface{}{"since": 99},
			wantType:     "KNOWS",
			wantProps:    map[string]interface{}{"since": float64(99), "note": "kept"},
		},
		{
			name:         "updateRelationship type needing backticks",
			writtenType:  "`HAS PART`",
			writtenProps: "{since: 1}",
			mutation:     "updateRelationship",
			given:        map[string]interface{}{"since": 2},
			wantType:     "HAS PART",
			wantProps:    map[string]interface{}{"since": float64(2)},
		},
		{
			name:         "mergeRelationship type needing backticks",
			writtenType:  "`HAS PART`",
			writtenProps: "{since: 1}",
			mutation:     "mergeRelationship",
			given:        map[string]interface{}{"since": 2},
			wantType:     "HAS PART",
			wantProps:    map[string]interface{}{"since": float64(2)},
		},
		{
			name:         "updateRelationship stored property name needing backticks",
			writtenType:  "KNOWS",
			writtenProps: "{since: 1, `valid-from`: 5}",
			mutation:     "updateRelationship",
			given:        map[string]interface{}{"since": 2},
			wantType:     "KNOWS",
			wantProps:    map[string]interface{}{"since": float64(2), "valid-from": float64(5)},
		},
		{
			name:         "mergeRelationship stored property name needing backticks",
			writtenType:  "KNOWS",
			writtenProps: "{since: 1, `valid-from`: 5}",
			mutation:     "mergeRelationship",
			given:        map[string]interface{}{"since": 2},
			wantType:     "KNOWS",
			wantProps:    map[string]interface{}{"since": float64(2), "valid-from": float64(5)},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			h := n152_924NewHarness(t)
			seed, before := n152_924SeedRelationship(t, h, testCase.writtenType, testCase.writtenProps)
			require.Equal(t, testCase.wantType, before.Type)

			updated, messages, err := n152_924RequestMutation(context.Background(), h, testCase.mutation, seed, testCase.given)
			require.NoError(t, err)
			require.Empty(t, messages, "the correct change must be applied")

			require.NotNil(t, updated)
			require.Equal(t, seed.ID, updated.ID, "the relationship keeps its ID")
			require.Equal(t, testCase.wantType, updated.Type)
			require.Equal(t, testCase.wantProps, updated.Properties)

			after := n152_924RequireRelationship(t, h, seed.ID)
			require.Equal(t, before.ID, after.ID)
			require.Equal(t, testCase.wantType, after.Type)
			require.Equal(t, testCase.wantProps, after.Properties)
			require.Len(t, n152_924AllRelationships(t, h), 1, "the change creates no second relationship")
		})
	}
}

// An update concerns one relationship. Where three relationships share the
// value of the property `id` that named them, the other two stay and the answer
// reports the one that changed. Before the fix the delete matched every
// relationship with that property value and left one new relationship.
func TestN152_924UpdateConcernsOneRelationship(t *testing.T) {
	n152_924ForEachParser(t, n152_924UpdateConcernsOneRelationship)
}

func n152_924UpdateConcernsOneRelationship(t *testing.T) {
	seedShared := func(t *testing.T, h *n152_924Harness) n152_924Seed {
		t.Helper()
		start := n152_924CreateNode(t, h, "N152924Start")
		end := n152_924CreateNode(t, h, "N152924End")
		n152_924MustCypher(t, h,
			"MATCH (a), (b) WHERE id(a) = $start AND id(b) = $end "+
				"CREATE (a)-[r1:KNOWS {id: 'shared', n: 1}]->(b), "+
				"(a)-[r2:KNOWS {id: 'shared', n: 2}]->(b), "+
				"(b)-[r3:KNOWS {id: 'shared', n: 3}]->(a)",
			map[string]interface{}{"start": start, "end": end})
		require.Len(t, n152_924AllRelationships(t, h), 3, "the starting point holds three relationships")
		return n152_924Seed{StartID: start, EndID: end, Type: "KNOWS"}
	}

	t.Run("updateRelationship by the shared value of the property id", func(t *testing.T) {
		h := n152_924NewHarness(t)
		seedShared(t, h)

		updated, messages, err := h.update(context.Background(), n152_924Seed{ID: "shared"}, map[string]interface{}{"since": 2})
		require.NoError(t, err)
		require.Empty(t, messages, "the reported change is a correct one")
		require.NotNil(t, updated)

		relationships := n152_924AllRelationships(t, h)
		require.Len(t, relationships, 3, "the other relationships that share the value of the property id stay")

		ns := make([]float64, 0, len(relationships))
		changed := 0
		for _, relationship := range relationships {
			require.Equal(t, "shared", relationship.Properties["id"], "every relationship keeps its own properties")
			ns = append(ns, n152_924Number(t, relationship.Properties, "n"))
			since, hasSince := relationship.Properties["since"]
			if !hasSince {
				continue
			}
			changed++
			require.Equal(t, float64(2), since)
			require.Equal(t, relationship.ID, updated.ID, "the answer reports the relationship that changed")
			require.Equal(t, relationship.Properties["n"], updated.Properties["n"])
			require.Equal(t, "shared", updated.Properties["id"])
		}
		sort.Float64s(ns)
		require.Equal(t, []float64{1, 2, 3}, ns)
		require.Equal(t, 1, changed, "an update concerns one relationship")
		require.Equal(t, float64(2), n152_924Number(t, updated.Properties, "since"))
	})

	t.Run("mergeRelationship changes one relationship and keeps the others", func(t *testing.T) {
		h := n152_924NewHarness(t)
		seed := seedShared(t, h)

		merged, messages, err := h.merge(context.Background(), seed, map[string]interface{}{"since": 2})
		require.NoError(t, err)
		require.Empty(t, messages)
		require.NotNil(t, merged)

		relationships := n152_924AllRelationships(t, h)
		require.Len(t, relationships, 3, "no relationship is removed")
		changed := 0
		for _, relationship := range relationships {
			require.Equal(t, "shared", relationship.Properties["id"])
			since, hasSince := relationship.Properties["since"]
			if !hasSince {
				continue
			}
			changed++
			require.Equal(t, float64(2), since)
			require.Equal(t, relationship.ID, merged.ID)
		}
		require.Equal(t, 1, changed, "a merge concerns one relationship")
	})

	// The reported way round: the same change by Cypher SET keeps all three.
	t.Run("control: Cypher SET keeps all three", func(t *testing.T) {
		h := n152_924NewHarness(t)
		_ = seedShared(t, h)

		n152_924MustCypher(t, h, "MATCH ()-[r:KNOWS]->() WHERE r.id = 'shared' SET r.since = 2", nil)

		relationships := n152_924AllRelationships(t, h)
		require.Len(t, relationships, 3)
		for _, relationship := range relationships {
			require.Equal(t, float64(2), n152_924Number(t, relationship.Properties, "since"))
		}
	})
}

// Another client sees the relationship at every moment while it is changed:
// before the change or after it, never neither. Before the fix the change was
// a deletion followed by a creation, so a reader found no relationship in a
// third to a half of its counts.
func TestN152_924RelationshipVisibleDuringChange(t *testing.T) {
	for _, mutation := range []string{"updateRelationship", "mergeRelationship"} {
		t.Run(mutation, func(t *testing.T) {
			h := n152_924NewHarness(t)
			seed, _ := n152_924SeedRelationship(t, h, "KNOWS", "{since: 1, note: 'kept'}")
			deadline := time.Now().Add(500 * time.Millisecond)

			var wait sync.WaitGroup
			var writes, reads, missing atomic.Int64
			problems := make(chan string, 4)

			wait.Add(2)
			go func() {
				defer wait.Done()
				for time.Now().Before(deadline) {
					ctx, cancel := context.WithTimeout(context.Background(), n152_924RequestTimeout)
					_, messages, err := n152_924RequestMutation(ctx, h, mutation, seed, map[string]interface{}{"since": 2})
					cancel()
					if err != nil {
						problems <- fmt.Sprintf("write failed: %v", err)
						return
					}
					if len(messages) != 0 {
						problems <- fmt.Sprintf("write refused: %v", messages)
						return
					}
					writes.Add(1)
				}
			}()
			go func() {
				defer wait.Done()
				for time.Now().Before(deadline) {
					ctx, cancel := context.WithTimeout(context.Background(), n152_924RequestTimeout)
					_, found, messages, err := h.readRelationship(ctx, seed.ID)
					cancel()
					if err != nil {
						problems <- fmt.Sprintf("read failed: %v", err)
						return
					}
					if len(messages) != 0 {
						problems <- fmt.Sprintf("read refused: %v", messages)
						return
					}
					reads.Add(1)
					if !found {
						missing.Add(1)
					}
				}
			}()
			wait.Wait()
			close(problems)
			for problem := range problems {
				t.Error(problem)
			}

			require.Greater(t, writes.Load(), int64(0), "the writer made no change")
			require.Greater(t, reads.Load(), int64(0), "the reader made no count")
			require.Zero(t, missing.Load(),
				"another client found no relationship in %d of %d counts while it was being changed",
				missing.Load(), reads.Load())
		})
	}
}

// A client that gives up its call may have its change made or not, but the
// relationship is still there afterwards with its own ID. Before the fix a call
// given up after the deletion committed lost the relationship.
func TestN152_924CancelledRelationshipChangeKeepsRelationship(t *testing.T) {
	for _, mutation := range []string{"updateRelationship", "mergeRelationship"} {
		t.Run(mutation, func(t *testing.T) {
			h := n152_924NewHarness(t)

			// One complete call measures the deadlines the client gives up at.
			seed, _ := n152_924SeedRelationship(t, h, "KNOWS", "{since: 1, note: 'kept'}")
			began := time.Now()
			_, messages, err := n152_924RequestMutation(context.Background(), h, mutation, seed, map[string]interface{}{"since": 2})
			require.NoError(t, err)
			require.Empty(t, messages)
			callDuration := time.Since(began)
			require.Greater(t, callDuration, time.Duration(0))

			const attempts = 24
			for attempt := 1; attempt <= attempts; attempt++ {
				note := fmt.Sprintf("kept-%d", attempt)
				seed, _ := n152_924SeedRelationship(t, h, "KNOWS", fmt.Sprintf("{since: 1, note: '%s'}", note))

				// The deadlines run across one call's own duration, as the
				// reported client's did.
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(attempt)*callDuration/attempts)
				returned := make(chan struct{})
				go func() {
					defer close(returned)
					_, _, _ = n152_924RequestMutation(ctx, h, mutation, seed, map[string]interface{}{"since": 2})
				}()
				select {
				case <-returned:
				case <-time.After(n152_924RequestTimeout):
					cancel()
					t.Fatalf("attempt %d: the call did not return within %s", attempt, n152_924RequestTimeout)
				}
				cancel()

				readCtx, readCancel := context.WithTimeout(context.Background(), n152_924RequestTimeout)
				relationship, found, readMessages, readErr := h.readRelationship(readCtx, seed.ID)
				readCancel()
				require.NoError(t, readErr, "attempt %d", attempt)
				require.Empty(t, readMessages, "attempt %d", attempt)
				require.True(t, found, "attempt %d: the relationship is gone after a call the client gave up", attempt)
				require.Equal(t, seed.ID, relationship.ID)
				require.Equal(t, "KNOWS", relationship.Type)
				require.Equal(t, note, relationship.Properties["note"])
				require.Contains(t, []interface{}{float64(1), float64(2)}, relationship.Properties["since"],
					"attempt %d: a given-up call may be made or not, and leaves only the old or the new value", attempt)
			}
		})
	}
}

// The existing access control of both mutations is unchanged: a principal
// without write permission is refused and the relationship stays as it was.
func TestN152_924RelationshipChangeRequiresWriteAccess(t *testing.T) {
	h := n152_924NewHarness(t)
	seed, before := n152_924SeedRelationship(t, h, "KNOWS", "{since: 1, note: 'kept'}")

	readOnly := auth.WithRequestEntitlementResolver(context.Background(), func(database string, permission auth.Permission) bool {
		return permission == auth.PermRead
	})

	for _, mutation := range []string{"updateRelationship", "mergeRelationship"} {
		t.Run(mutation+" refused without write access", func(t *testing.T) {
			_, messages, err := n152_924RequestMutation(readOnly, h, mutation, seed, map[string]interface{}{"since": 2})
			require.NoError(t, err)
			require.NotEmpty(t, messages, "a change without write permission must be refused")
			n152_924RequireUnchanged(t, h, seed.ID, before)
		})
	}

	// Sensitivity control: the same change with write access is applied.
	t.Run("control: the same change with write access", func(t *testing.T) {
		_, messages, err := n152_924RequestMutation(context.Background(), h, "updateRelationship", seed, map[string]interface{}{"since": 2})
		require.NoError(t, err)
		require.Empty(t, messages)
		after := n152_924RequireRelationship(t, h, seed.ID)
		require.Equal(t, float64(2), n152_924Number(t, after.Properties, "since"))
	})
}
