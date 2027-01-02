package cypher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"github.com/orneryd/nornicdb/internal/contextslot"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"reflect"
	"strconv"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

const relationshipMergeEdgeIDDomain = "nornicdb:cypher:relationship-merge:v1\x00"

// readMergeRelationshipByID is the relationship MERGE preparation's point read
// of one candidate id: the deterministic identity a create would overwrite. It
// records the one read attempt and the one row an existing relationship
// answered, as the canonical node point reader does for a node.
func readMergeRelationshipByID(ctx context.Context, store storage.Engine, id storage.EdgeID) (*storage.Edge, error) {
	counter := queryprofile.Access(ctx, queryprofile.KindRelationshipByIDSeek, "")
	candidate, err := store.GetEdge(ctx, id)
	queryprofile.EntityReadResult(counter, candidate, err)
	return candidate, err
}

// relationshipMergeIdentityKey returns the full Cypher MERGE identity for a
// bound relationship pattern. Relationship properties in the pattern are
// identity fields; later SET assignments are not.
func relationshipMergeIdentityKey(
	startID storage.NodeID,
	endID storage.NodeID,
	relType string,
	matchProps map[string]interface{},
) string {
	normalized := make(map[string]interface{}, len(matchProps))
	for key, value := range matchProps {
		normalized[key] = normalizeRelationshipMergeIdentityValue(value)
	}
	return string(startID) + "\x00" + relType + "\x00" + string(endID) + "\x00" + unwindMergeKey("", normalized)
}

// normalizeRelationshipMergeIdentityValue canonicalizes values for identity
// comparison and hashing without changing the property representation stored
// on the edge. Badger restores homogeneous arrays as typed slices, so treating
// the concrete Go slice type as identity would make MERGE non-idempotent after
// a restart. A temporal value holds a Go time zone that is another one after a read
// than in a statement, so it goes by the parts that Cypher's equality compares.
func normalizeRelationshipMergeIdentityValue(value interface{}) interface{} {
	normalized := normalizePropValue(value)
	if number, ok := normalized.(float64); ok &&
		!math.IsNaN(number) && !math.IsInf(number, 0) &&
		math.Trunc(number) == number && number >= -(1<<63) && number < (1<<63) {
		return int64(number)
	}
	if key, ok := temporalIdentityParts(normalized, cypherValueEqualityContract); ok {
		return key
	}
	if props, ok := normalized.(map[string]interface{}); ok {
		out := make(map[string]interface{}, len(props))
		for key, item := range props {
			out[key] = normalizeRelationshipMergeIdentityValue(item)
		}
		return out
	}

	rv := reflect.ValueOf(normalized)
	if !rv.IsValid() || (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) {
		return normalized
	}
	out := make([]interface{}, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		out[i] = normalizeRelationshipMergeIdentityValue(rv.Index(i).Interface())
	}
	return out
}

func relationshipMergeIdentityContainsNaN(value interface{}) bool {
	switch typed := value.(type) {
	case float32:
		return math.IsNaN(float64(typed))
	case float64:
		return math.IsNaN(typed)
	case map[string]interface{}:
		for _, item := range typed {
			if relationshipMergeIdentityContainsNaN(item) {
				return true
			}
		}
		return false
	}
	rv := reflect.ValueOf(value)
	if !rv.IsValid() || (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) {
		return false
	}
	for i := 0; i < rv.Len(); i++ {
		if relationshipMergeIdentityContainsNaN(rv.Index(i).Interface()) {
			return true
		}
	}
	return false
}

// deterministicRelationshipMergeEdgeID makes concurrent creation of the same MERGE
// identity contend on one storage key. Different property identities keep
// independent keys and therefore do not serialize each other.
func deterministicRelationshipMergeEdgeID(
	startID storage.NodeID,
	endID storage.NodeID,
	relType string,
	matchProps map[string]interface{},
	collisionOrdinal int,
) storage.EdgeID {
	identity := relationshipMergeIdentityKey(startID, endID, relType, matchProps)
	sum := sha256.Sum256([]byte(
		relationshipMergeEdgeIDDomain + identity + "\x00" + strconv.Itoa(collisionOrdinal),
	))
	return storage.EdgeID("merge-" + hex.EncodeToString(sum[:]))
}

func (e *StorageExecutor) newRelationshipMergeEdgeID(
	startID storage.NodeID,
	endID storage.NodeID,
	relType string,
	matchProps map[string]interface{},
) storage.EdgeID {
	if relationshipMergeIdentityContainsNaN(matchProps) {
		return storage.EdgeID(e.generateID())
	}
	return deterministicRelationshipMergeEdgeID(startID, endID, relType, matchProps, 0)
}

func createRelationshipForMerge(
	ctx context.Context,
	e *StorageExecutor,
	store storage.Engine,
	edge *storage.Edge,
	matchProps map[string]interface{},
	undirected bool,
) (*storage.Edge, bool, error) {
	if err := validatePropertyValues(edge.Properties); err != nil {
		return nil, false, err
	}
	nonReflexiveIdentity := relationshipMergeIdentityContainsNaN(matchProps)
	// A current pair read alone does not reserve an absent relationship. Two
	// transactions can both choose CREATE and the second then fails at commit.
	// Hold the deterministic identity through commit, then repeat the match so
	// a waiter sees its predecessor's committed relationship. NaN identities
	// never match themselves and therefore need no shared create admission.
	if !nonReflexiveIdentity {
		if locker, ok := store.(storage.EntityWriteLocker); ok {
			lockID := edge.ID
			if undirected && edge.StartNode > edge.EndNode {
				lockID = deterministicRelationshipMergeEdgeID(edge.EndNode, edge.StartNode, edge.Type, matchProps, 0)
			}
			if _, err := locker.LockEdgeForWrite(ctx, lockID); err != nil {
				return nil, false, err
			}
			existing, err := findRelationshipForMerge(ctx, store, edge.StartNode, edge.EndNode, edge.Type, matchProps)
			if err != nil {
				return nil, false, err
			}
			if existing == nil && undirected {
				existing, err = findRelationshipForMerge(ctx, store, edge.EndNode, edge.StartNode, edge.Type, matchProps)
				if err != nil {
					return nil, false, err
				}
			}
			if existing != nil {
				return existing, false, nil
			}
		}
	}
	const maxCreateAttempts = 3
	createAttempts := 0

	for {
		if len(matchProps) > 0 && !nonReflexiveIdentity {
			existing, err := selectRelationshipMergeCreateID(ctx, store, edge, matchProps)
			if err != nil {
				return nil, false, err
			}
			if existing != nil {
				return existing, false, nil
			}
		}
		if err := store.CreateEdge(ctx, edge); err != nil {
			var hiddenConflict *storage.HiddenEdgeIdentityConflictError
			if errors.As(err, &hiddenConflict) {
				return nil, false, err
			}
			if !errors.Is(err, storage.ErrAlreadyExists) {
				return nil, false, err
			}
			existing, lookupErr := findRelationshipForMerge(ctx,
				store,
				edge.StartNode,
				edge.EndNode,
				edge.Type,
				matchProps,
			)
			if lookupErr != nil {
				return nil, false, lookupErr
			}
			if existing != nil {
				return existing, false, nil
			}
			createAttempts++
			if createAttempts >= maxCreateAttempts {
				return nil, false, localizedError(localization.CypherMergeRelationshipCreateCollisions(maxCreateAttempts), nil)
			}
			if len(matchProps) == 0 || nonReflexiveIdentity {
				edge.ID = storage.EdgeID(e.generateID())
			}
			continue
		}
		if reporter, ok := store.(interface {
			EdgeCreateWasNoOp(storage.EdgeID) bool
		}); ok && reporter.EdgeCreateWasNoOp(edge.ID) {
			// The transaction holds this image for the hidden relationship now, not the
			// one that an earlier row has completed.
			statementImagesOf(ctx).changedEdge(edge)
			return edge, false, nil
		}
		// A relationship the statement deleted and MERGEd again is re-created at
		// the deleted deterministic identity: the statement now holds a live
		// relationship there, so its ledger takes the mark back before the
		// remaining clauses read, write or return it (#N152-262).
		contextslot.Get[deletedEntities](ctx).created(store, edge.ID)
		return edge, true, nil
	}
}

// selectRelationshipMergeCreateID avoids overwriting a deterministic edge ID
// whose original pattern properties were later changed by SET. The point read
// is required before transactional CreateEdge because a transaction can buffer
// a snapshot-visible committed ID without returning ErrAlreadyExists.
func selectRelationshipMergeCreateID(
	ctx context.Context,
	store storage.Engine,
	edge *storage.Edge,
	matchProps map[string]interface{},
) (*storage.Edge, error) {
	if len(matchProps) == 0 {
		return nil, nil
	}

	candidate, err := readMergeRelationshipByID(ctx, store, edge.ID)
	if err == nil {
		if candidate.StartNode == edge.StartNode &&
			candidate.EndNode == edge.EndNode &&
			relationshipMatchesMergePattern(candidate, edge.Type, matchProps) {
			return candidate, nil
		}
	} else if err != storage.ErrNotFound {
		return nil, err
	} else {
		return nil, nil
	}

	edges, err := store.ReadAdjacentEdges(ctx, statementAdjacentRead(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentBetween, Node: edge.StartNode, Other: edge.EndNode}))
	profileRelationshipBetweenRead(ctx, edges, err)
	if err != nil {
		return nil, err
	}
	firstOrdinal := len(edges)
	for offset := 0; offset <= len(edges); offset++ {
		edge.ID = deterministicRelationshipMergeEdgeID(
			edge.StartNode,
			edge.EndNode,
			edge.Type,
			matchProps,
			firstOrdinal+offset,
		)
		candidate, err = readMergeRelationshipByID(ctx, store, edge.ID)
		switch {
		case err == storage.ErrNotFound:
			return nil, nil
		case err != nil:
			return nil, err
		case candidate.StartNode == edge.StartNode &&
			candidate.EndNode == edge.EndNode &&
			relationshipMatchesMergePattern(candidate, edge.Type, matchProps):
			return candidate, nil
		}
	}
	return nil, localizedError(localization.CypherMergeRelationshipIdentityExhausted(), nil)
}

func relationshipMatchesMergePattern(
	edge *storage.Edge,
	relType string,
	matchProps map[string]interface{},
) bool {
	if edge == nil || edge.Type != relType {
		return false
	}
	for key, want := range matchProps {
		got, ok := edge.Properties[key]
		if !ok || !relationshipMergeValuesEqual(got, want) {
			return false
		}
	}
	return true
}

func relationshipMergeValuesEqual(got, want interface{}) bool {
	got = normalizeRelationshipMergeIdentityValue(got)
	want = normalizeRelationshipMergeIdentityValue(want)
	if equal, decided := relationshipMergeScalarsEqual(got, want); decided {
		return equal
	}
	return relationshipMergeValuesEqualGeneral(got, want)
}

// relationshipMergeValuesEqualGeneral compares two normalized identity
// values of any type: NaN matches nothing, and values that differ only in
// their Go representation (map and list forms) are equal.
func relationshipMergeValuesEqualGeneral(got, want interface{}) bool {
	if relationshipMergeIdentityContainsNaN(got) || relationshipMergeIdentityContainsNaN(want) {
		return false
	}
	if reflect.DeepEqual(got, want) {
		return true
	}
	return reflect.DeepEqual(canonicalUnwindMergeValue(got), canonicalUnwindMergeValue(want))
}

// relationshipMergeScalarsEqual is relationshipMergeValuesEqualGeneral for
// two normalized values of the same scalar type (string, boolean, INTEGER,
// FLOAT), without allocating: a MERGE reads every relationship of its type
// between its endpoints, and most differ. decided is false for any other
// pair, which takes the general comparison.
func relationshipMergeScalarsEqual(got, want interface{}) (equal bool, decided bool) {
	switch g := got.(type) {
	case string:
		if w, ok := want.(string); ok {
			return g == w, true
		}
	case bool:
		if w, ok := want.(bool); ok {
			return g == w, true
		}
	case int64:
		if w, ok := want.(int64); ok {
			return g == w, true
		}
	case float64:
		if w, ok := want.(float64); ok {
			// NaN equals nothing, which == also gives.
			return g == w, true
		}
	}
	return false, false
}

// findRelationshipForMerge returns the first relationship
// findRelationshipsForMerge finds, or nil: for callers that bind one
// relationship per row.
func findRelationshipForMerge(ctx context.Context,
	store storage.Engine,
	startID storage.NodeID,
	endID storage.NodeID,
	relType string,
	matchProps map[string]interface{},
) (*storage.Edge, error) {
	matches, err := findRelationshipsForMerge(ctx, store, startID, endID, relType, matchProps)
	if err != nil || len(matches) == 0 {
		return nil, err
	}
	return matches[0], nil
}

// findRelationshipsForMerge returns every relationship of type relType from
// startID to endID whose properties match matchProps, as a MERGE with bound
// endpoints matches them in Neo4j (Expand(Into) and a property filter). It
// reads only the relationships of that type between the two nodes, and of
// each only the identity properties; a match is read whole.
func findRelationshipsForMerge(ctx context.Context,
	store storage.Engine,
	startID storage.NodeID,
	endID storage.NodeID,
	relType string,
	matchProps map[string]interface{},
) ([]*storage.Edge, error) {
	if relationshipMergeIdentityContainsNaN(matchProps) {
		return nil, nil
	}
	keys := make([]string, 0, len(matchProps))
	for key := range matchProps {
		keys = append(keys, key)
	}
	match := func(edge *storage.Edge) bool {
		return relationshipMatchesMergePattern(edge, relType, matchProps)
	}
	lookup, indexProperties, values, err := declaredRelationshipEquality(ctx, store, relType, matchProps)
	if err != nil {
		return nil, err
	}
	if lookup != nil {
		// MERGE owns a current read even inside a pinned transaction. Narrow
		// only the committed candidates; retain the pair reader's write locks,
		// pending updates, endpoint direction and full identity comparison.
		seek := &storage.EdgePairEquality{Properties: indexProperties, Values: values}
		switch target := store.(type) {
		case *transactionStorageWrapper:
			return target.matchEdgesBetween(ctx, startID, endID, relType, keys, match, storage.CurrentEdgeMatch, seek)
		case storage.EdgesBetweenMatcher:
			return seek.Match(ctx, target, startID, endID, relType, keys, match, storage.CurrentEdgeMatch)
		}
	}
	return storage.MatchEdgesBetween(ctx, store, startID, endID, relType, keys, match, storage.CurrentEdgeMatch)
}
