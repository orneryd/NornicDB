package cypher

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// What the two ways to project a graph share: CALL gds.graph.project, which
// reads the stored graph, and the aggregation RETURN gds.graph.project(...),
// which reads its statement's rows.

// newGraphProjection is an empty projection called name.
func newGraphProjection(name, database string) *GraphProjection {
	return &GraphProjection{
		Name:                     name,
		Database:                 database,
		NodeLabels:               make(map[string][]string),
		NodeProperties:           make(projectedNodePropertyValueMap),
		NodePropertyTypes:        make(map[string]string),
		NodePropertyKeys:         make(map[string][]string),
		RelationshipPropertyKeys: make(map[string][]string),
		NodeProjection:           make(map[string]interface{}),
		RelationshipProjection:   make(map[string]interface{}),
		CreatedAt:                time.Now(),
	}
}

// requireNewGraphName refuses what GDS doesn't take as the name of a new graph.
func requireNewGraphName(name string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return localizedError(localization.CypherGraphProceduresGraphNameBlank(name), nil)
	}
	if trimmed != name {
		return localizedError(localization.CypherGraphProceduresGraphNameWhitespace(name), nil)
	}
	return nil
}

// storeNodeProperty keeps a node's projected value, as gdsConvertPropertyValue
// returned it.
func (p *GraphProjection) storeNodeProperty(id, key string, exact interface{}) {
	if p.NodeProperties[id] == nil {
		p.NodeProperties[id] = make(map[string]interface{})
	}
	p.NodeProperties[id][key] = exact
}

// markIntegerNodeID notes that a row gave the node as an INTEGER id.
func (p *GraphProjection) markIntegerNodeID(id string) {
	if p.integerNodeIDs == nil {
		p.integerNodeIDs = make(map[string]bool)
	}
	p.integerNodeIDs[id] = true
}

// nodeIDValue is a node's id as the algorithms return it: the INTEGER that an
// aggregation row gave, as in GDS, or else NornicDB's stored string id (#1165).
func (p *GraphProjection) nodeIDValue(id string) interface{} {
	if p.integerNodeIDs[id] {
		if number, err := strconv.ParseInt(id, 10, 64); err == nil {
			return number
		}
	}
	return id
}

// setCounts notes how many nodes and relationships the finished graph holds.
// Each way to build a graph ends with it, so a graph has its counts before
// anybody sees it, in the catalog or not.
func (p *GraphProjection) setCounts() {
	p.NodeCount, p.RelationshipCount = len(p.NodeIDs), len(p.Relationships)
}

// publish puts the finished projection into the catalog of its database, for
// the login that made it, unless the name is taken; taken words that refusal.
// A statement that was cancelled meanwhile publishes nothing.
func (p *GraphProjection) publish(ctx context.Context, taken func(string) localization.Message) error {
	p.authorizationScope = gdsAuthorizationScope(ctx, p.Database)
	if err := ctx.Err(); err != nil {
		return err
	}
	key := gdsRequestCatalogKey(ctx, p.Database, p.Name)
	projectionsMu.Lock()
	defer projectionsMu.Unlock()
	if _, exists := readGraphProjectionLocked(ctx, key, p.Name); exists {
		return localizedError(taken(p.Name), nil)
	}
	graphProjections[key] = p
	return nil
}

// nodePropertyAvailability is the property keys that every one of labels has
// (every projected label for none), and all keys of the projection in order.
func (p *GraphProjection) nodePropertyAvailability(labels []string) (selected, available []string) {
	if len(labels) == 0 {
		labels = p.Labels
	}
	for _, keys := range p.NodePropertyKeys {
		for _, key := range keys {
			available = appendUnique(available, key)
		}
	}
	sort.Strings(available)
	return commonKeys(p.NodePropertyKeys, labels), available
}
