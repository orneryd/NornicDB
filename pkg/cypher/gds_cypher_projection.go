package cypher

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"time"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// gdsProjectAggregate is GDS's Cypher aggregation projection (#1194).
const gdsProjectAggregate = "gds.graph.project"

// gdsAggregationProjection builds the graph of one RETURN
// gds.graph.project(graphName, sourceNode, targetNode = null, dataConfig =
// null, configuration = null) from its rows, each as it comes: a row is not
// kept. A row gives a source and a target node and a relationship between
// them, whose type and numeric properties are in its dataConfig; a source with
// a null target stands alone. The graph name and the configuration are the
// first row's. The graph is in no catalog before publish.
type gdsAggregationProjection struct {
	arguments  []string // the call's argument texts
	started    time.Time
	projection *GraphProjection // nil before the first row
	undirected []string         // relationship types held in both directions
	inverse    []string         // relationship types to index, only checked
	rows       int
	memory     memoryAccount
}

// add evaluates the call's arguments for row and adds the row to the graph.
func (g *gdsAggregationProjection) add(ctx context.Context, e *StorageExecutor, row pipelineRow) bool {
	err := gdsArity(gdsProjectAggregate, g.arguments, 2, 6)
	if err == nil {
		var values [6]interface{}
		for i, argument := range g.arguments {
			value, ok := e.evaluateRowExpressionWithContext(ctx, argument, row)
			if !ok {
				return false
			}
			values[i] = value
		}
		err = g.addRow(ctx, e, values)
	}
	if err != nil {
		recordExpressionFailure(ctx, err)
	}
	return err == nil
}

func (g *gdsAggregationProjection) addRow(ctx context.Context, e *StorageExecutor, values [6]interface{}) error {
	// The former signature had one more map. GDS refuses three maps and takes no
	// notice of another sixth argument.
	maps := 0
	for _, value := range values[3:] {
		if _, isMap := value.(map[string]interface{}); isMap {
			maps++
		}
	}
	if maps == 3 {
		return localizedError(localization.CypherGraphProceduresConfigParametersMerged(), nil)
	}
	if g.projection == nil {
		g.started = time.Now()
		name, ok := values[0].(string)
		if !ok {
			return localizedError(localization.CypherGraphProceduresConfigValueType("graphName", "String", gdsJavaType(values[0])), nil)
		}
		if err := requireNewGraphName(name); err != nil {
			return err
		}
		projection := newGraphProjection(name, e.databaseName())
		if err := g.configure(projection, values[4]); err != nil {
			return err
		}
		g.projection = projection
	}
	data, err := gdsRowConfiguration(values[3])
	if err != nil {
		return err
	}
	exists := func(id string) bool { return e.storedNodeReadable(ctx, id) }
	source, err := g.addNode(values[1], data, gdsRowSource, exists)
	if err != nil {
		return err
	}
	relationshipType, entries, err := gdsRowRelationship(data)
	if err != nil {
		return err
	}
	index := g.rows
	g.rows++
	if values[2] == nil {
		return nil
	}
	target, err := g.addNode(values[2], data, gdsRowTarget, exists)
	if err != nil {
		return err
	}
	return g.addRelationship("row-"+strconv.Itoa(index), source, target, relationshipType, entries)
}

// gdsRowSide is what a row's dataConfig calls the settings of its source or
// target node, and the variable that GDS's messages use for it.
type gdsRowSide struct{ labels, properties, variable string }

var (
	gdsRowSource = gdsRowSide{"sourceNodeLabels", "sourceNodeProperties", "s"}
	gdsRowTarget = gdsRowSide{"targetNodeLabels", "targetNodeProperties", "t"}
	gdsRowKeys   = []string{gdsRowSource.labels, gdsRowTarget.labels, gdsRowSource.properties, gdsRowTarget.properties, "relationshipType", "relationshipProperties"}
)

// gdsRowConfiguration reads a row's dataConfig. A setting of the source node
// needs its counterpart of the target node, and the other way round.
func gdsRowConfiguration(value interface{}) (*gdsConfig, error) {
	if value == nil {
		return &gdsConfig{}, nil
	}
	entries, ok := value.(map[string]interface{})
	if !ok {
		return nil, localizedError(localization.CypherGraphProceduresConfigValueType("dataConfig", "Map", gdsJavaType(value)), nil)
	}
	data, err := newGDSConfig(entries, gdsRowKeys...)
	if err != nil {
		return nil, err
	}
	for _, pair := range [][2]string{{gdsRowSource.labels, gdsRowTarget.labels}, {gdsRowSource.properties, gdsRowTarget.properties}} {
		source, target := data.has(pair[0]), data.has(pair[1])
		if source && !target {
			return nil, localizedError(localization.CypherGraphProceduresConfigKeyMissingPair(pair[1], pair[0]), nil)
		}
		if target && !source {
			return nil, localizedError(localization.CypherGraphProceduresConfigKeyMissingPair(pair[0], pair[1]), nil)
		}
	}
	return data, nil
}

// addNode adds a row's source or target node and returns its id in the graph.
// A node's labels and properties are its first occurrence's, as in GDS: a
// later row that names it is still checked, but adds only its relationship.
func (g *gdsAggregationProjection) addNode(value interface{}, data *gdsConfig, side gdsRowSide, exists func(id string) bool) (string, error) {
	p := g.projection
	id, integer, err := p.aggregationNodeID(value, exists)
	if err != nil {
		return "", err
	}
	labels, err := gdsRowLabels(data, side)
	if err != nil {
		return "", err
	}
	if _, seen := p.NodeLabels[id]; seen {
		return id, nil
	}
	if len(labels) == 0 {
		labels = []string{"__ALL__"}
	}
	if err := g.memory.grow(2*(stringHeaderBytes+mapEntryBytes+sliceHeaderBytes) + int64(len(id)+len(labels)*stringHeaderBytes)); err != nil {
		return "", err
	}
	p.NodeIDs = append(p.NodeIDs, id)
	if integer {
		p.markIntegerNodeID(id)
	}
	for _, label := range labels {
		p.NodeLabels[id] = appendUnique(p.NodeLabels[id], label)
		p.Labels = appendUnique(p.Labels, label)
	}
	properties := data.value(side.properties)
	if properties == nil {
		return id, nil
	}
	entries, ok := properties.(map[string]interface{})
	if !ok {
		return "", localizedError(localization.CypherGraphProceduresUnsupportedGDSValue(gdsJavaType(properties)), nil)
	}
	for _, key := range appendSortedMapKeys(nil, entries) {
		for _, label := range p.NodeLabels[id] {
			p.NodePropertyKeys[label] = appendUnique(p.NodePropertyKeys[label], key)
		}
		// null is no value. A property has the type of its first value.
		if entries[key] == nil {
			continue
		}
		exact, kind, ok, err := gdsConvertPropertyValue(entries[key], p.NodePropertyTypes[key], false)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", localizedError(localization.CypherGraphProceduresUnsupportedGDSValue(gdsJavaType(entries[key])), nil)
		}
		held := estimateValueBytes(exact)
		if len(p.NodeProperties[id])%propertyMapGroup == 0 {
			held += mapHeaderBytes + propertyMapGroup*(stringHeaderBytes+valueSlotBytes)
		}
		if err := g.memory.grow(held); err != nil {
			return "", err
		}
		p.NodePropertyTypes[key] = kind
		p.storeNodeProperty(id, key, exact)
	}
	return id, nil
}

// aggregationNodeID is the id in the graph of a row's node: a node's own, a
// non-negative INTEGER, which needn't be a stored node's, as in GDS, or the text
// that id() or elementId() gives for a node, which GDS has as an INTEGER. exists
// tells whether the statement can read a stored node of an id.
func (p *GraphProjection) aggregationNodeID(value interface{}, exists func(id string) bool) (id string, integer bool, err error) {
	id, known := p.nodeReference(value)
	switch node := value.(type) {
	case *storage.Node:
		if node == nil {
			return "", false, localizedError(localization.CypherGraphProceduresNodeNotNodeOrInteger("NO_VALUE"), nil)
		}
		return id, false, nil
	case nil:
		return "", false, localizedError(localization.CypherGraphProceduresNodeNotNodeOrInteger("NO_VALUE"), nil)
	case string:
		if _, seen := p.NodeLabels[id]; known && (seen && !p.integerNodeIDs[id] || exists(id)) {
			return id, false, nil
		}
	default:
		if !isIntegerProcedureValue(value) {
			break
		}
		if number := toInt64(value); number < 0 {
			return "", false, localizedError(localization.CypherGraphProceduresNodeIDNegative(strconv.FormatInt(number, 10)), nil)
		}
		return id, true, nil
	}
	return "", false, localizedError(localization.CypherGraphProceduresNodeNotNodeOrInteger(gdsJavaType(value)), nil)
}

// gdsRowLabels are the labels a dataConfig gives the node of a side: a STRING,
// a list of them, or false or null for none. GDS refuses true, its former way
// to ask for every label.
func gdsRowLabels(data *gdsConfig, side gdsRowSide) ([]string, error) {
	if all, isFlag := data.value(side.labels).(bool); isFlag {
		if all {
			return nil, localizedError(localization.CypherGraphProceduresLabelsTrueDeprecated(side.labels, side.variable), nil)
		}
		return nil, nil
	}
	labels, err := data.stringNames(side.labels, true, false)
	if err == nil && containsString(labels, "") {
		return nil, localizedError(localization.CypherGraphProceduresNodeLabelEmpty(), nil)
	}
	return labels, err
}

// gdsRowRelationship is the type and the properties that a dataConfig gives the
// row's relationship. GDS checks them also for a row without a target.
func gdsRowRelationship(data *gdsConfig) (relationshipType string, properties map[string]interface{}, err error) {
	relationshipType = "__ALL__"
	if value := data.value("relationshipType"); value != nil {
		text, ok := value.(string)
		if !ok {
			return "", nil, localizedError(localization.CypherGraphProceduresRelationshipTypeNotString(gdsNeo4jValueType(value)), nil)
		}
		if text == "" {
			return "", nil, localizedError(localization.CypherGraphProceduresRelationshipTypeEmpty(), nil)
		}
		relationshipType = text
	}
	if value := data.value("relationshipProperties"); value != nil {
		var ok bool
		if properties, ok = value.(map[string]interface{}); !ok {
			return "", nil, localizedError(localization.CypherGraphProceduresUnsupportedGDSValue(gdsJavaType(value)), nil)
		}
	}
	return relationshipType, properties, nil
}

// addRelationship adds a row's relationship. A type has the property keys of
// its first relationship, as in GDS: other keys of a later one are dropped, and
// a missing or null value is no value.
func (g *gdsAggregationProjection) addRelationship(id, source, target, relationshipType string, entries map[string]interface{}) error {
	p := g.projection
	keys, typed := p.RelationshipPropertyKeys[relationshipType]
	if !typed {
		keys = appendSortedMapKeys([]string{}, entries)
		p.RelationshipPropertyKeys[relationshipType] = keys
		p.Types = append(p.Types, relationshipType)
	}
	properties := make(map[string]float64, len(entries))
	for _, key := range keys {
		if entries[key] == nil {
			continue
		}
		exact, _, ok, err := gdsConvertPropertyValue(entries[key], "Relationship", false)
		if err != nil {
			return err
		}
		if !ok {
			return localizedError(localization.CypherGraphProceduresUnsupportedGDSValue(gdsJavaType(entries[key])), nil)
		}
		properties[key] = exact.(float64)
	}
	held := int64(projectedRelationshipBytes + mapHeaderBytes + len(id))
	held += int64((len(properties)+propertyMapGroup-1)/propertyMapGroup) * propertyMapGroup * (stringHeaderBytes + 8)
	if err := g.memory.grow(held); err != nil {
		return err
	}
	p.Relationships = append(p.Relationships, ProjectedRelationship{ID: id, Source: source, Target: target, Type: relationshipType, Properties: properties})
	return nil
}

// projectedRelationshipBytes is a relationship's estimated size without its
// properties: four strings and a map.
const projectedRelationshipBytes = 4*stringHeaderBytes + sliceHeaderBytes

// propertyMapGroup is the number of entries for which a Go map takes room at
// once. Each node and relationship has a map of its own.
const propertyMapGroup = 8

// configure reads the configuration argument of the first row and writes it to
// projection as GDS reports it. Keys that GDS doesn't know are ignored, as GDS
// ignores them here.
func (g *gdsAggregationProjection) configure(projection *GraphProjection, value interface{}) error {
	entries, isMap := value.(map[string]interface{})
	if !isMap && value != nil {
		return localizedError(localization.CypherGraphProceduresConfigValueType("configuration", "Map", gdsJavaType(value)), nil)
	}
	c := &gdsConfig{entries: entries}
	var err error
	if g.undirected, err = c.stringNames("undirectedRelationshipTypes", false, false); err != nil {
		return err
	}
	if g.inverse, err = c.stringNames("inverseIndexedRelationshipTypes", false, false); err != nil {
		return err
	}
	concurrency := int64(4)
	if given := c.value("readConcurrency"); given != nil {
		if !isIntegerProcedureValue(given) {
			return localizedError(localization.CypherGraphProceduresUnsupportedConcurrency(gdsJavaType(given)), nil)
		}
		if concurrency = toInt64(given); concurrency < 1 {
			return localizedError(localization.CypherGraphProceduresConcurrencyBelowOne(strconv.FormatInt(concurrency, 10)), nil)
		}
	}
	jobID, err := c.jobID()
	if err != nil {
		return err
	}
	logProgress, given, err := c.boolean("logProgress")
	if err != nil {
		return err
	}
	projection.Configuration = map[string]interface{}{
		"undirectedRelationshipTypes": stringsToInterfaces(g.undirected), "inverseIndexedRelationshipTypes": stringsToInterfaces(g.inverse),
		"readConcurrency": concurrency, "jobId": jobID, "logProgress": logProgress || !given,
	}
	return nil
}

// publish finishes the graph, puts it into the catalog and returns GDS's
// result.
func (g *gdsAggregationProjection) publish(ctx context.Context) (interface{}, error) {
	p := g.projection
	inverse, err := p.namedTypes(g.inverse, localization.CypherGraphProceduresInverseTypesNotProjected)
	if err != nil {
		return nil, err
	}
	undirected, err := p.namedTypes(g.undirected, localization.CypherGraphProceduresUndirectedTypesNotProjected)
	if err != nil {
		return nil, err
	}
	for _, relationshipType := range p.Types {
		if containsString(undirected, relationshipType) && containsString(inverse, relationshipType) {
			return nil, localizedError(localization.CypherGraphProceduresUndirectedInverseIndexed(relationshipType), nil)
		}
	}
	for _, keys := range p.NodePropertyKeys {
		for _, key := range keys {
			if p.NodePropertyTypes[key] == "" {
				return nil, localizedError(localization.CypherGraphProceduresPropertyTypeUnknown(), nil)
			}
		}
	}
	// GDS holds an undirected relationship both ways.
	work := algorithmWorkFor(ctx)
	for _, relationship := range p.Relationships {
		if err := work.charge(); err != nil {
			return nil, err
		}
		if !containsString(undirected, relationship.Type) {
			continue
		}
		if err := g.memory.grow(projectedRelationshipBytes); err != nil {
			return nil, err
		}
		relationship.Source, relationship.Target = relationship.Target, relationship.Source
		p.Relationships = append(p.Relationships, relationship)
	}
	p.setCounts()
	// The nodes keep the order in which the rows named them first, which is
	// GDS's node mapping: it decides Louvain's community ids and similarity's
	// ties.
	if err := g.memory.grow(int64(len(p.NodeIDs)) * (stringHeaderBytes + 8 + mapEntryBytes)); err != nil {
		return nil, err
	}
	p.nodeIndex = gdsPositions(p.NodeIDs)
	p.relationshipTypeOrder = gdsRelationshipTypeOrder(append([]string(nil), p.Types...), 0)
	sort.Strings(p.Labels)
	sort.Strings(p.Types)
	p.schema = p.aggregationSchema(undirected)
	query := runningStatementText(ctx)
	p.Configuration["query"] = query
	if err := p.publish(ctx, localization.CypherGraphProceduresGraphExistsAggregation); err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"graphName": p.Name, "nodeCount": int64(p.NodeCount), "relationshipCount": int64(p.RelationshipCount),
		"projectMillis": time.Since(g.started).Milliseconds(), "configuration": p.Configuration, "query": query,
	}, nil
}

// namedTypes are the projected relationship types that types names, every one
// for '*'; refusal words the error for a type that no row gave.
func (p *GraphProjection) namedTypes(types []string, refusal func(types, projected string) localization.Message) ([]string, error) {
	if containsString(types, "*") {
		return p.Types, nil
	}
	if missing := missingNames(types, p.Types); len(missing) > 0 {
		return nil, localizedError(refusal("["+strings.Join(missing, ", ")+"]", gdsNameList(p.Types)), nil)
	}
	return types, nil
}

// aggregationSchema is the graph's schema as GDS reports it. Relationship
// properties are TRANSIENT, since no stored property stands behind them, and a
// graph without relationships has no types.
func (p *GraphProjection) aggregationSchema(undirected []string) map[string]interface{} {
	var nodes, relationships []gdsElementSpec
	propertyTypes := make(map[string]string)
	for _, label := range p.Labels {
		spec := gdsElementSpec{name: label}
		for _, key := range p.NodePropertyKeys[label] {
			spec.properties = append(spec.properties, gdsPropertySpec{key: key})
			propertyTypes[gdsPropertyTypeKey(label, key)] = p.NodePropertyTypes[key]
		}
		nodes = append(nodes, spec)
	}
	for _, relationshipType := range p.Types {
		spec := gdsElementSpec{name: relationshipType, orientation: "NATURAL", transient: true}
		if containsString(undirected, relationshipType) {
			spec.orientation = "UNDIRECTED"
		}
		for _, key := range p.RelationshipPropertyKeys[relationshipType] {
			spec.properties = append(spec.properties, gdsPropertySpec{key: key, aggregation: "NONE"})
		}
		relationships = append(relationships, spec)
	}
	return gdsGraphSchema(nodes, relationships, propertyTypes)
}

// gdsNeo4jValueType is the Neo4j value type that GDS's message about
// relationshipType names.
func gdsNeo4jValueType(value interface{}) string {
	if _, isNumber := valueconvert.ReadNumber(value); isNumber {
		return "NUMBER"
	}
	return strings.ToUpper(gdsJavaType(value))
}
