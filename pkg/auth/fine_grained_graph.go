package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// ErrFineGrainedForbidden is returned when the principal lacks a required
// fine-grained entitlement. Invisible entities use storage.ErrNotFound for
// graph reads.
var ErrFineGrainedForbidden = &FineGrainedPermissionError{}

// FineGrainedDatabaseIdentity resolves a canonical database name to its stable
// database identifier. An empty result means that the target cannot be resolved.
type FineGrainedDatabaseIdentity func(canonicalName string) string

// FineGrainedRequest binds a catalog snapshot to a principal and a catalog
// identity resolver for a request.
type FineGrainedRequest struct {
	Access                 FineGrainedAccess
	DatabaseID             FineGrainedDatabaseIdentity
	HomeDatabaseID         string
	HomeDatabaseName       string
	PasswordChangeRequired bool
	Runtime                *FineGrainedRuntime
	Fingerprint            string
	identity               RequestIdentity
	impersonated           bool
	roles                  []string
	providerSession        *FineGrainedProviderSession
	databaseOwner          func(string) string
}

// IsImpersonated reports that the request executes as another account.
func (r *FineGrainedRequest) IsImpersonated() bool {
	return r != nil && r.impersonated
}

type fineGrainedRequestKey struct{}

// WithFineGrainedRequest associates an admitted principal with ctx.
func WithFineGrainedRequest(ctx context.Context, request *FineGrainedRequest) context.Context {
	if request != nil {
		ctx = storage.WithRestrictedConstraintDiagnostics(ctx)
	}
	return context.WithValue(ctx, fineGrainedRequestKey{}, request)
}

// FineGrainedRequestFromContext returns the request's fine-grained principal,
// when enabled by the request owner.
func FineGrainedRequestFromContext(ctx context.Context) *FineGrainedRequest {
	if ctx == nil {
		return nil
	}
	request, _ := ctx.Value(fineGrainedRequestKey{}).(*FineGrainedRequest)
	return request
}

// AllowsDatabase checks a capability on a canonical database target.
func (r *FineGrainedRequest) AllowsDatabase(action, database, property string) bool {
	return r.AllowsDatabaseIdentity(action, r.DatabaseID(database), property)
}

// AllowsDatabaseIdentity checks a capability against a captured database ID.
func (r *FineGrainedRequest) AllowsDatabaseIdentity(action, databaseID, property string) bool {
	return r.Access.Allows(action, FineGrainedResource{
		Kind: FineGrainedDatabase, DatabaseID: databaseID, Property: property, HomeDatabaseID: r.HomeDatabaseID,
	})
}

// AllowsNodeIndexPopulation proves that a stored property posting cannot
// expose a node or value hidden from this principal. An index seek may inspect
// posting counts before it hydrates any node, so checking only the returned
// node's permission would disclose hidden matches through plan and timing.
// Conditional, entity-specific, and denied grants retain the scoped scan.
func (r *FineGrainedRequest) AllowsNodeIndexPopulation(database, label, property string) bool {
	if r == nil || label == "" || property == "" || r.DatabaseID == nil {
		return false
	}
	target := FineGrainedResource{
		Kind: FineGrainedNode, DatabaseID: r.DatabaseID(database), HomeDatabaseID: r.HomeDatabaseID,
	}
	return r.Access.allowsConstraintPopulation("graph.node.traverse", target, label, "") &&
		r.Access.allowsConstraintPopulation("graph.node.property.read", target, label, property)
}

type grantDigest struct {
	once sync.Once
	hash [32]byte
	err  error
}

// AccessHash identifies the effective grant rules for a retained read view.
// It keeps two requests with a reused revision string but different grants
// from sharing cached rows or admission decisions.
func (r *FineGrainedRequest) AccessHash() ([32]byte, error) {
	// Only the unmodified role binding is shared. Derived requests and
	// manually constructed access views always hash their complete state.
	memo := r.Access.ruleHash
	if memo != nil && r.Access.boostedDatabase == "" && !r.Access.nativeABAC && r.Access.nativeTags == nil {
		memo.once.Do(func() { memo.hash, memo.err = r.computeAccessHash() })
		return memo.hash, memo.err
	}
	return r.computeAccessHash()
}

func (r *FineGrainedRequest) computeAccessHash() ([32]byte, error) {
	state := struct {
		Rules           []FineGrainedEntitlement
		BoostedDatabase string
		NativeABAC      bool
		NativeTags      []string
	}{r.Access.Rules(), r.Access.boostedDatabase, r.Access.nativeABAC, r.Access.nativeTags}
	rules, err := convert.PropertyJSON.Marshal(state)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(rules), nil
}

// AllowsDBMS checks an operation that affects the server rather than a database.
func (r *FineGrainedRequest) AllowsDBMS(action string, target string) bool {
	return r.Access.Allows(action, FineGrainedResource{Kind: FineGrainedDBMS, Property: target})
}

// Graph binds graph operations to the same policy for both point and
// population reads. The supplied engine determines the transaction snapshot.
func (r *FineGrainedRequest) Graph(engine storage.Engine, database string) storage.Engine {
	if scoped, ok := fineGrainedGraphOf(engine); ok && scoped.request == r && scoped.database == database {
		return engine
	}
	return newFineGrainedGraph(engine, r, database)
}

// FineGrainedEntityID identifies one stored node or relationship incarnation.
// For example, a policy editor uses the ID of the resolved node and its
// persisted creation time to target that node across property updates.
func FineGrainedEntityID(localID string, createdAt time.Time) string {
	if localID == "" {
		return ""
	}
	fingerprint := sha256.New()
	fmt.Fprintf(fingerprint, "%s\x00%d\x00%d", localID, createdAt.Unix(), createdAt.Nanosecond())
	return fmt.Sprintf("%x", fingerprint.Sum(nil))
}

type fineGrainedGraph struct {
	engine     storage.Engine
	request    *FineGrainedRequest
	database   string
	databaseID string
	// reads is told what a statement that writes does not get, or nil.
	reads storage.MutationSourceRecorder
	// lastHidden is what hiddenNames returned last.
	lastHidden atomic.Pointer[[]string]
	// Update and relationship creation may refer to entities bound by this
	// statement's CREATE. These authorizations never widen a graph read.
	createdNodes sync.Map // storage.NodeID -> time.Time
	createdEdges sync.Map // storage.EdgeID -> time.Time
}

var _ storage.Engine = (*fineGrainedGraph)(nil)

// QueryResultProjection preserves decay on authorized values without
// supporting Unwrap, which would also expose unfiltered reads.
func (g *fineGrainedGraph) QueryResultProjection() storage.QueryResultProjection {
	return storage.NewQueryResultProjection(g.engine)
}

func (g *fineGrainedGraph) Namespace() string { return g.database }

func (g *fineGrainedGraph) entityDatabaseID(database string) string {
	if database == "" || database == g.database {
		return g.databaseID
	}
	return g.request.DatabaseID(database)
}

func (g *fineGrainedGraph) nodeResource(node *storage.Node) FineGrainedResource {
	return g.request.nodeResource(g.entityDatabaseID(node.Identity().Database), node)
}

func (r *FineGrainedRequest) nodeResource(databaseID string, node *storage.Node) FineGrainedResource {
	return FineGrainedResource{
		Kind: FineGrainedNode, DatabaseID: databaseID,
		Types: node.Labels, EntityID: FineGrainedEntityID(node.Identity().LocalID, node.CreatedAt),
		EntityProperties: node.Properties, HomeDatabaseID: r.HomeDatabaseID,
	}
}

// AllowsManagedEmbedding checks the actual labels and fields a provider
// consumes, plus the target's managed-vector write privilege.
func (r *FineGrainedRequest) AllowsManagedEmbedding(database string, node *storage.Node, input storage.EmbeddingTextPolicy, allProperties bool) bool {
	if !r.CanAccessDatabase(database) {
		return false
	}
	target := r.nodeResource(r.DatabaseID(database), node)
	if !r.Access.Allows("graph.node.traverse", target) || !r.Access.Allows("graph.node.embedding.set", target) {
		return false
	}
	for property := range node.Properties {
		if !input.SelectsProperty(property) || (!allProperties && !input.FeedsText(property)) {
			continue
		}
		target.Property = property
		if !r.Access.Allows("graph.node.property.read", target) {
			return false
		}
	}
	return true
}

func (g *fineGrainedGraph) edgeResource(edge *storage.Edge) FineGrainedResource {
	return FineGrainedResource{
		Kind: FineGrainedRelationship, DatabaseID: g.entityDatabaseID(edge.Database),
		Types: []string{edge.Type}, EntityID: FineGrainedEntityID(edge.Identity().LocalID, edge.CreatedAt),
		EntityProperties: edge.Properties, HomeDatabaseID: g.request.HomeDatabaseID,
	}
}

func (g *fineGrainedGraph) projectNode(node *storage.Node) *storage.Node {
	target := g.nodeResource(node)
	if !g.request.Access.Allows("graph.node.traverse", target) {
		return nil
	}
	projected := *node
	projected.Labels = slices.Clone(node.Labels)
	projected.Properties = g.readProperties("graph.node.property.read", target)
	if !g.request.Access.Allows("graph.node.embedding.read", target) {
		projected.NamedEmbeddings, projected.ChunkEmbeddings, projected.EmbedMeta = nil, nil, nil
	} else if !g.request.Access.allowsAllEntityProperties("graph.node.property.read", target) {
		projected.ChunkEmbeddings, projected.EmbedMeta = nil, nil
	}
	return &projected
}

func (g *fineGrainedGraph) projectEdge(ctx context.Context, edge *storage.Edge) (*storage.Edge, error) {
	return g.projectEdgeAt(ctx, edge, nil)
}

// projectEdgeAt keeps the whole endpoint walk on the supplied comparison cut.
func (g *fineGrainedGraph) projectEdgeAt(ctx context.Context, edge *storage.Edge, read *storage.MutationEndpointReader) (*storage.Edge, error) {
	// Authorize every referenced relationship and its endpoints in the
	// caller's graph. A shared ancestor (or a cycle) is visited only once.
	var seen map[storage.EntityIdentity]bool
	work := []*storage.Edge{edge}
	for len(work) > 0 {
		current := work[len(work)-1]
		work = work[:len(work)-1]
		if !g.request.Access.Allows("graph.relationship.traverse", g.edgeResource(current)) {
			return nil, nil
		}
		for _, endpoint := range [...]storage.EntityIdentity{current.StartIdentity(), current.EndIdentity()} {
			if id, rel := storage.ParseEdgeEndpointID(storage.NodeID(endpoint.LocalID)); rel {
				endpoint.LocalID = string(id)
				if seen[endpoint] {
					continue
				}
				key, local := endpoint.LookupID(g.engine, "5")
				if !local {
					return nil, nil
				}
				var other *storage.Edge
				var err error
				if read == nil {
					other, err = g.engine.GetEdge(g.forRights(ctx), storage.EdgeID(key))
				} else if read.Edge != nil {
					other, err = read.Edge(storage.EdgeID(key))
				} else {
					// A node-only reader cannot authorize a relationship endpoint.
					return nil, nil
				}
				if errors.Is(err, storage.ErrNotFound) {
					return nil, nil
				}
				if err != nil {
					return nil, err
				}
				if seen == nil {
					seen = make(map[storage.EntityIdentity]bool)
				}
				seen[endpoint] = true
				work = append(work, other)
				continue
			}
			id, local := endpoint.NodeLookupID(g.engine)
			if !local {
				return nil, nil
			}
			var node *storage.Node
			var err error
			if read == nil {
				node, err = g.engine.GetNode(g.forRights(ctx), id)
			} else {
				node, err = read.Node(id)
			}
			if errors.Is(err, storage.ErrNotFound) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if !g.request.Access.Allows("graph.node.traverse", g.nodeResource(node)) {
				return nil, nil
			}
		}
	}
	target := g.edgeResource(edge)
	projected := *edge
	projected.Properties = g.readProperties("graph.relationship.property.read", target)
	return &projected, nil
}

func (g *fineGrainedGraph) readProperties(action string, target FineGrainedResource) map[string]any {
	properties := make(map[string]any)
	for key, value := range target.EntityProperties {
		target.Property = key
		if g.request.Access.Allows(action, target) {
			properties[key] = value
		}
	}
	return properties
}

func (g *fineGrainedGraph) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	node, err := g.engine.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	if visible := g.visibleNode(node); visible != nil {
		return visible, nil
	}
	return nil, storage.ErrNotFound
}

func (g *fineGrainedGraph) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	edge, err := g.engine.GetEdge(ctx, id)
	if err != nil {
		return nil, err
	}
	visible, err := g.visibleEdge(ctx, edge)
	if err == nil && visible == nil {
		err = storage.ErrNotFound
	}
	return visible, err
}

// ReadRelationshipSearchHit returns the graph-visible relationship and
// whether its managed embedding may be scored under the caller's source access.
func ReadRelationshipSearchHit(ctx context.Context, engine storage.Engine, id storage.EdgeID) (*storage.Edge, bool, error) {
	graph, scoped := fineGrainedGraphOf(engine)
	if !scoped {
		edge, err := engine.GetEdge(ctx, id)
		return edge, err == nil, err
	}
	edge, err := graph.engine.GetEdge(ctx, id)
	if err != nil {
		return nil, false, err
	}
	projected, err := graph.visibleEdge(ctx, edge)
	if err != nil {
		return nil, false, err
	}
	if projected == nil {
		return nil, false, storage.ErrNotFound
	}
	target := graph.edgeResource(edge)
	eligible := graph.request.Access.Allows("graph.relationship.embedding.read", target) &&
		graph.request.Access.allowsAllEntityProperties("graph.relationship.property.read", target)
	return projected, eligible, nil
}

func (g *fineGrainedGraph) visibleNodes(nodes []*storage.Node, err error) ([]*storage.Node, error) {
	if err != nil {
		return nil, err
	}
	var visible []*storage.Node
	for _, node := range nodes {
		if projected := g.visibleNode(node); projected != nil {
			visible = append(visible, projected)
		}
	}
	return visible, nil
}

func (g *fineGrainedGraph) GetNodesByLabel(ctx context.Context, label string) ([]*storage.Node, error) {
	return g.visibleNodes(g.engine.GetNodesByLabel(ctx, label))
}

func (g *fineGrainedGraph) GetFirstNodeByLabel(ctx context.Context, label string) (*storage.Node, error) {
	return storage.FirstNodeResult(g.GetNodesByLabel(ctx, label))
}

func (g *fineGrainedGraph) AllNodes(ctx context.Context) ([]*storage.Node, error) {
	return g.visibleNodes(g.engine.AllNodes(ctx))
}

func (g *fineGrainedGraph) BatchGetNodes(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	nodes, err := g.engine.BatchGetNodes(ctx, ids)
	if err != nil {
		return nil, err
	}
	return g.visibleNodesByID(nodes), nil
}

// visibleNodesByID is visibleNode for each of nodes, without those that the user may not see.
func (g *fineGrainedGraph) visibleNodesByID(nodes map[storage.NodeID]*storage.Node) map[storage.NodeID]*storage.Node {
	visible := make(map[storage.NodeID]*storage.Node, len(nodes))
	for id, node := range nodes {
		if projected := g.visibleNode(node); projected != nil {
			visible[id] = projected
		}
	}
	return visible
}

// GetNodeWithoutEmbeddings is GetNode without reading the node's vectors.
func (g *fineGrainedGraph) GetNodeWithoutEmbeddings(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	node, err := storage.PassedReads{Engine: g.engine}.GetNodeWithoutEmbeddings(ctx, id)
	if err != nil {
		return nil, err
	}
	if visible := g.visibleNode(node); visible != nil {
		return visible, nil
	}
	return nil, storage.ErrNotFound
}

// BatchGetNodesWithoutEmbeddings is BatchGetNodes without reading the nodes' vectors.
func (g *fineGrainedGraph) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	nodes, err := storage.PassedReads{Engine: g.engine}.BatchGetNodesWithoutEmbeddings(ctx, ids)
	if err != nil {
		return nil, err
	}
	return g.visibleNodesByID(nodes), nil
}

// BatchGetNodesWithoutEmbeddingsSupported reports what the store beneath can do.
func (g *fineGrainedGraph) BatchGetNodesWithoutEmbeddingsSupported() bool {
	return storage.PassedReads{Engine: g.engine}.BatchGetNodesWithoutEmbeddingsSupported()
}

// GetNodeEmbeddingMeta returns the metadata of a node's embedding as the user sees it on the
// node. Both are of one read: the metadata of a second one could belong to a node that has
// been hidden meanwhile.
func (g *fineGrainedGraph) GetNodeEmbeddingMeta(ctx context.Context, id storage.NodeID) (map[string]any, error) {
	node, err := storage.PassedReads{Engine: g.engine}.GetQueryNode(ctx, id)
	if err != nil {
		return nil, err
	}
	if visible := g.visibleNode(node); visible != nil {
		return storage.EmbedMetaWithoutVectors(visible), nil
	}
	return nil, storage.ErrNotFound
}

// StreamNodesByLabelProjected keeps MATCH and LIMIT on the caller's snapshot.
// Apply authorization to every row before it reaches the consumer, even when
// the label reader can prune the properties it decodes.
func (g *fineGrainedGraph) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*storage.Node) error) error {
	if visit == nil {
		return storage.ErrInvalidData
	}
	opts := storage.StreamNodesOptions{Label: label, Projection: properties, ApplyDecayFilter: true, WithEmbeddings: true}
	if reader, ok := g.engine.(storage.ProjectedLabelNodeReader); ok {
		started := false
		err := reader.StreamNodesByLabelProjected(ctx, label, g.request.Access.nodeScanProjection(properties), func(node *storage.Node) error {
			started = true
			return g.visitVisibleNode(node, opts, visit)
		})
		// Some wrappers only know whether the inner store can stream a label
		// when they start the read. Never replay a partially consumed stream.
		if started || err != storage.ErrNotImplemented {
			return err
		}
	}
	// For the mandatory scan kernel Label is only a hint.
	return g.StreamNodesWithOptions(ctx, opts, func(node *storage.Node) error {
		if !slices.Contains(node.Labels, label) {
			return nil
		}
		return visit(node)
	})
}

// ReadNodeSelection decides each node of the selection as BatchGetNodes does: a
// node this principal may not see is not visited, also when only its presence
// is asked, and a property it may not read is left out.
func (g *fineGrainedGraph) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(position int, node *storage.Node) error) error {
	if visit == nil {
		return storage.ErrInvalidData
	}
	presence, properties := selection.Presence, selection.Properties
	if presence {
		properties = []string{}
	}
	selection.Presence, selection.Properties = false, g.request.Access.nodeScanProjection(properties)
	selection.ValuesOnly = false // the decision needs the labels
	if slices.Contains(properties, "has_embedding") {
		// Whether the embedding state may be read depends on every property.
		selection.Properties = nil
	}
	return storage.ReadNodeSelectionThrough(ctx, g.engine, selection, func(position int, node *storage.Node) error {
		return g.visitVisibleNode(node, storage.StreamNodesOptions{Projection: properties}, func(node *storage.Node) error {
			if presence {
				node = nil
			}
			return visit(position, node)
		})
	})
}

// A predicate (including a deny) may depend on a property outside the
// requested projection. Keep the full policy image for those principals.
func (a FineGrainedAccess) nodeScanProjection(properties []string) []string {
	if properties == nil {
		return nil
	}
	for _, rules := range a.grants {
		for _, rule := range rules {
			if rule.Scope.Kind == FineGrainedNode && rule.Scope.Predicate != nil {
				return nil
			}
		}
	}
	return properties
}

// A label-based policy can authorize the filter projection before storage
// hydrates the rest of a matching body. Conditional and ID-based policies
// need the complete, namespace-local image and retain normal admission.
func (g *fineGrainedGraph) canFilterByLabels() bool {
	if g.reads != nil || !storage.SupportsFilteredSelection(g.engine) {
		return false
	}
	for _, rules := range g.request.Access.grants {
		for _, rule := range rules {
			if s := rule.Scope; s.Kind == FineGrainedNode && (s.Predicate != nil || len(s.EntityIDs) != 0) {
				return false
			}
		}
	}
	return true
}

func (g *fineGrainedGraph) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	if visit == nil {
		return storage.ErrInvalidData
	}
	// Property selection and predicates operate on the authorized image. The
	// storage scanner still owns the namespace, label and decay rules.
	scan := opts
	scan.Projection = nil
	scan.PropertyKeysOnly = false // Policy predicates may require values outside the projection.
	scan.IDsOnly = false          // They are about labels and properties.
	scan.PropertyFilter, scan.PropertyFilterProjection, scan.PropertyStringEquals = nil, nil, nil
	scan.LabelPropertyFilter = nil
	scan.ParallelPropertyFilter = false
	scan.ObservePredicateRejection = nil
	// A profiled stream accounts for visible candidates after both storage
	// visibility and the complete graph policy have accepted the node.
	if opts.ParallelPropertyFilter && opts.ObservePredicateRejection == nil && opts.PropertyFilter != nil &&
		!slices.Contains(opts.Projection, "has_embedding") && g.canFilterByLabels() {
		scan.ParallelPropertyFilter = true
		scan.PropertyFilterProjection = opts.PropertyFilterProjection
		if len(scan.PropertyFilterProjection) == 0 && opts.Projection != nil {
			// Resolve authorization on the full kept image. A principal's access
			// to managed embeddings can depend on properties outside the result.
			scan.PropertyFilterProjection = opts.Projection
		}
		scan.LabelPropertyFilter = func(node *storage.Node, properties map[string]any) bool {
			target := g.request.nodeResource(g.databaseID, node)
			target.EntityProperties = properties
			return g.request.Access.Allows("graph.node.traverse", target) && opts.PropertyFilter(g.readProperties("graph.node.property.read", target))
		}
	}
	scan.WithEmbeddings, scan.StripEmbeddings = opts.WithEmbeddings, opts.StripEmbeddings
	return g.engine.StreamNodesWithOptions(ctx, scan, func(node *storage.Node) error {
		return g.visitVisibleNode(node, opts, visit)
	})
}

func (g *fineGrainedGraph) visitVisibleNode(node *storage.Node, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	if node == nil {
		return nil
	}
	projected := g.visibleNode(node)
	if projected == nil {
		return nil
	}
	if opts.PropertyFilter != nil && !opts.PropertyFilter(projected.Properties) {
		if observe := opts.ObservePredicateRejection; observe != nil {
			observe(projected.Labels)
		}
		g.hide(node, nil) // The storage scanner hands out none that its filter turns away.
		return nil
	}
	if opts.Projection != nil {
		projected.MarkPartialImage()
		maps.DeleteFunc(projected.Properties, func(key string, _ any) bool {
			return !slices.Contains(opts.Projection, key)
		})
	}
	return visit(projected)
}

func (g *fineGrainedGraph) visibleEdges(ctx context.Context, edges []*storage.Edge, readErr error) ([]*storage.Edge, error) {
	if readErr != nil {
		return nil, readErr
	}
	var visible []*storage.Edge
	for _, edge := range edges {
		projected, err := g.visibleEdge(ctx, edge)
		if err != nil {
			return nil, err
		}
		if projected != nil {
			visible = append(visible, projected)
		}
	}
	return visible, nil
}

func (g *fineGrainedGraph) ReadAdjacentEdges(ctx context.Context, request storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	headers := request.Headers
	request.Headers = false
	edges, err := g.engine.ReadAdjacentEdges(ctx, request)
	visible, err := g.visibleEdges(ctx, edges, err)
	if headers {
		for _, edge := range visible {
			edge.Properties = nil
			edge.MarkPartialImage()
		}
	}
	return visible, err
}

func (g *fineGrainedGraph) GetEdgeBetween(ctx context.Context, start, end storage.NodeID, relationshipType string) (*storage.Edge, error) {
	request := storage.AdjacentEdgeRead{Direction: storage.AdjacentBetween, Node: start, Other: end}
	if relationshipType != "" {
		request.Types = []string{relationshipType}
	}
	edges, err := g.ReadAdjacentEdges(ctx, request)
	if err != nil {
		return nil, err
	}
	if len(edges) == 0 {
		return nil, storage.ErrNotFound
	}
	return edges[0], nil
}

func (g *fineGrainedGraph) GetEdgesByType(ctx context.Context, relationshipType string) ([]*storage.Edge, error) {
	edges, err := g.engine.GetEdgesByType(ctx, relationshipType)
	return g.visibleEdges(ctx, edges, err)
}

func (g *fineGrainedGraph) AllEdges(ctx context.Context) ([]*storage.Edge, error) {
	edges, err := g.engine.AllEdges(ctx)
	return g.visibleEdges(ctx, edges, err)
}

// ReadGraphMutationVersion retains the original participant failure for
// consumers with an error channel.
func (g *fineGrainedGraph) ReadGraphMutationVersion() (uint64, bool, error) {
	return storage.ReadGraphMutationVersion(g.engine)
}

// GraphMutationVersion preserves the existing search continuation capability.
// On an inaccessible constituent, unsupported=false prevents a partial graph
// revision from validating a cache or continuation.
func (g *fineGrainedGraph) GraphMutationVersion() (uint64, bool) {
	version, supported, err := g.ReadGraphMutationVersion()
	return version, supported && err == nil
}
