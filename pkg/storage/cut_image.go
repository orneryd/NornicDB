package storage

import "slices"

// An image of a node or a relationship is whole when it has all labels and properties
// that the stored entity has. That is settled once, where the image is built. Who reads it
// from the stored record claims nothing: declareReadOf compares what was read with what the
// record has. Who has the whole entity in hand, because it is being stored or because its
// record is decoded in one piece, says so with DeclareWhole. Every copy of an image takes
// the word along, and whatever leaves something out of one takes it back.
//
// An image is not whole unless somebody has said so. A statement that writes holds one
// image of each entity and stores it, so one that lacks something and passes for whole
// takes the rest of the entity away, without an error (N152-1502). Whoever forgets to say
// that an image is whole costs its writer a second read, and nothing else. For the same
// reason a version from history and a hit of a search never say it: they can have all that
// there is, but not as it is now.
//
// Vectors and the metadata of an embedding are no part of this: they are stored apart, a
// read leaves them out unless they are asked for, and an update keeps them. And what a user
// with limited rights sees is the whole of it for that user, whose writes leave the rest
// alone (pkg/auth).

// wholeNodeRuntime is the record of an image that is whole and has nothing else to tell.
var wholeNodeRuntime = &nodeRuntime{whole: true}

// IsWhole reports whether the image has all labels and properties of the stored node.
func (node *Node) IsWhole() bool { return node != nil && node.runtime != nil && node.runtime.whole }

// IsWhole reports the same for a relationship.
func (edge *Edge) IsWhole() bool { return edge != nil && edge.whole }

// declareReadOf is for who has read the image from a record with so many properties. The
// record itself has the number, so an image with fewer of them is not whole, whatever its
// reader wanted to read. A number below zero is for a read of the names alone.
func (node *Node) declareReadOf(stored int) {
	if len(node.Properties) == stored {
		node.DeclareWhole()
	}
}

// declareReadOf does so for a relationship.
func (edge *Edge) declareReadOf(stored int) { edge.whole = len(edge.Properties) == stored }

// DeclareWhole is for who has the whole entity in hand, and for nobody else. Nothing
// compares it, so a test lists those who may say it, and why they know
// (mayDeclareWhole).
//
// For example, CREATE knows all that the new node has:
//
//	node := &storage.Node{ID: id, Labels: labels, Properties: properties}
//	node.DeclareWhole()
func (node *Node) DeclareWhole() {
	if node.runtime == nil {
		node.runtime = wholeNodeRuntime
		return
	}
	if !node.runtime.whole {
		state := *node.runtime
		state.whole, state.metadata.historic = true, false
		node.setRuntimeState(state)
	}
}

// DeclareWhole does so for a relationship.
func (edge *Edge) DeclareWhole() { edge.whole, edge.historic = true, false }

// DeclareCut takes back that the image is whole. A cut image does not stand for the
// stored body any more, so the identity of that body goes, too. Rows that are cut from
// one cached image share a record, instead of having one each.
func (node *Node) DeclareCut() {
	if !node.IsWhole() {
		return
	}
	state := *node.runtime
	node.runtime = nil
	node.setRuntimeState(nodeRuntime{
		metadata: state.metadata, currentReadOrigin: state.currentReadOrigin, writeOwnedReadOrigin: state.writeOwnedReadOrigin,
		handed: state.handed, eventEmbeddingDimensions: state.eventEmbeddingDimensions,
	})
}

// DeclareCut does so for a relationship.
func (edge *Edge) DeclareCut() { edge.whole = false }

// IsHistoric reports whether the image is from another point in time (db.temporal.asOf). It is
// of another state, whole or not: no image of the present stands in its place, it stands in
// the place of none, and no change of the entity reaches it. So this comes before HasAllOf,
// which compares images of one state, and a statement does not hold such an image at all.
// Two images of one older state need not share either: nothing changes one of them but what
// a statement assigns through its own name.
func (node *Node) IsHistoric() bool {
	return node != nil && node.runtime != nil && node.runtime.metadata.historic
}

// IsHistoric reports the same for a relationship.
func (edge *Edge) IsHistoric() bool { return edge != nil && edge.historic }

// DeclareHistoric is for who reads what an entity was at another point in time. Every copy takes
// the word along. Nothing fills such an image with the present state: who writes through it
// stores a present one (Present).
func (node *Node) DeclareHistoric() {
	node.DeclareCut()
	metadata := node.RuntimeMetadata()
	metadata.historic = true
	node.SetRuntimeMetadata(metadata)
}

// DeclareHistoric does so for a relationship.
func (edge *Edge) DeclareHistoric() { edge.whole, edge.historic = false, true }

// Present is an image of the node as it is now, of which nothing has been read yet.
func (node *Node) Present() *Node {
	present := &Node{ID: node.ID}
	present.SetRuntimeMetadata(NodeRuntimeMetadata{Database: node.RuntimeMetadata().Database})
	return present
}

// Present is the same for a relationship.
func (edge *Edge) Present() *Edge {
	return &Edge{Database: edge.Database, ID: edge.ID, StartNode: edge.StartNode, EndNode: edge.EndNode, Type: edge.Type}
}

// declareCutOfBody is DeclareCut for the input of an embedding, which still has to name the
// version of the body that it was cut from (EmbeddingInputNow).
func (node *Node) declareCutOfBody() {
	if node.IsWhole() {
		state := *node.runtime
		state.whole = false
		node.setRuntimeState(state)
	}
}

// takeSelection gives a copy of source a selection of the properties that source has.
func (node *Node) takeSelection(selected map[string]any, source *Node) {
	if node.Properties = selected; len(selected) != len(source.Properties) {
		node.DeclareCut()
	}
}

// takeSelectionOfBody does so for the input of an embedding (declareCutOfBody).
func (node *Node) takeSelectionOfBody(selected map[string]any, source *Node) {
	if node.Properties = selected; len(selected) != len(source.Properties) {
		node.declareCutOfBody()
	}
}

// takeSelection does so for a relationship.
func (edge *Edge) takeSelection(selected map[string]any, source *Edge) {
	if edge.Properties = selected; len(selected) != len(source.Properties) {
		edge.DeclareCut()
	}
}

// KeepProperties leaves of an image that the caller owns its identity, labels, times and
// the named properties. What belongs to the stored body goes with the rest: the vectors,
// their metadata and the snapshot they were read at.
//
// For example, a traversal keeps the name of an endpoint, and not its text:
//
//	node.KeepProperties([]string{"name"})
func (node *Node) KeepProperties(names []string) {
	metadata := node.RuntimeMetadata()
	metadata.EmbeddingsStoredSeparately = false
	kept, all := map[string]any(nil), len(node.Properties) == 0
	if len(names) > 0 {
		kept, all = keepProperties(node.Properties, names)
	}
	state := nodeRuntime{metadata: metadata, whole: node.IsWhole() && all}
	*node = Node{runtime: node.runtime, ID: node.ID, Labels: node.Labels, Properties: kept, CreatedAt: node.CreatedAt, UpdatedAt: node.UpdatedAt}
	node.setRuntimeState(state)
}

// NarrowProperties leaves only the named properties of an image that the caller owns, and
// everything else as it is.
func (node *Node) NarrowProperties(names []string) {
	kept, all := keepProperties(node.Properties, names)
	if node.Properties = kept; !all {
		node.DeclareCut()
	}
}

// narrowProperties does so for a relationship, with the names as a set.
func (edge *Edge) narrowProperties(names map[string]struct{}) {
	for name := range edge.Properties {
		if _, keep := names[name]; !keep {
			delete(edge.Properties, name)
			edge.DeclareCut()
		}
	}
}

// SelectProperties is a copy of the image with only the named properties. The image and
// its map stay as they are, and the values are shared.
func (node *Node) SelectProperties(names []string) *Node {
	selected := *node
	kept, all := selectProperties(node.Properties, names)
	if selected.Properties = kept; !all {
		selected.DeclareCut()
	}
	return &selected
}

// ShowProperties gives an image the properties that a view shows of its own.
func (node *Node) ShowProperties(shown map[string]any) {
	if hidesAny(node.Properties, shown) {
		node.DeclareCut()
	}
	node.Properties = shown
}

// ShowProperties does so for a relationship.
func (edge *Edge) ShowProperties(shown map[string]any) {
	if hidesAny(edge.Properties, shown) {
		edge.DeclareCut()
	}
	edge.Properties = shown
}

func hidesAny[V any](properties, shown map[string]V) bool {
	for name := range properties {
		if _, visible := shown[name]; !visible {
			return true
		}
	}
	return false
}

// keepProperties is properties with only names, and whether those are all. It reuses a
// small map and does not keep the buckets of a wide one for a narrow selection.
func keepProperties(properties map[string]any, names []string) (kept map[string]any, all bool) {
	if len(properties) > 8 && len(properties) > 2*len(names) {
		return selectProperties(properties, names)
	}
	all = true
	for name := range properties {
		if !slices.Contains(names, name) {
			delete(properties, name)
			all = false
		}
	}
	return properties, all
}

func selectProperties(properties map[string]any, names []string) (selected map[string]any, all bool) {
	selected = make(map[string]any, len(names))
	for _, name := range names {
		if value, ok := properties[name]; ok {
			selected[name] = value
		}
	}
	return selected, len(selected) == len(properties)
}

// HasAllOf reports whether node has everything that image, another image of the same
// state of the entity, has. A cut image has what its reader asked for, as far as that is
// stored, so another cut one that has all of it can stand in its place. Nothing but a
// whole image can stand in the place of a whole one.
func (node *Node) HasAllOf(image *Node) bool {
	return hasPropertiesOf(node.EmbedMeta, image.EmbedMeta) &&
		len(image.ChunkEmbeddings) <= len(node.ChunkEmbeddings) && hasPropertiesOf(node.NamedEmbeddings, image.NamedEmbeddings) &&
		(node.IsWhole() || !image.IsWhole() && hasLabelsOf(node.Labels, image.Labels) && hasPropertiesOf(node.Properties, image.Properties))
}

// HasAllOf does so for a relationship.
func (edge *Edge) HasAllOf(image *Edge) bool {
	return edge.whole || !image.whole && hasPropertiesOf(edge.Properties, image.Properties)
}

func hasLabelsOf(labels, others []string) bool {
	return !slices.ContainsFunc(others, func(label string) bool { return !slices.Contains(labels, label) })
}

func hasPropertiesOf[V any](properties, others map[string]V) bool {
	return len(others) <= len(properties) && !hidesAny(others, properties)
}
