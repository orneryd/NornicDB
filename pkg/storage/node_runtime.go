package storage

import "sync"

// NodeRuntimeMetadata carries query provenance and storage visibility state.
// Database and Virtual are query provenance and are never persisted; the
// visibility/embedding flags retain their existing stored keys.
// These values are not graph properties and do not appear in public JSON.
//
// For example, attach query provenance without changing a node's properties:
//
//	metadata := node.RuntimeMetadata()
//	metadata.Database = "analytics"
//	node.SetRuntimeMetadata(metadata)
type NodeRuntimeMetadata struct {
	Database                   string
	EmbeddingsStoredSeparately bool
	VisibilitySuppressed       bool
	// Virtual marks a factory-produced value that does not identify a stored node.
	Virtual bool
	// historic says that the image is from another point in time (cut_image.go).
	historic bool
}

// nodeRuntime is immutable after attachment. Copies of a node share this record;
// changing one image must never modify the state observed by another image.
// A node without a record observes the zero value, so ordinary graph-data
// construction and copying a zero node need no record allocation.
type nodeRuntime struct {
	metadata             NodeRuntimeMetadata
	currentReadOrigin    bool
	writeOwnedReadOrigin bool
	// whole says that the image has all of the entity (cut_image.go), and handed is the
	// hand-out of an image to a statement that writes (noteDeliveredLocked).
	whole                    bool
	handed                   *MutationRead
	eventEmbeddingDimensions int
	embeddingOwner           *BadgerEngine
	embeddingOwnerID         NodeID
	embeddingRevision        EmbeddingBodyRevision
	embeddingAttempt         *EmbeddingAttempt
	embeddingMark            *EmbeddingMark // of a node that a search has found
	embeddingPublication     embeddingPublicationProof
}

// EventEmbeddingDimensions reports the first chunk's dimensions on an ordinary
// node or a node delivered through the body-only event projection.
func (node *Node) EventEmbeddingDimensions() int {
	if len(node.ChunkEmbeddings) != 0 {
		return len(node.ChunkEmbeddings[0])
	}
	return node.runtimeState().eventEmbeddingDimensions
}

// RuntimeMetadata returns this node's runtime metadata by value. An unset node
// has zero metadata, so ordinary graph-data construction needs no runtime record.
func (node *Node) RuntimeMetadata() NodeRuntimeMetadata {
	if node == nil || node.runtime == nil {
		return NodeRuntimeMetadata{}
	}
	return node.runtime.metadata
}

// SetRuntimeMetadata replaces metadata on this image while preserving embedding
// identity and publication evidence. Other node copies keep their prior values.
// Setting unchanged metadata does not allocate. Like other Node field updates,
// this operation requires exclusive ownership of the node image.
func (node *Node) SetRuntimeMetadata(metadata NodeRuntimeMetadata) {
	state := node.runtimeState()
	if state.metadata == metadata {
		return
	}
	state.metadata = metadata
	node.setRuntimeState(state)
}

func (node *Node) runtimeState() nodeRuntime {
	if node == nil || node.runtime == nil {
		return nodeRuntime{}
	}
	return *node.runtime
}

func (node *Node) setRuntimeState(state nodeRuntime) {
	if node.runtimeState() == state {
		return
	}
	if state == (nodeRuntime{}) {
		node.runtime = nil
		return
	}
	// Detached query projections often differ only by the same namespace.
	// Share those immutable metadata-only values; snapshot/attempt/publication
	// identities always remain attached to their own record.
	identity := state
	identity.metadata = NodeRuntimeMetadata{}
	identity.currentReadOrigin = false
	identity.writeOwnedReadOrigin = false
	identity.whole = false
	if identity == (nodeRuntime{}) && len(state.metadata.Database) <= 256 {
		key := nodeRuntimeMetadataKey{metadata: state.metadata, currentReadOrigin: state.currentReadOrigin, writeOwnedReadOrigin: state.writeOwnedReadOrigin, whole: state.whole}
		runtimeMetadataRecords.RLock()
		record := runtimeMetadataRecords.values[key]
		runtimeMetadataRecords.RUnlock()
		if record == nil {
			runtimeMetadataRecords.Lock()
			record = runtimeMetadataRecords.values[key]
			if record == nil {
				if len(runtimeMetadataRecords.values) >= 1024 {
					runtimeMetadataRecords.values = make(map[nodeRuntimeMetadataKey]*nodeRuntime)
				}
				record = &nodeRuntime{metadata: state.metadata, currentReadOrigin: state.currentReadOrigin, writeOwnedReadOrigin: state.writeOwnedReadOrigin, whole: state.whole}
				runtimeMetadataRecords.values[key] = record
			}
			runtimeMetadataRecords.Unlock()
		}
		node.runtime = record
		return
	}
	next := new(nodeRuntime)
	*next = state
	node.runtime = next
}

// nodeRuntimeMetadataKey interns query-only metadata records. The read origin
// is part of the immutable key, so a snapshot image and a current image never
// share one record, and no transaction or engine reference joins the key.
type nodeRuntimeMetadataKey struct {
	metadata             NodeRuntimeMetadata
	currentReadOrigin    bool
	writeOwnedReadOrigin bool
	whole                bool
}

// nodeHandOut is the hand-out of a node with the runtime record of the image it was
// handed out in, so that a node has no field for it and tracking makes one object.
type nodeHandOut struct {
	MutationRead
	runtime nodeRuntime
}

// readsSameStoredBody reports that both images are whole reads of one stored
// version of one node, whichever read decoded them.
func (node *Node) readsSameStoredBody(other *Node) bool {
	if node == nil || other == nil {
		return false
	}
	a, b := node.runtimeState(), other.runtimeState()
	return a.embeddingOwner != nil && a.embeddingOwner == b.embeddingOwner && a.embeddingOwnerID == b.embeddingOwnerID &&
		!a.embeddingRevision.isZero() && a.embeddingRevision == b.embeddingRevision && a.whole && b.whole
}

// handOut is the hand-out of the image, nil without any.
func (node *Node) handOut() *MutationRead {
	if node.runtime == nil {
		return nil
	}
	return node.runtime.handed
}

// setHandOut makes read the hand-out of the image, nil for none.
func (node *Node) setHandOut(read *nodeHandOut) {
	state := node.runtimeState()
	state.handed = nil
	if read == nil {
		node.setRuntimeState(state)
		return
	}
	state.handed = &read.MutationRead
	read.runtime = state
	node.runtime = &read.runtime
}

// Only bounded metadata values are interned, never nodes, body versions or
// acceptance tokens. Eviction affects reuse alone: attached records stay valid.
var runtimeMetadataRecords = struct {
	sync.RWMutex
	values map[nodeRuntimeMetadataKey]*nodeRuntime
}{values: make(map[nodeRuntimeMetadataKey]*nodeRuntime)}
