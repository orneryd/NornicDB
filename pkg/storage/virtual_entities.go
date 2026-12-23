package storage

// IsVirtual reports whether this node was produced as a non-stored query
// value. Its runtime provenance survives detached copies, never persistence.
func (node *Node) IsVirtual() bool {
	return node != nil && node.RuntimeMetadata().Virtual
}

// MarkVirtual marks an exclusively owned relationship as a non-stored query
// value. For example, a schema-visualization factory marks its synthetic edges
// before returning them. A physical stored write clears this provenance.
func (edge *Edge) MarkVirtual() {
	if edge != nil {
		edge.virtual = true
	}
}

// IsVirtual reports query-only relationship provenance. An ID's spelling does
// not establish this property: a real stored entity can have a negative ID.
func (edge *Edge) IsVirtual() bool {
	return edge != nil && edge.virtual
}

// markStored normalizes an owned materialized image after physical encoding.
// Query-only copies retain the factory provenance until that promotion.
func (node *Node) markStored() {
	metadata := node.RuntimeMetadata()
	if metadata.Virtual {
		metadata.Virtual = false
		node.SetRuntimeMetadata(metadata)
	}
}
