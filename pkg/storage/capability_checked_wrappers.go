package storage

// Checked capability forwarding preserves a composite constituent failure
// through an ordinary WAL or namespace wrapper. The legacy methods on these
// wrappers remain for callers that do not have an error channel.

func (w *WALEngine) ReadEmbeddingCount() (int, error) {
	return ReadEmbeddingCount(w.engine)
}

func (n *NamespacedEngine) ReadEmbeddingCount() (int, error) {
	return ReadEmbeddingCount(n.inner)
}

func (w *WALEngine) ReadNamespaces() ([]string, error) {
	return ReadNamespaces(w.engine)
}

func (n *NamespacedEngine) ReadNamespaces() ([]string, error) {
	if _, checked := n.inner.(NamespaceListerWithError); checked {
		return ReadNamespaces(n.inner)
	}
	if _, legacy := n.inner.(NamespaceLister); legacy {
		return ReadNamespaces(n.inner)
	}
	return []string{n.namespace}, nil
}

func (w *WALEngine) ReadNamespaceSchema(namespace string) (*SchemaManager, error) {
	if _, checked := w.engine.(NamespaceSchemaProviderWithError); checked {
		return ReadNamespaceSchema(w.engine, namespace)
	}
	if _, legacy := w.engine.(NamespaceSchemaProvider); legacy {
		return ReadNamespaceSchema(w.engine, namespace)
	}
	return w.engine.GetSchema(), nil
}

func (n *NamespacedEngine) ReadNamespaceSchema(namespace string) (*SchemaManager, error) {
	if _, checked := n.inner.(NamespaceSchemaProviderWithError); checked {
		return ReadNamespaceSchema(n.inner, namespace)
	}
	if _, legacy := n.inner.(NamespaceSchemaProvider); legacy {
		return ReadNamespaceSchema(n.inner, namespace)
	}
	return n.GetSchema(), nil
}

func (w *WALEngine) ReadGraphMutationVersion() (uint64, bool, error) {
	return ReadGraphMutationVersion(w.engine)
}

func (n *NamespacedEngine) ReadGraphMutationVersion() (uint64, bool, error) {
	if provider, ok := n.inner.(NamespaceGraphMutationVersionProvider); ok {
		version, supported := provider.GraphMutationVersionInNamespace(n.namespace)
		return version, supported, nil
	}
	return ReadGraphMutationVersion(n.inner)
}

func (t *TracedEngine) ReadGraphMutationVersion() (uint64, bool, error) {
	return ReadGraphMutationVersion(t.Engine)
}
