package storage

import "context"

// Checked capability forwarding preserves a composite constituent failure
// through an ordinary WAL or namespace wrapper. The legacy methods on these
// wrappers remain for callers that do not have an error channel.

func (w *WALEngine) ReadEmbeddingCount() (int, error) {
	return ReadEmbeddingCount(w.engine)
}

func (n *NamespacedEngine) ReadEmbeddingCount() (int, error) {
	return ReadEmbeddingCount(n.inner)
}

func (t *TracedEngine) ReadEmbeddingCount() (int, error) {
	return ReadEmbeddingCount(t.Engine)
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

func (t *TracedEngine) ReadNamespaces() ([]string, error) {
	return ReadNamespaces(t.Engine)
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

func (t *TracedEngine) ReadNamespaceSchema(namespace string) (*SchemaManager, error) {
	return ReadNamespaceSchema(t.Engine, namespace)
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

func (w *WALEngine) RegisterSnapshotReaderChecked(info SnapshotReaderInfo) (func(), error) {
	return RegisterSnapshotReaderChecked(w.engine, info)
}

func (w *WALEngine) ReadLifecycleStatus() (map[string]interface{}, error) {
	return ReadLifecycleStatus(w.engine)
}

func (w *WALEngine) PauseLifecycleChecked() error {
	return PauseLifecycleChecked(w.engine)
}

func (w *WALEngine) ResumeLifecycleChecked() error {
	return ResumeLifecycleChecked(w.engine)
}

func (n *NamespacedEngine) RegisterSnapshotReaderChecked(info SnapshotReaderInfo) (func(), error) {
	copyInfo := info
	if copyInfo.Namespace == "" {
		copyInfo.Namespace = n.namespace
	}
	return RegisterSnapshotReaderChecked(n.inner, copyInfo)
}

func (n *NamespacedEngine) ReadLifecycleStatus() (map[string]interface{}, error) {
	status, err := ReadLifecycleStatus(n.inner)
	if err != nil {
		return nil, err
	}
	scoped := make(map[string]interface{}, len(status)+1)
	for key, value := range status {
		scoped[key] = value
	}
	scoped["namespace"] = n.namespace
	return scoped, nil
}

func (n *NamespacedEngine) PauseLifecycleChecked() error {
	return PauseLifecycleChecked(n.inner)
}

func (n *NamespacedEngine) ResumeLifecycleChecked() error {
	return ResumeLifecycleChecked(n.inner)
}

func (t *TracedEngine) RegisterSnapshotReaderChecked(info SnapshotReaderInfo) (func(), error) {
	return RegisterSnapshotReaderChecked(t.Engine, info)
}

func (t *TracedEngine) ReadLifecycleStatus() (map[string]interface{}, error) {
	return ReadLifecycleStatus(t.Engine)
}

func (t *TracedEngine) TriggerPruneNow(ctx context.Context) error {
	if pruner, ok := t.Engine.(interface{ TriggerPruneNow(context.Context) error }); ok {
		return pruner.TriggerPruneNow(ctx)
	}
	return nil
}

func (t *TracedEngine) PauseLifecycleChecked() error {
	return PauseLifecycleChecked(t.Engine)
}

func (t *TracedEngine) ResumeLifecycleChecked() error {
	return ResumeLifecycleChecked(t.Engine)
}
