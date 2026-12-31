package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/orneryd/hbdb"
)

// IndexSourceStampedView is the metadata certificate of an already captured
// read view. It does not iterate/hydrate candidate nodes, decode properties or
// read vector payloads. The work is O(number of source metadata keys), with
// constant working memory. This work must be reported separately from candidate
// acquisition; a zero node-iterator count does not mean zero validation work.
type IndexSourceStampedView interface {
	IndexSourceStamp(context.Context) (string, error)
}

// ReadIndexSourceStamp obtains an optional durable source certificate from the
// actual engine or captured read view. Custom Engine implementations need not add a new method:
// absent capability means rebuild through their own readers after restart.
// Wrappers may forward only when they preserve their inner committed rows.
func ReadIndexSourceStamp(ctx context.Context, view any) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if source, ok := view.(IndexSourceStampedView); ok {
		return source.IndexSourceStamp(ctx)
	}
	return "", ErrReadSnapshotUnsupported
}

type nodeIndexStampKey struct{}

type nodeIndexStampOptions struct {
	vectors    bool
	policyOnly bool
}

// ReadNodeIndexSourceStamp identifies the node source of a saved search index.
// It keeps the reader's existing namespace and snapshot admission rules.
func ReadNodeIndexSourceStamp(ctx context.Context, view any, vectors bool) (string, error) {
	return ReadIndexSourceStamp(context.WithValue(ctx, nodeIndexStampKey{}, nodeIndexStampOptions{vectors: vectors}), view)
}

// ReadNodeIndexPolicyStamp identifies durable schema rules at the captured
// cut. Equal policy stamps allow the caller to check a complete node delta
// without reinterpreting unchanged nodes under a different schema.
func ReadNodeIndexPolicyStamp(ctx context.Context, view any, vectors bool) (string, error) {
	return ReadIndexSourceStamp(context.WithValue(ctx, nodeIndexStampKey{}, nodeIndexStampOptions{vectors: vectors, policyOnly: true}), view)
}

// IndexSourceStamp uses the existing capture owner, including its pending-write
// cut. The digest identifies immutable physical record versions plus the durable
// property-source identity that changes on replacement/restore. It is not a
// checksum of a second projection of the graph.
func (b *BadgerEngine) IndexSourceStamp(ctx context.Context) (string, error) {
	view, err := b.OpenReadSnapshot(ctx)
	if err != nil {
		return "", err
	}
	defer view.Close()
	return view.(IndexSourceStampedView).IndexSourceStamp(ctx)
}

type indexSourceFamilyKind uint8

const (
	indexSourceValue indexSourceFamilyKind = iota
	indexSourceVersion
	indexSourceSchema
	indexSourceSuppression
)

// indexSourceFamily separates how a key family is certified from its
// physical key prefix. Schema and suppression can include tombstones.
type indexSourceFamily struct {
	prefix []byte
	kind   indexSourceFamilyKind
}

// indexSourceFamilies returns the physical reader inputs of a population.
// A node checkpoint does not include relationships. The node iterator reads
// bodies and embedding sidecars directly by namespaced ID, without MVCC heads
// or entity ID dictionaries. It still reads the property bindings that decode
// its bodies and the schema used by the projection policy.
func indexSourceFamilies(scope string, nodeOnly, vectors bool) []indexSourceFamily {
	if !nodeOnly {
		return []indexSourceFamily{
			{prefix: []byte{prefixNode}, kind: indexSourceVersion},
			{prefix: []byte{prefixEdge}, kind: indexSourceVersion},
			{prefix: []byte{prefixEmbedding}, kind: indexSourceVersion},
			{prefix: []byte{prefixSchema}, kind: indexSourceSchema},
			{prefix: []byte{prefixMVCCNodeHead}, kind: indexSourceValue},
			{prefix: []byte{prefixMVCCEdgeHead}, kind: indexSourceValue},
			{prefix: []byte{prefixIDDictNodeForward}, kind: indexSourceValue},
			{prefix: []byte{prefixIDDictEdgeForward}, kind: indexSourceValue},
			{prefix: []byte{prefixIDDictNodeReverse}, kind: indexSourceValue},
			{prefix: []byte{prefixIDDictEdgeReverse}, kind: indexSourceValue},
			{prefix: []byte{prefixPropKeyForward}, kind: indexSourceValue},
			{prefix: []byte{prefixPropKeyReverse}, kind: indexSourceValue},
			{prefix: []byte{prefixMVCCMeta, prefixMVCCMetaManualSuppression}, kind: indexSourceSuppression},
		}
	}
	families := []indexSourceFamily{{prefix: append([]byte{prefixNode}, scope...), kind: indexSourceVersion}}
	if vectors {
		families = append(families, indexSourceFamily{prefix: append([]byte{prefixEmbedding}, scope...), kind: indexSourceVersion})
	}
	// A nested internal namespace may use a different schema lookup than
	// its outer property-token namespace. Hash its schema and bindings
	// conservatively, like a raw (unscoped) engine.
	namespace := strings.TrimSuffix(scope, ":")
	schema, forward, reverse := []byte{prefixSchema}, []byte{prefixPropKeyForward}, []byte{prefixPropKeyReverse}
	if namespace != "" && !strings.ContainsRune(namespace, ':') {
		schema = schemaKey(namespace)
		forward = append(binary.AppendUvarint(forward, uint64(len(namespace))), namespace...)
		reverse = append(binary.AppendUvarint(reverse, uint64(len(namespace))), namespace...)
	}
	suppressed := append([]byte{prefixMVCCMeta, prefixMVCCMetaManualSuppression, manualSuppressionNode}, scope...)
	return append(families,
		indexSourceFamily{prefix: schema, kind: indexSourceSchema},
		indexSourceFamily{prefix: forward, kind: indexSourceValue},
		indexSourceFamily{prefix: reverse, kind: indexSourceValue},
		indexSourceFamily{prefix: suppressed, kind: indexSourceSuppression},
	)
}

// nodeIndexSchemaSource keeps the durable declarations read by the node
// projection. Registering a label or relationship type can rewrite the same
// schema record without changing either declaration. Live projections also
// bracket their acquisition with ReadSchemaRevision to detect a round trip.
func nodeIndexSchemaSource(data []byte, vectors bool) ([]byte, error) {
	var def SchemaDefinition
	if err := DecodeSchemaDefinition(data, &def); err != nil {
		return nil, ErrReadSnapshotUnsupported
	}
	source := SchemaDefinition{Version: def.Version}
	for _, c := range def.Constraints {
		if c.Type == ConstraintTemporal && defaultConstraintEntityType(c.EntityType) == ConstraintEntityNode {
			source.Constraints = append(source.Constraints, c)
		}
	}
	if vectors {
		for _, index := range def.VectorIndexes {
			if defaultConstraintEntityType(index.EntityType) == ConstraintEntityNode {
				source.VectorIndexes = append(source.VectorIndexes, index)
			}
		}
	}
	if len(source.Constraints) == 0 && len(source.VectorIndexes) == 0 {
		return nil, nil
	}
	return EncodeSchemaDefinition(&source)
}

func (s *badgerReadSnapshot) IndexSourceStamp(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// These readers can select different rows without a durable change:
	// scoring uses the clock/access history, and reveal is query-local.
	// With active manual suppressions a transient reveal scope can change
	// selection and finish before the final check, without any stored write.
	if s.b.decayEnabled || s.b.revealAll.Load() || s.b.HasManualSuppressions() {
		return "", ErrReadSnapshotUnsupported
	}
	options, nodeOnly := ctx.Value(nodeIndexStampKey{}).(nodeIndexStampOptions)
	vectors := options.vectors
	// Buffered images have not acquired immutable physical versions yet. They
	// are still read normally by the build, but are never certified as a disk
	// source by their process-local generation or by a write-quiet retry loop.
	if len(s.nodesTouched) != 0 || (!nodeOnly && len(s.edgesTouched) != 0) {
		return "", ErrReadSnapshotUnsupported
	}
	hash := sha256.New()
	if nodeOnly {
		if options.policyOnly {
			_, _ = hash.Write([]byte("nornic-node-index-policy-v1\x00"))
		} else {
			_, _ = hash.Write([]byte("nornic-node-index-source-v2\x00"))
		}
		if vectors {
			_, _ = hash.Write([]byte{1})
		} else {
			_, _ = hash.Write([]byte{0})
		}
	} else {
		_, _ = hash.Write([]byte("nornic-index-source-v4\x00"))
	}
	var prefixLength [8]byte
	binary.LittleEndian.PutUint64(prefixLength[:], uint64(len(s.prefix)))
	_, _ = hash.Write(prefixLength[:])
	_, _ = hash.Write([]byte(s.prefix))
	err := s.view.withView(ctx, func(txn *badger.Txn) error {
		identity, err := txn.Get(walPropertyIdentityKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return ErrReadSnapshotUnsupported
		}
		if err != nil {
			return err
		}
		if err := identity.Value(func(value []byte) error { _, err := hash.Write(value); return err }); err != nil {
			return err
		}
		// Scope-specific schema revisions can bracket acquisition for an
		// ordinary tenant. Raw or nested views can consult more than one
		// schema, so keep their versioned schema proof as well as suppression
		// tombstones to detect an intervening policy change.
		singleSchema := s.prefix != "" && !strings.ContainsRune(strings.TrimSuffix(s.prefix, ":"), ':')
		var encoded [16]byte
		for _, family := range indexSourceFamilies(s.prefix, nodeOnly, vectors) {
			schema := family.kind == indexSourceSchema
			if options.policyOnly && !schema {
				continue
			}
			nodeSchema := nodeOnly && singleSchema && schema
			history := family.kind == indexSourceSuppression || (schema && !nodeSchema)
			opts := badgerPrefixIteratorOptions(family.prefix)
			opts.AllVersions = history
			opts.PrefetchValues = false
			it := txn.NewIterator(opts)
			var previous []byte
			for it.Rewind(); it.Valid(); it.Next() {
				if err := ctx.Err(); err != nil {
					it.Close()
					return err
				}
				item := it.Item()
				key := item.Key()
				if history {
					if bytes.Equal(previous, key) {
						continue
					}
					previous = append(previous[:0], key...)
				}
				binary.LittleEndian.PutUint64(encoded[:8], uint64(len(key)))
				if history || family.kind == indexSourceVersion {
					binary.LittleEndian.PutUint64(encoded[8:], item.Version())
					_, _ = hash.Write(encoded[:])
					_, _ = hash.Write(key)
				} else {
					// Reader metadata is small and is hashed by value: cache
					// scope does not imply reader neutrality, and a harmless
					// re-persistence of identical bindings is not a change.
					err := item.Value(func(value []byte) error {
						if nodeSchema {
							var err error
							value, err = nodeIndexSchemaSource(value, vectors)
							if err != nil || value == nil {
								return err
							}
						}
						binary.LittleEndian.PutUint64(encoded[8:], uint64(len(value)))
						_, _ = hash.Write(encoded[:])
						_, _ = hash.Write(key)
						_, _ = hash.Write(value)
						return nil
					})
					if err != nil {
						it.Close()
						return err
					}
				}
			}
			it.Close()
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func (s *namespacedReadSnapshot) IndexSourceStamp(ctx context.Context) (string, error) {
	return ReadIndexSourceStamp(ctx, s.inner)
}

// IndexSourceStamp preserves the same namespace composition as capture.
func (n *NamespacedEngine) IndexSourceStamp(ctx context.Context) (string, error) {
	view, err := n.OpenReadSnapshot(ctx)
	if err != nil {
		return "", err
	}
	defer view.Close()
	return ReadIndexSourceStamp(ctx, view)
}

func (w *WALEngine) IndexSourceStamp(ctx context.Context) (string, error) {
	return ReadIndexSourceStamp(ctx, w.engine)
}

func (t *TracedEngine) IndexSourceStamp(ctx context.Context) (string, error) {
	return ReadIndexSourceStamp(ctx, t.Engine)
}
