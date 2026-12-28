package storage

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

// SnapshotCarriesSchemaFormat identifies the first schema-capable recovery
// stream format without scanning its entity population. Full authentication
// and completion remain the recovery reader's responsibility.
func SnapshotCarriesSchemaFormat(path string, key []byte) (bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer file.Close()
	var prefix [len(encryptedSnapshotMagic)]byte
	n, err := io.ReadFull(file, prefix[:])
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return false, err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	var reader io.Reader = file
	if n == len(prefix) && string(prefix[:]) == encryptedSnapshotMagic {
		reader, err = NewSnapshotDecryptingReader(file, key)
		if err != nil {
			return false, err
		}
	}
	var header [5]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return false, nil
		}
		return false, err
	}
	return string(header[:4]) == streamSnapshotMagic && header[4] == streamSnapshotVersion, nil
}

// SnapshotSchema is one namespace's durable schema image at a recovery cut.
// The encoded definition retains exact property number kinds across replay.
type SnapshotSchema struct {
	Namespace  string `json:"namespace"`
	Definition []byte `json:"definition"`
}

// SnapshotSchemaVisitor receives schema after node and relationship frames.
// Readers that only inspect entities may omit it; recovery implements it.
type SnapshotSchemaVisitor interface {
	VisitSchema(context.Context, SnapshotSchema) error
}

func streamSnapshotSchemasAt(ctx context.Context, view func(context.Context, func(*badger.Txn) error) error, scope string, visit func(SnapshotSchema) error) error {
	return view(ctx, func(txn *badger.Txn) error {
		opts := badgerIteratorOptions()
		opts.Prefix = []byte{prefixSchema}
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			item := it.Item()
			namespace, ok := parseSchemaNamespaceFromKey(item.Key())
			if !ok || namespace == "" {
				return fmt.Errorf("schema: invalid persisted key %x", item.Key())
			}
			if scope != "" && namespace != strings.TrimSuffix(scope, ":") {
				continue
			}
			if err := item.Value(func(value []byte) error {
				var definition SchemaDefinition
				if err := DecodeSchemaDefinition(value, &definition); err != nil {
					return fmt.Errorf("schema: decode %q: %w", namespace, err)
				}
				return visit(SnapshotSchema{Namespace: namespace, Definition: append([]byte(nil), value...)})
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func streamSnapshotSchemas(ctx context.Context, engine Engine, visit func(SnapshotSchema) error) error {
	target := resolveStoredRead(engine, "", nil)
	if target.native == nil {
		return nil
	}
	return streamSnapshotSchemasAt(ctx, func(ctx context.Context, read func(*badger.Txn) error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return target.native.db.viewHeld(read)
	}, target.scope, visit)
}

// acceptedDefinitionKey marks the restore of a definition that a store had accepted.
type acceptedDefinitionKey struct{}

// sharedValueError is the cause of a violation whose only fault is that two entities hold
// one value. An earlier version did not see that the values are equal, so a store can hold
// both under an accepted constraint.
type sharedValueError struct{ first, other string }

func (e *sharedValueError) Error() string { return e.first + " and " + e.other + " hold one value" }

// restoreSnapshotSchema puts back a definition from a snapshot or a journal. The store
// accepted it together with its data, so entities that share a value do not refuse it.
// Every other violation does, as in a definition that somebody applies.
func restoreSnapshotSchema(ctx context.Context, engine Engine, record SnapshotSchema) error {
	ctx = context.WithValue(ctx, acceptedDefinitionKey{}, true)
	if record.Namespace == "" {
		return fmt.Errorf("snapshot schema has no namespace: %w", ErrInvalidData)
	}
	var definition SchemaDefinition
	if err := DecodeSchemaDefinition(record.Definition, &definition); err != nil {
		return fmt.Errorf("snapshot schema %q: %w", record.Namespace, err)
	}
	namespaced := NewNamespacedEngine(engine, record.Namespace)
	if err := namespaced.GetSchema().ReplaceDefinitionDurable(ctx, namespaced, &definition); err != nil {
		return fmt.Errorf("restore schema %q: %w", record.Namespace, err)
	}
	return nil
}
