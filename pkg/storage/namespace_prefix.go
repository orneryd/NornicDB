package storage

import (
	"errors"
	"fmt"
	"strings"
)

// ErrInvalidDatabaseName identifies a rejected database name.
var ErrInvalidDatabaseName = errors.New("invalid database name")

// ValidateDatabaseNamespace checks a physical database name before a catalog
// or embedded entry point constructs a namespace prefix. The first colon
// separates the database from a local entity ID, which can itself contain colons.
// For example, "tenant-a" is valid but "tenant:a" is ambiguous.
func ValidateDatabaseNamespace(name string) error {
	if name == "" {
		return ErrInvalidDatabaseName
	}
	if strings.Contains(name, ":") {
		return fmt.Errorf("%w: ':' is reserved for storage identifiers; check the database configuration or restore an unambiguous catalog", ErrInvalidDatabaseName)
	}
	return nil
}

func namespacePrefixFromID(id string) (string, bool) {
	if id == "" {
		return "", false
	}
	idx := strings.IndexByte(id, ':')
	if idx <= 0 {
		return "", false
	}
	return id[:idx+1], true
}

func isSystemNamespaceID(id string) bool {
	prefix, ok := namespacePrefixFromID(id)
	if !ok {
		return false
	}
	return prefix == "system:"
}
