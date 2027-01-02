package storage

import (
	"context"
	"errors"
	"slices"
	"strings"
	"unsafe"
)

// mutationOwnedNames keeps only immutable demand backing. These descriptors do
// not identify semantic uses: equal names may share backing while their query
// use/admission receipts remain distinct. No query scope, program, callback or
// entity image is retained here.
type mutationOwnedNames struct {
	first *mutationOwnedNamesEntry
	bytes int64
}

type mutationOwnedNamesEntry struct {
	names       *MutationReadNames
	left, right *MutationReadNames // immutable inputs of a canonical union, if any
	next        *mutationOwnedNamesEntry
}

// ImportMutationReadNames imports one dynamically produced demand into the
// transaction's lifetime. Equal immutable demands share one owned descriptor;
// string bodies are copied too, so a small property name cannot retain an
// arbitrary query buffer. Nil (whole entity) remains nil.
//
// reserve owns the active statement's resident charge until EndMutationReads
// has published its dependencies and the serial query boundary hands memory to
// the native staged estimate. It is called before allocation and is never
// retained. A refused import closes the transaction through its normal abort
// owner, preventing an ignored statement error from publishing partial writes.
// Compiler-cache demands need no import and keep their existing borrowed path.
func (tx *BadgerTransaction) ImportMutationReadNames(ctx context.Context, names *MutationReadNames, reserve func(int64) error) (*MutationReadNames, error) {
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return nil, err
	}
	if !tx.mutationSources.tracking {
		return nil, ErrInvalidData
	}
	return tx.importMutationReadNamesLocked(ctx, names, reserve)
}

func (tx *BadgerTransaction) importMutationReadNamesLocked(ctx context.Context, names *MutationReadNames, reserve func(int64) error) (*MutationReadNames, error) {
	if names == nil {
		return nil, nil
	}
	pool := tx.mutationSources.ownedNames
	if pool != nil {
		for entry := pool.first; entry != nil; entry = entry.next {
			known := entry.names
			if known.AllLabels == names.AllLabels && slices.Equal(known.Properties, names.Properties) && slices.Equal(known.Labels, names.Labels) {
				return known, nil
			}
		}
	}
	bytes := int64(unsafe.Sizeof(mutationOwnedNamesEntry{})) + int64(unsafe.Sizeof(MutationReadNames{})) +
		int64(len(names.Properties)+len(names.Labels))*int64(unsafe.Sizeof(""))
	for _, list := range [][]string{names.Properties, names.Labels} {
		for _, name := range list {
			bytes += int64(len(name))
		}
	}
	if pool == nil {
		bytes += int64(unsafe.Sizeof(mutationOwnedNames{}))
	}
	if reserve != nil {
		if err := reserve(bytes); err != nil {
			if cleanupErr := tx.abortMutationReadLocked(err); cleanupErr != nil {
				return nil, errors.Join(err, cleanupErr)
			}
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		if cleanupErr := tx.abortMutationReadLocked(err); cleanupErr != nil {
			return nil, errors.Join(err, cleanupErr)
		}
		return nil, err
	}
	owned := &MutationReadNames{AllLabels: names.AllLabels}
	if len(names.Properties) != 0 {
		owned.Properties = make([]string, len(names.Properties))
		for index, name := range names.Properties {
			owned.Properties[index] = strings.Clone(name)
		}
	}
	if len(names.Labels) != 0 {
		owned.Labels = make([]string, len(names.Labels))
		for index, name := range names.Labels {
			owned.Labels[index] = strings.Clone(name)
		}
	}
	if pool == nil {
		pool = &mutationOwnedNames{}
		tx.mutationSources.ownedNames = pool
	}
	pool.first = &mutationOwnedNamesEntry{names: owned, next: pool.first}
	pool.bytes += bytes
	return owned, nil
}

// unionMutationReadNamesLocked owns allocations at the actual native
// publication boundary. Borrowed compiler demands stay borrowed. A new union
// uses the canonical exact-capacity allocator; repeated use of the same two
// immutable descriptors shares its backing across entities.
func (tx *BadgerTransaction) unionMutationReadNamesLocked(ctx context.Context, left, right *MutationReadNames, retained bool) (*MutationReadNames, error) {
	if borrowed, ok := left.borrowedUnion(right); ok {
		return borrowed, nil
	}
	sources := &tx.mutationSources
	pool := sources.ownedNames
	if retained && pool != nil {
		for entry := pool.first; entry != nil; entry = entry.next {
			if entry.left == left && entry.right == right {
				return entry.names, nil
			}
		}
	}
	var metadata int64
	if retained {
		metadata = int64(unsafe.Sizeof(mutationOwnedNamesEntry{}))
		if pool == nil {
			metadata += int64(unsafe.Sizeof(mutationOwnedNames{}))
		}
	}
	result, backing, err := left.UnionReserved(right, func(bytes int64) error {
		// BeginMutationReads' charge callback cancels ctx on quota refusal.
		// End keeps it installed until this actual publication is finished.
		sources.account(bytes + metadata)
		return ctx.Err()
	})
	if err != nil {
		if cleanupErr := tx.abortMutationReadLocked(err); cleanupErr != nil {
			return nil, errors.Join(err, cleanupErr)
		}
		return nil, err
	}
	if !retained {
		return result, nil
	}
	if pool == nil {
		pool = &mutationOwnedNames{}
		sources.ownedNames = pool
	}
	// Memo keys must not extend the lifetime of a borrowed scope's descriptor
	// or slice backing. Only already-owned inputs may be retained as keys.
	// The union's string-header borrowing is the pre-existing Union contract;
	// dynamically projected string bodies enter through Import first.
	var ownedLeft, ownedRight bool
	for entry := pool.first; entry != nil; entry = entry.next {
		ownedLeft = ownedLeft || entry.names == left
		ownedRight = ownedRight || entry.names == right
	}
	entry := &mutationOwnedNamesEntry{names: result, next: pool.first}
	if ownedLeft && ownedRight {
		entry.left, entry.right = left, right
	}
	pool.first = entry
	pool.bytes += backing + metadata
	return result, nil
}
