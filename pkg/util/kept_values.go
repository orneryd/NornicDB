package util

import (
	"reflect"
	"unsafe"
)

// keptShareBytes is the size from which a value that several rows hold is known
// by its identity and counts once. A smaller one counts in each row: its record
// would take as much memory.
const keptShareBytes = 512

// KeptValues sizes the rows that one owner keeps, in one or more KeptRows, with
// the bytes they really hold: what several rows share (an entity, a list, a map,
// a string of a property) counts once, until the last of them is released. It is
// not safe for concurrent use.
type KeptValues struct {
	bytes  int64
	shares map[keptIdentity]*keptShare
}

// Bytes is what all rows kept and not released hold.
func (k *KeptValues) Bytes() int64 { return k.bytes }

// Rows returns an empty set of rows of k.
func (k *KeptValues) Rows() KeptRows { return KeptRows{keeper: keeper{values: k}} }

// KeptRows are rows that are released together.
type KeptRows struct {
	keeper keeper // the shares its rows hold
	bytes  int64  // what is not shared
}

// Keep adds a row of values, with extra bytes for what holds them beside a
// slice, and returns by how much that raises what all rows hold.
func (r *KeptRows) Keep(row []any, extra int64) int64 {
	values := r.keeper.values
	before := values.bytes
	bytes := 24 + extra + valueSizer{retained: true, keep: &r.keeper}.list(row)
	r.bytes += bytes
	values.bytes += bytes
	return values.bytes - before
}

// Release gives the rows back. The set is empty then.
func (r *KeptRows) Release() {
	values := r.keeper.values
	if values == nil {
		return
	}
	values.bytes -= r.bytes
	values.drop(r.keeper.shares)
	r.bytes, r.keeper.shares = 0, nil
}

// keptIdentity names a value by where its content is.
type keptIdentity struct {
	data   unsafe.Pointer
	length int
	kind   reflect.Kind
}

// keptShare is a value that counts once. Its parts that are shares themselves
// live as long as it does.
type keptShare struct {
	identity keptIdentity
	holders  int
	bytes    int64
	parts    []*keptShare
}

func (k *KeptValues) drop(shares []*keptShare) {
	for _, share := range shares {
		if share.holders--; share.holders == 0 {
			delete(k.shares, share.identity)
			k.bytes -= share.bytes
			k.drop(share.parts)
		}
	}
}

// keeper is the sizer of one holder: a set of rows, or a share.
type keeper struct {
	values *KeptValues
	shares []*keptShare
}

func (k *keeper) bytes(value any) int64 {
	identity, shareable := identityOf(value)
	if !shareable {
		return valueSizer{retained: true, keep: k}.content(value)
	}
	if share := k.values.shares[identity]; share != nil {
		share.holders++
		k.shares = append(k.shares, share)
		return 16
	}
	inside := keeper{values: k.values}
	bytes := valueSizer{retained: true, keep: &inside}.content(value)
	if bytes < keptShareBytes && len(inside.shares) == 0 {
		return bytes
	}
	share := &keptShare{identity: identity, holders: 1, bytes: bytes, parts: inside.shares}
	if k.values.shares == nil {
		k.values.shares = make(map[keptIdentity]*keptShare)
	}
	k.values.shares[identity] = share
	k.values.bytes += bytes
	k.shares = append(k.shares, share)
	return 16
}

func identityOf(value any) (keptIdentity, bool) {
	switch typed := value.(type) {
	case nil, bool, int64, float64:
		return keptIdentity{}, false
	case string:
		return keptIdentity{data: unsafe.Pointer(unsafe.StringData(typed)), length: len(typed), kind: reflect.String}, len(typed) >= keptShareBytes
	}
	reflected := reflect.ValueOf(value)
	switch kind := reflected.Kind(); kind {
	case reflect.Slice:
		return keptIdentity{data: reflected.UnsafePointer(), length: reflected.Len(), kind: kind}, reflected.Len() > 0
	case reflect.Map, reflect.Pointer:
		return keptIdentity{data: reflected.UnsafePointer(), kind: kind}, !reflected.IsNil()
	}
	return keptIdentity{}, false
}
