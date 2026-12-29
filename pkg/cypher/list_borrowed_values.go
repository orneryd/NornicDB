package cypher

import (
	"context"
	"reflect"
	"sort"
	"unsafe"
)

// listReferenceSet retains source identities and indexes their backing storage.
// uintptr bounds are only comparisons: identities keep the allocations alive.
// It is immutable after prepare, and is shared by all budgets for one set of
// query parameters. Interior aliases borrow the allocation, not a new payload.
type listReferenceSet struct {
	identities map[unsafe.Pointer]uintptr
	spans      []listReferenceSpan
}
type listReferenceSpan struct{ start, end uintptr }
type listBorrowedValues struct{ parameters, local *listReferenceSet }

func listReferenceExtent(value interface{}) (unsafe.Pointer, uintptr, int64) {
	switch v := value.(type) {
	case string:
		return unsafe.Pointer(unsafe.StringData(v)), uintptr(len(v)), valueSlotBytes + stringHeaderBytes
	case map[string]interface{}:
		return reflect.ValueOf(v).UnsafePointer(), 0, valueSlotBytes
	default:
		rv := reflect.ValueOf(value)
		if rv.IsValid() && rv.Kind() == reflect.Slice {
			return rv.UnsafePointer(), uintptr(rv.Cap()) * rv.Type().Elem().Size(), valueSlotBytes + sliceHeaderBytes
		}
	}
	return nil, 0, valueSlotBytes
}
func listValueIdentity(value interface{}) unsafe.Pointer {
	identity, _, _ := listReferenceExtent(value)
	return identity
}

func (s *listReferenceSet) add(value interface{}, depth int) {
	if depth > maxEstimateDepth {
		return
	}
	identity, size, _ := listReferenceExtent(value)
	if identity != nil {
		if known, exists := s.identities[identity]; exists && size <= known {
			return
		}
		if s.identities == nil {
			s.identities = make(map[unsafe.Pointer]uintptr)
		}
		s.identities[identity] = size
		start := uintptr(identity)
		if size > 0 && start+size >= start {
			s.spans = append(s.spans, listReferenceSpan{start, start + size})
		}
	}
	switch v := value.(type) {
	case map[string]interface{}:
		for _, element := range v {
			s.add(element, depth+1)
		}
	case []interface{}:
		for _, element := range v {
			s.add(element, depth+1)
		}
	case []string:
		for _, element := range v {
			s.add(element, depth+1)
		}
	}
}
func (s *listReferenceSet) prepare() {
	sort.Slice(s.spans, func(i, j int) bool { return s.spans[i].start < s.spans[j].start })
	count := 0
	for _, span := range s.spans {
		if count > 0 && span.start <= s.spans[count-1].end {
			s.spans[count-1].end = max(s.spans[count-1].end, span.end)
		} else {
			s.spans[count] = span
			count++
		}
	}
	s.spans = s.spans[:count]
}
func (s *listReferenceSet) contains(identity unsafe.Pointer, size uintptr) bool {
	if s == nil || identity == nil {
		return false
	}
	if known, exists := s.identities[identity]; exists && size <= known {
		return true
	}
	if size == 0 {
		return false
	}
	start := uintptr(identity)
	end := start + size
	if end < start {
		return false
	}
	index := sort.Search(len(s.spans), func(i int) bool { return s.spans[i].start > start }) - 1
	return index >= 0 && end <= s.spans[index].end
}
func (b *listBorrowedValues) valueBytes(value interface{}) (int64, bool) {
	if b == nil || b.parameters == nil && b.local == nil {
		return 0, false
	}
	identity, size, headers := listReferenceExtent(value)
	return headers, b.parameters.contains(identity, size) || b.local.contains(identity, size)
}

// parameterReferenceValues reuses the owner of the actual parameter values:
// nested typed lists may have been converted into different row carriers.
func parameterReferenceValues(ctx context.Context) *listReferenceSet {
	params := getParamsFromContext(ctx)
	if len(params) == 0 {
		return nil
	}
	if cache, ok := ctx.Value(paramRowsKey).(*queryParamsContext); ok && sameParameterMap(cache.params, params) {
		// Resolve converted carriers before taking the shared cache lock.
		// parameterRowValues uses that same lock to publish its immutable map.
		rows := parameterRowValues(ctx)
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if cache.references == nil {
			references := &listReferenceSet{}
			references.add(params, 0)
			references.add(rows, 0)
			references.prepare()
			cache.references = references
		}
		return cache.references
	}
	references := &listReferenceSet{}
	references.add(params, 0)
	references.prepare()
	return references
}
