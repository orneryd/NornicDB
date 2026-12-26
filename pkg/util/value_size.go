package util

import "reflect"

// EstimateValueBytes is the existing budget estimate for decoded values.
// WAL route selection relies on its treatment of numeric lists as a single
// value in addition to charging the serialized writes.
func EstimateValueBytes(value any) int64 {
	return valueSizer{}.bytes(value)
}

// EstimateCacheValueBytes includes the backing arrays of private typed lists
// retained by the read caches, including lists nested in maps or mixed lists,
// and what an entity holds (SizedValue).
func EstimateCacheValueBytes(value any) int64 {
	return valueSizer{retained: true}.bytes(value)
}

// SizedValue is a value that is more than its reference: a node, relationship
// or path. size is the estimate of what it holds.
type SizedValue interface {
	EstimatedBytes(size func(any) int64) int64
}

type valueSizer struct {
	retained bool
	keep     *keeper // sizes what a KeptRows holds; nil sizes a value by itself
}

func (s valueSizer) bytes(value any) int64 {
	if s.keep != nil {
		return s.keep.bytes(value)
	}
	return s.content(value)
}

// content is what value holds, each part of it sized by bytes.
func (s valueSizer) content(value any) int64 {
	switch typed := value.(type) {
	case nil:
		return 0
	case string:
		return int64(16 + len(typed))
	case int64, float64, bool:
		return 16
	case []byte:
		return int64(24 + len(typed))
	case []string:
		bytes := int64(24 + 16*len(typed))
		for _, item := range typed {
			bytes += int64(len(item))
		}
		return bytes
	case []any:
		return s.list(typed)
	case map[string]any:
		bytes := int64(48 + 32*len(typed))
		for key, item := range typed {
			bytes += int64(len(key)) + s.bytes(item)
		}
		return bytes
	}
	if s.retained {
		return s.retainedBytes(value)
	}
	return 16
}

func (s valueSizer) list(values []any) int64 {
	bytes := int64(24 + 16*len(values))
	for _, value := range values {
		bytes += s.bytes(value)
	}
	return bytes
}

func (s valueSizer) retainedBytes(value any) int64 {
	switch values := value.(type) {
	case []bool:
		return 24 + int64(len(values))
	case []float32:
		return 24 + 4*int64(len(values))
	case []float64:
		return 24 + 8*int64(len(values))
	case []int64:
		return 24 + 8*int64(len(values))
	case SizedValue:
		size := EstimateCacheValueBytes
		if s.keep != nil {
			size = s.bytes
		}
		return 16 + values.EstimatedBytes(size)
	}
	// An entity by value, a named map (a remote entity) and any other typed list.
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Struct:
		if !reflect.PointerTo(reflected.Type()).Implements(sizedValueType) {
			return 16
		}
		copied := reflect.New(reflected.Type())
		copied.Elem().Set(reflected)
		return s.content(copied.Interface())
	case reflect.Map:
		if plain := reflect.TypeFor[map[string]any](); reflected.Type() != plain && reflected.CanConvert(plain) {
			return s.content(reflected.Convert(plain).Interface())
		}
		return 16
	case reflect.Slice:
	default:
		return 16
	}
	list := reflected
	if element := list.Type().Elem(); element.Kind() <= reflect.Complex128 {
		return 24 + int64(list.Len())*int64(element.Size())
	}
	bytes := int64(24)
	for index := range list.Len() {
		bytes += s.bytes(list.Index(index).Interface())
	}
	return bytes
}

var sizedValueType = reflect.TypeFor[SizedValue]()
