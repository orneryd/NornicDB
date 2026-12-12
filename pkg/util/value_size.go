package util

// EstimateValueBytes is the existing budget estimate for decoded values.
// WAL route selection relies on its treatment of numeric lists as a single
// value in addition to charging the serialized writes.
func EstimateValueBytes(value any) int64 {
	return estimateValueBytes(value, false)
}

// EstimateCacheValueBytes includes the backing arrays of private typed lists
// retained by the read caches, including lists nested in maps or mixed lists.
func EstimateCacheValueBytes(value any) int64 {
	return estimateValueBytes(value, true)
}

func estimateValueBytes(value any, cache bool) int64 {
	switch typed := value.(type) {
	case nil:
		return 0
	case string:
		return int64(16 + len(typed))
	case []byte:
		return int64(24 + len(typed))
	case []string:
		bytes := int64(24 + 16*len(typed))
		for _, item := range typed {
			bytes += int64(len(item))
		}
		return bytes
	case []any:
		bytes := int64(24 + 16*len(typed))
		for _, item := range typed {
			bytes += estimateValueBytes(item, cache)
		}
		return bytes
	case map[string]any:
		bytes := int64(48 + 32*len(typed))
		for key, item := range typed {
			bytes += int64(len(key)) + estimateValueBytes(item, cache)
		}
		return bytes
	}
	if cache {
		switch values := value.(type) {
		case []bool:
			return 24 + int64(len(values))
		case []float32:
			return 24 + 4*int64(len(values))
		case []float64:
			return 24 + 8*int64(len(values))
		case []int64:
			return 24 + 8*int64(len(values))
		}
	}
	return 16
}
