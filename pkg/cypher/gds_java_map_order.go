package cypher

// gdsJavaMapMode describes how a GDS map adds a previously unseen key.
type gdsJavaMapMode uint8

const (
	gdsJavaMapPut gdsJavaMapMode = iota
	gdsJavaMapCompute
	gdsJavaConcurrentMap
)

type gdsJavaMapEntry struct {
	key  string
	hash uint32
}

// gdsJavaMapOrder owns the observable iteration order of the Java maps used
// during GDS projection. It models insertions and load-driven resizing. Buckets
// that eight or more names crowd into, which Java resizes early and turns into
// trees, are not modelled: only names made to collide do that. This is an order
// model only: keys are distinct and values are not stored.
func gdsJavaMapOrder(keys []string, offset uint32, initialCapacity int, mode gdsJavaMapMode) []string {
	if len(keys) < 2 {
		return keys
	}
	capacity := 1
	for capacity < initialCapacity {
		capacity *= 2
	}
	buckets := make([][]gdsJavaMapEntry, capacity)
	resize := func() {
		next := make([][]gdsJavaMapEntry, len(buckets)*2)
		for _, bucket := range buckets {
			// A ConcurrentHashMap reuses the last run of entries that move to
			// one bucket and prepends the entries before it to their buckets.
			run := 0
			if mode == gdsJavaConcurrentMap {
				for run = max(len(bucket)-1, 0); run > 0 && (bucket[run-1].hash^bucket[run].hash)&uint32(len(buckets)) == 0; {
					run--
				}
			}
			for _, entry := range bucket[run:] {
				position := int(entry.hash) & (len(next) - 1)
				next[position] = append(next[position], entry)
			}
			for _, entry := range bucket[:run] {
				position := int(entry.hash) & (len(next) - 1)
				next[position] = append([]gdsJavaMapEntry{entry}, next[position]...)
			}
		}
		buckets = next
	}
	for i, key := range keys {
		if mode == gdsJavaMapCompute && i > len(buckets)*3/4 {
			resize()
		}
		hash := gdsJavaStringHash(key) + offset
		hash ^= hash >> 16
		entry, bucket := gdsJavaMapEntry{key: key, hash: hash}, &buckets[int(hash)&(len(buckets)-1)]
		if mode == gdsJavaMapCompute {
			*bucket = append([]gdsJavaMapEntry{entry}, *bucket...)
		} else {
			*bucket = append(*bucket, entry)
			if i+1 > len(buckets)*3/4 {
				resize()
			}
		}
	}
	ordered := make([]string, 0, len(keys))
	for _, bucket := range buckets {
		for _, entry := range bucket {
			ordered = append(ordered, entry.key)
		}
	}
	return ordered
}
