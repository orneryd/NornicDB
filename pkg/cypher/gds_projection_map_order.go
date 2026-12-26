package cypher

import (
	"context"
	"unicode/utf16"
)

// gdsNativeRelationshipTypeOrder is relationshipTypeOrder for CALL
// gds.graph.project: specs' types in the order the statement gave them.
// mappings tells that the configuration had relationshipProperties, for which
// GDS copies its projections through one more map.
func gdsNativeRelationshipTypeOrder(ctx context.Context, argument interface{}, specs []gdsElementSpec, mappings bool) []string {
	var types []string
	contexts := 0 // GDS's map holds an import per type and one per inverse index
	for _, spec := range specs {
		if containsString(types, spec.name) {
			continue
		}
		types = append(types, spec.name)
		contexts++
		if spec.indexInverse {
			contexts++
		}
	}
	if literal, isMap := argument.(map[string]interface{}); isMap {
		if keys := mapKeyOrder(ctx, literal); keys != nil {
			types = gdsNativeProjectionMapOrder(keys)
		}
	}
	if mappings {
		types = gdsJavaMapOrder(types, 31, 16, gdsJavaMapPut)
	}
	return gdsRelationshipTypeOrder(types, contexts)
}

// gdsRelationshipTypeOrder reproduces the constituent order of GDS 2.13's
// relationship import maps and CSRGraphStore's mutable map copy, for types in
// their import order. nativeContexts is 0 for the aggregation, which collects
// its types in a concurrent map.
func gdsRelationshipTypeOrder(types []string, nativeContexts int) []string {
	if len(types) < 2 {
		return types
	}
	ordered := types
	mode := gdsJavaConcurrentMap
	if nativeContexts > 0 {
		ordered = gdsJavaMapOrder(ordered, 31, nativeContexts, gdsJavaMapCompute)
		mode = gdsJavaMapPut
	}
	ordered = gdsJavaMapOrder(ordered, 31, 16, mode)
	return gdsJavaMapOrder(ordered, 31, len(types)*4/3+1, gdsJavaMapPut)
}

// gdsJavaStringHash owns Java's case-sensitive UTF-16 name hash. GDS adds
// the Objects.hash offset when the key is a RelationshipType rather than text.
func gdsJavaStringHash(name string) uint32 {
	var hash uint32
	for _, character := range name {
		if character <= 0xffff {
			hash = 31*hash + uint32(character)
		} else {
			high, low := utf16.EncodeRune(character)
			hash = 31*(31*hash+uint32(high)) + uint32(low)
		}
	}
	return hash
}

// gdsNativeProjectionMapOrder owns procedure argument map order, shared by
// native projection and GDS error values. Neo4j's LiteralMap evaluates a Scala map
// (insertion ordered up to four entries, then a hash trie), followed by
// MapValueBuilder's Java map and the procedure argument map. These stages
// matter when distinct names collide in the later RelationshipType map.
// Aggregation builds its relationship map from rows instead of a Cypher map.
func gdsNativeProjectionMapOrder(keys []string) []string {
	if len(keys) < 2 {
		return keys
	}
	ordered := append([]string(nil), keys...)
	improved := make(map[string]uint32, len(keys))
	for _, key := range keys {
		raw := gdsJavaStringHash(key)
		// Scala's hash-trie mixer, expressed with wrapping uint32 math.
		mixed := uint32(0) - 511*raw - 1
		mixed ^= mixed >> 14
		mixed *= 17
		improved[key] = mixed ^ (mixed >> 10)
	}
	if len(keys) > 4 {
		ordered = nil
		var walk func([]string, uint)
		walk = func(items []string, shift uint) {
			if shift >= 32 {
				ordered = append(ordered, items...)
				return
			}
			var groups [32][]string
			for _, item := range items {
				bucket := (improved[item] >> shift) & 31
				groups[bucket] = append(groups[bucket], item)
			}
			// Inline entries precede child nodes in a Scala map trie.
			for _, group := range groups {
				if len(group) == 1 {
					ordered = append(ordered, group[0])
				}
			}
			for _, group := range groups {
				if len(group) > 1 {
					walk(group, shift+5)
				}
			}
		}
		walk(keys, 0)
	}
	ordered = gdsJavaMapOrder(ordered, 0, 16, gdsJavaMapPut)
	// JavaMapper starts with the entry count, not the final load-adjusted
	// capacity.
	return gdsJavaMapOrder(ordered, 0, len(keys), gdsJavaMapPut)
}
