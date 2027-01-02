package storage

import "strings"

// edgeEndpointTag occupies a reserved prefix of the database-local node key
// space. Adjacency, point-in-time readers and codecs can therefore all use the
// same endpoint identity without a proxy node or an auxiliary index.
const edgeEndpointTag = "\x00rel/"

// EdgeEndpointID encodes a database-local relationship as a traversal endpoint.
// For example, EdgeEndpointID("order-1") can be used in Edge.StartNode and
// AdjacentEdgeRead.Node, before the engine applies the database namespace.
func EdgeEndpointID(id EdgeID) NodeID {
	if id == "" {
		return ""
	}
	return NodeID(edgeEndpointTag + string(id))
}

// ParseEdgeEndpointID returns the local relationship addressed by an endpoint.
// Ordinary node endpoints return ("", false), even for identically named nodes.
func ParseEdgeEndpointID(id NodeID) (EdgeID, bool) {
	s, ok := strings.CutPrefix(string(id), edgeEndpointTag)
	if !ok || s == "" {
		return "", false
	}
	return EdgeID(s), true
}

// IsReservedNodeID reports whether id occupies the relationship endpoint
// space, including after database qualification. For example, a CSV importer
// must reject a reserved START_ID even when missing nodes may be skipped.
func IsReservedNodeID(id NodeID) bool {
	s := string(id)
	return strings.IndexByte(s, 0) >= 0 && (strings.HasPrefix(s, edgeEndpointTag) || strings.Contains(s, ":"+edgeEndpointTag))
}
