package cypher

import (
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// streamedSize adds up what values hold until the consumer of a stream has them. It
// decides when a batch is full, and nothing is refused by it: the application memory
// limit has an estimate of its own.
//
// It knows every kind of value that Bolt's encoder has a case for
// (TestEveryKindOfAValueIsSized reads the encoder's source) and that the store takes as a
// property. A kind it does not know
// fills a batch, so one that is forgotten costs a smaller batch and never memory. A
// value that occurs several times counts each time, as the consumer's copy holds each
// node and relationship as often as it occurs.
type streamedSize int64

// streamedRowBytes is the size of a row.
func streamedRowBytes(row []interface{}) int64 {
	size := streamedSize(sliceHeaderBytes)
	size.addAll(row)
	return int64(size)
}

// streamedValueBytes is the size of one value.
func streamedValueBytes(value interface{}) int64 {
	var size streamedSize
	size.add(value)
	return int64(size)
}

func (s *streamedSize) addAll(values []interface{}) {
	for _, value := range values {
		s.add(value)
	}
}

func (s *streamedSize) addText(length int) {
	*s += streamedSize(stringHeaderBytes + length)
}

func (s *streamedSize) addNumbers(count, bytes int) {
	*s += streamedSize(sliceHeaderBytes + count*bytes)
}

func (s *streamedSize) addMap(values map[string]interface{}) {
	*s += mapHeaderBytes
	for name, value := range values {
		s.addText(len(name))
		s.add(value)
	}
}

func (s *streamedSize) addNode(node *storage.Node) {
	*s += streamedSize(storage.EstimateNodeBytes(node, streamedValueBytes))
}

func (s *streamedSize) addEdge(edge *storage.Edge) {
	*s += streamedSize(storage.EstimateEdgeBytes(edge, streamedValueBytes))
}

func (s *streamedSize) addPath(path *PathResult) {
	if path == nil {
		return
	}
	s.add(path.Nodes)
	s.add(path.Relationships)
	s.addNumbers(len(path.SegmentLengths), 8)
}

func (s *streamedSize) add(value interface{}) {
	if *s += valueSlotBytes; *s >= resultFirstBytes {
		return // no decision needs a larger figure
	}
	switch v := value.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, time.Duration:
	case time.Time, CypherDate, CypherLocalTime, CypherTime, CypherLocalDateTime, CypherDateTime,
		CypherDuration, *CypherDuration, CypherPoint, *CypherPoint, CypherUUID:
		*s += 64
	case string:
		s.addText(len(v))
	case storage.NodeID:
		s.addText(len(v))
	case storage.EdgeID:
		s.addText(len(v))
	case []byte:
		s.addNumbers(len(v), 1)
	case []bool:
		s.addNumbers(len(v), 1)
	case []int:
		s.addNumbers(len(v), 8)
	case []int32:
		s.addNumbers(len(v), 4)
	case []uint64:
		s.addNumbers(len(v), 8)
	case []int64:
		s.addNumbers(len(v), 8)
	case []float32:
		s.addNumbers(len(v), 4)
	case []float64:
		s.addNumbers(len(v), 8)
	case CypherVector:
		s.addNumbers(len(v.Ints)+len(v.Floats), 8)
	case []string:
		*s += sliceHeaderBytes
		for _, text := range v {
			s.addText(len(text))
		}
	case []interface{}:
		*s += sliceHeaderBytes
		s.addAll(v)
	case [][]interface{}:
		for _, row := range v {
			*s += sliceHeaderBytes
			s.addAll(row)
		}
	case map[string]interface{}:
		s.addMap(v)
	case map[string]string:
		*s += mapHeaderBytes
		for name, text := range v {
			s.addText(len(name))
			s.addText(len(text))
		}
	case storage.RemoteEntityValue:
		s.addMap(v)
	case []map[string]interface{}:
		for _, entry := range v {
			s.addMap(entry)
		}
	case storage.RemotePathValue:
		for _, entry := range v {
			s.addMap(entry)
		}
	case *storage.Node:
		s.addNode(v)
	case storage.Node:
		s.addNode(&v)
	case []*storage.Node:
		for _, node := range v {
			s.addNode(node)
		}
	case []storage.Node:
		for index := range v {
			s.addNode(&v[index])
		}
	case *storage.Edge:
		s.addEdge(v)
	case storage.Edge:
		s.addEdge(&v)
	case []*storage.Edge:
		for _, edge := range v {
			s.addEdge(edge)
		}
	case []storage.Edge:
		for index := range v {
			s.addEdge(&v[index])
		}
	case *PathResult:
		s.addPath(v)
	case PathResult:
		s.addPath(&v)
	default:
		*s += resultBatchBytes
	}
}
