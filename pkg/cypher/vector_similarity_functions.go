package cypher

import (
	"context"
	"strings"
	"sync/atomic"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/math/vector"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
)

// vector.similarity.cosine(a, b) and vector.similarity.euclidean(a, b), as
// Neo4j 5.26 and 2026.09 compute them (#907): a score in [0, 1], bit for bit
// (vector.Neo4jCosineSimilarity, vector.Neo4jEuclideanSimilarity). Null in,
// null out. An argument may be a VECTOR value or a list; one that is neither
// is a TypeError; a list that isn't a
// valid vector for the function (empty, a coordinate that isn't a finite
// number, a zero vector for cosine) and vectors of different dimensions are
// Neo4j's ArgumentErrors.

func init() {
	cypherfn.Register("vector.similarity.cosine", fnVectorSimilarity("cosine"), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("vector.similarity.euclidean", fnVectorSimilarity("euclidean"), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
}

// fnVectorSimilarity checks a, then b, then their dimensions, as Neo4j does. Vectors with a
// score are valid and of one length, so they are only checked when they have none.
func fnVectorSimilarity(function string) cypherfn.Func {
	return func(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
		if len(args) != 2 {
			return nil, argumentCountError("vector.similarity."+function, "2", len(args))
		}
		values, err := evalArgs(ctx, args)
		if err != nil || values[0] == nil || values[1] == nil {
			return nil, err
		}
		a, err := similarityVectorArgument(workCtx, function, "a", args[0], values[0])
		if err != nil {
			return nil, err
		}
		b, unread := similarityVectorArgument(workCtx, function, "b", args[1], values[1])
		if unread == nil {
			if score, ok := a.similarity(function, b); ok {
				return score, nil
			}
		}
		if !a.valid(function) {
			return nil, invalidSimilarityVector(function, "a")
		}
		if unread != nil {
			return nil, unread
		}
		if !b.valid(function) {
			return nil, invalidSimilarityVector(function, "b")
		}
		return nil, localizedStatusError("Neo.ClientError.Statement.ArgumentError", "InvalidArgumentValue",
			localization.CypherCoreVectorSimilarityDimensions(function))
	}
}

// similarityVector is a vector as the value holds it, in single or in double precision. It
// is the value's own list, not a copy: a list that a row, a node or a parameter holds is
// never written to, a change gives the property another one.
type similarityVector struct {
	single []float32
	double []float64
}

func (a similarityVector) similarity(function string, b similarityVector) (float64, bool) {
	switch {
	case a.single != nil && b.single != nil:
		return similarityOf(function, a.single, b.single)
	case a.single != nil:
		return similarityOf(function, a.single, b.double)
	case b.single != nil:
		return similarityOf(function, a.double, b.single)
	}
	return similarityOf(function, a.double, b.double)
}

func similarityOf[A, B float32 | float64](function string, a []A, b []B) (float64, bool) {
	if function == "cosine" {
		return vector.Neo4jCosineSimilarity(a, b)
	}
	return vector.Neo4jEuclideanSimilarity(a, b)
}

func (a similarityVector) valid(function string) bool {
	if a.single != nil {
		return validSimilarityVector(function, a.single)
	}
	return validSimilarityVector(function, a.double)
}

func validSimilarityVector[T float32 | float64](function string, coordinates []T) bool {
	if function == "cosine" {
		return vector.Neo4jCosineVectorValid(coordinates)
	}
	return vector.Neo4jEuclideanVectorValid(coordinates)
}

// similarityVectorArgument reads a vector.similarity argument, whose text is expression: a
// VECTOR, or a list of numbers. A list holding anything else isn't a valid vector; a value
// that is neither is a TypeError. The numbers of a parameter's list that has no precision of
// its own are kept until the statement reads another such list.
func similarityVectorArgument(ctx context.Context, function, argument, expression string, value interface{}) (similarityVector, error) {
	if typed, isVector := value.(CypherVector); isVector {
		if typed.Type.IsFloat() {
			return similarityVector{double: typed.Floats}, nil
		}
		coordinates := make([]float64, typed.Dimension())
		for i := range coordinates {
			coordinates[i] = typed.floatAt(i)
		}
		return similarityVector{double: coordinates}, nil
	}
	items, isList := valueconvert.ReadList(value)
	if !isList {
		return similarityVector{}, localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
			localization.CypherCoreFunctionArgumentInvalid("vector.similarity."+function, "LIST<INTEGER | FLOAT>", neo4jValueRepr(value)))
	}
	if single, held := items.Singles(); held {
		return similarityVector{single: single}, nil
	}
	var kept *atomic.Pointer[parameterVector]
	boxed, _ := value.([]interface{})
	if len(boxed) > 0 && strings.HasPrefix(strings.TrimSpace(expression), "$") {
		if execution := executionPlansOf(ctx); execution != nil && execution.plans.Load() != nil {
			kept = &execution.parameterVector
			if known := kept.Load(); known != nil && len(known.items) == len(boxed) && &known.items[0] == &boxed[0] {
				return similarityVector{double: known.coordinates}, nil
			}
		}
	}
	coordinates, numeric := items.Numbers()
	if !numeric {
		return similarityVector{}, invalidSimilarityVector(function, argument)
	}
	if kept != nil {
		kept.Store(&parameterVector{items: boxed, coordinates: coordinates})
	}
	return similarityVector{double: coordinates}, nil
}

// parameterVector is the last list of a parameter that a statement compared vectors with,
// and its numbers. It holds the list itself, so that no other list can have its place.
type parameterVector struct {
	items       []interface{}
	coordinates []float64
}

func invalidSimilarityVector(function, argument string) error {
	return localizedStatusError("Neo.ClientError.Statement.ArgumentError", "InvalidArgumentValue",
		localization.CypherCoreVectorSimilarityInvalidVector(function, argument))
}
