package saga

import (
	"context"
	"errors"
	"math"
	"regexp"
)

type quantityOp uint8

const (
	quantityUnknown quantityOp = iota
	quantitySum
	quantityDifference
)

var quantityPlanQuestion = regexp.MustCompile(`(?i)^for "([a-z][a-z0-9 -]{0,95})" and "([a-z][a-z0-9 -]{0,95})", ([a-z][a-z ]{0,95})\?$`)

const quantityPlanUnavailable = "No verified crate operation selected."

// Independently validate the user's intended operation before a proposal
// can reach the graph. Aliases are exact; a negation or extra intent does
// not turn into a different supported request.
func requestedQuantityOp(clause string) quantityOp {
	switch clause {
	case "what is the total crate count", "how many crates are there altogether", "what is the combined number of crates":
		return quantitySum
	case "what is the difference in crate counts", "how far apart are the crate counts", "what is the absolute gap in crate counts":
		return quantityDifference
	default:
		return quantityUnknown
	}
}

// Fit a tiny cosine head to operation-only seeds. Keep the site names and
// record values out of the head and keep the existing backbone frozen.
func (g *Generator) fitQuantityPlanner(ctx context.Context) (func(context.Context, string) (quantityOp, error), error) {
	centroids := [3][]float32{}
	seeds := [3][]string{
		quantitySum:        {"add the inventories", "sum the two crate counts", "compute the total number of units"},
		quantityDifference: {"subtract the smaller inventory from the larger", "find the gap between the two crate counts", "compute the difference between the quantities"},
	}
	embed := func(ctx context.Context, text string) ([]float32, error) {
		ctx, release, err := g.acquire(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		x, err := g.model.pooledText(ctx, text)
		if err != nil {
			return nil, err
		}
		if !normalizeQuantityFeature(x) {
			return nil, errors.New("invalid SAGA quantity plan features")
		}
		return x, nil
	}
	for op := quantitySum; op <= quantityDifference; op++ {
		centroid := make([]float32, width)
		for _, seed := range seeds[op] {
			x, err := embed(ctx, seed)
			if err != nil {
				return nil, err
			}
			for i, v := range x {
				centroid[i] += v
			}
		}
		if !normalizeQuantityFeature(centroid) {
			return nil, errors.New("invalid SAGA quantity plan centroid")
		}
		centroids[op] = centroid
	}
	return func(ctx context.Context, clause string) (quantityOp, error) {
		x, err := embed(ctx, clause)
		if err != nil {
			return quantityUnknown, err
		}
		var gap float64
		for i, v := range x {
			gap += float64(v) * float64(centroids[quantitySum][i]-centroids[quantityDifference][i])
		}
		switch {
		case gap >= 0.0001:
			return quantitySum, nil
		case gap <= -0.0001:
			return quantityDifference, nil
		default:
			return quantityUnknown, nil
		}
	}, nil
}

func normalizeQuantityFeature(x []float32) bool {
	if len(x) != width {
		return false
	}
	norm := math.Sqrt(magnitude(x))
	if norm <= 0 || math.IsNaN(norm) || math.IsInf(norm, 0) {
		return false
	}
	for i := range x {
		x[i] = float32(float64(x[i]) / norm)
	}
	return true
}
