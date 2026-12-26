package saga

import (
	"errors"
	"fmt"
	"math"
	"os"
)

// Dory2.0-style Elastic Latent Recurrence (arXiv:2610.12582) adapted to the
// fixed 32-layer SAGA HGRNBit backbone: an 8-layer input block, a shared
// 16-layer recurrent block executed 1..4 times, and an 8-layer output block.
const (
	loopInputLayers       = 8
	loopRecurrentLayers   = 16
	loopOutputLayers      = 8
	loopRecurrentStart    = loopInputLayers
	loopRecurrentEnd      = loopRecurrentStart + loopRecurrentLayers
	loopOutputStart       = loopRecurrentEnd
	maxLoops              = 4
	loopConditioningMagic = "SAGALOOP"
	loopConditioningSize  = 20 + maxLoops*maxLoops*width*4
)

type loopCacheMode int

const (
	// loopCacheLast keeps one recurrent state per layer. Earlier loops run on
	// a scratch copy restored from the committed state; only the final loop
	// commits state, matching Dory2.0 last-loop KV caching.
	loopCacheLast loopCacheMode = iota
	// loopCachePerLoop keeps an independent recurrent state per loop.
	loopCachePerLoop
)

// loopConditioning stores the learned per-position and per-budget vectors
// c_i added to the shared recurrent block input on every loop.
type loopConditioning struct {
	// cond[budget-1][turn] is the width-2560 conditioning vector for a request
	// with budget loops and 0-based loop index turn.
	cond [maxLoops][maxLoops][width]float32
}

func parseLoopCacheMode(s string) (loopCacheMode, error) {
	switch s {
	case "", "last_loop":
		return loopCacheLast, nil
	case "per_loop":
		return loopCachePerLoop, nil
	default:
		return 0, fmt.Errorf("invalid SAGA loop cache mode %q", s)
	}
}

func loadLoopConditioning(path string) (*loopConditioning, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) != loopConditioningSize || string(data[:8]) != loopConditioningMagic {
		return nil, errors.New("invalid SAGA loop conditioning file")
	}
	version := le.Uint32(data[8:12])
	budgets := le.Uint32(data[12:16])
	units := le.Uint32(data[16:20])
	if version != 1 || budgets != maxLoops || units != width {
		return nil, errors.New("incompatible SAGA loop conditioning file")
	}
	lc := new(loopConditioning)
	off := 20
	for b := range maxLoops {
		for t := range maxLoops {
			for j := range width {
				v := math.Float32frombits(le.Uint32(data[off:]))
				off += 4
				if !finite(v) {
					return nil, errors.New("nonfinite SAGA loop conditioning")
				}
				lc.cond[b][t][j] = v
			}
		}
	}
	return lc, nil
}

func saveLoopConditioning(path string, lc *loopConditioning) error {
	if lc == nil {
		return errors.New("nil SAGA loop conditioning")
	}
	data := make([]byte, loopConditioningSize)
	copy(data[:8], loopConditioningMagic)
	le.PutUint32(data[8:12], 1)
	le.PutUint32(data[12:16], maxLoops)
	le.PutUint32(data[16:20], width)
	off := 20
	for b := range maxLoops {
		for t := range maxLoops {
			for j := range width {
				v := lc.cond[b][t][j]
				if !finite(v) {
					return errors.New("nonfinite SAGA loop conditioning")
				}
				le.PutUint32(data[off:], math.Float32bits(v))
				off += 4
			}
		}
	}
	return os.WriteFile(path, data, 0o644)
}

// loopConditioningSummary reports per-budget/per-loop L2 norms of the
// conditioning table.
func loopConditioningSummary(lc *loopConditioning) [maxLoops][maxLoops]float64 {
	var out [maxLoops][maxLoops]float64
	if lc == nil {
		return out
	}
	for b := range maxLoops {
		for t := range maxLoops {
			var sum float64
			for _, v := range lc.cond[b][t] {
				sum += float64(v) * float64(v)
			}
			out[b][t] = math.Sqrt(sum)
		}
	}
	return out
}
