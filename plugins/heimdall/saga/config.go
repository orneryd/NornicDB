package saga

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

// MaxContextTokens is the combined prompt and generation capacity.
const MaxContextTokens = contextSize

// ReadOptions reads the operator's native SAGA configuration. Relative model
// and sidecar paths resolve against the configuration file's directory.
// When no configuration file is supplied, model is the checkpoint path.
func ReadOptions(path, model string, router h.DatabaseRouter) (Options, error) {
	var o Options
	if path != "" {
		f, err := os.Open(path)
		if err != nil {
			return o, err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return o, err
		}
		if !info.Mode().IsRegular() || info.Size() > 65536 {
			return o, errors.New("SAGA configuration must be a regular file of at most 64 KiB")
		}
		dec := json.NewDecoder(io.LimitReader(f, 65537))
		dec.DisallowUnknownFields()
		decoded := &o
		if err := dec.Decode(&decoded); err != nil {
			return o, fmt.Errorf("SAGA configuration: %w", err)
		}
		if decoded == nil || dec.Decode(new(any)) != io.EOF || dec.InputOffset() > 65536 {
			return o, errors.New("SAGA configuration must contain one JSON object")
		}
		if o.LoopDatabase != nil {
			return o, errors.New("SAGA cannot set the host database router from JSON")
		}
		for _, target := range []*string{
			&o.Directory, &o.LoopWeights, &o.ELRWeights, &o.HybridWeights,
			&o.ConsultHead, &o.ClarifyHead, &o.ReasonNorms, &o.ProblemExperts, &o.ScienceExperts,
			&o.ArithmeticLibrary,
		} {
			if *target != "" && !filepath.IsAbs(*target) {
				*target = filepath.Join(filepath.Dir(path), *target)
			}
		}
	}
	if o.Directory == "" {
		o.Directory = strings.TrimSpace(model)
	}
	if o.Directory == "" {
		return o, errors.New("SAGA requires a checkpoint directory")
	}
	if o.LoopQuery != "" {
		o.LoopDatabase = router
	}
	if o.GlossaryDatabase != "" {
		o.glossaryRouter = router
	}
	if o.ApprovalDatabase != "" {
		o.approvalRouter = router
	}
	if o.QuantityDatabase != "" {
		o.quantityRouter = router
	}
	return o, nil
}
