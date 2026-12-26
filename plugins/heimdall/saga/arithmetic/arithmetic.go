package arithmetic

import (
	"errors"
	"strings"
	"sync"
)

const maxFormulaBytes = 256

// Engine evaluates formulas with the compiled Lean arithmetic subsystem.
type Engine struct {
	evaluate func(*byte, uintptr, *byte, uintptr) int32
}

var operators = strings.NewReplacer(" plus ", " + ", " minus ", " - ", " times ", " * ")
var bridgeMu sync.Mutex

// Answer recognizes a standalone formula or a single "What is ...?" arithmetic
// question. The Lean parser, rather than the model, determines its result.
func (e *Engine) Answer(question string) (answer string, handled bool, err error) {
	if e == nil {
		return "", false, nil
	}
	formula := strings.TrimSpace(strings.ToLower(question))
	if strings.HasPrefix(formula, "what is ") && strings.HasSuffix(formula, "?") {
		formula = operators.Replace(strings.TrimSuffix(strings.TrimPrefix(formula, "what is "), "?"))
	}
	hasDigit := false
	for _, ch := range formula {
		switch {
		case '0' <= ch && ch <= '9':
			hasDigit = true
		case strings.ContainsRune(" \t\r\n+-*()/^=", ch):
		default:
			return "", false, nil
		}
	}
	if !hasDigit {
		return "", false, nil
	}
	if len(formula) > maxFormulaBytes {
		return "", true, errors.New("arithmetic formula exceeds 256 bytes")
	}
	input := []byte(formula)
	var output [512]byte
	bridgeMu.Lock()
	count := e.evaluate(&input[0], uintptr(len(input)), &output[0], uintptr(len(output)))
	bridgeMu.Unlock()
	if count <= 0 || count >= int32(len(output)) {
		return "", true, errors.New("Lean arithmetic bridge failed")
	}
	result := string(output[:count])
	if message, rejected := strings.CutPrefix(result, "error: "); rejected {
		return "", true, errors.New(message)
	}
	return result, true, nil
}
