package cypher

import (
	"context"
	"fmt"
	"strings"
	"unsafe"
)

// These programs are exclusively constructed by compileMutationReadUseValue:
// origins/readUses is true, loops is empty, and compilation never imports an
// ordinary cached subprogram. The canonical compiler's transient allocations
// precede this retained-publication boundary. No published AST is rewritten.
func (owner *mutationReadUseOwner) prepareProgram(ctx context.Context, expression string) (string, int64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	bytes := int64(len(expression))
	if err := owner.programMemory.grow(bytes); err != nil {
		return "", 0, err
	}
	return strings.Clone(expression), bytes, nil
}

func (owner *mutationReadUseOwner) retainProgram(ctx context.Context, expression string, program *rowValueProgram) (*rowValueProgram, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if program == nil {
		return nil, 0, unresolvedStatementError()
	}
	_, bytes, err := mutationReadProgramNode(program.root, expression, false)
	if err != nil {
		return nil, 0, err
	}
	bytes += int64(unsafe.Sizeof(rowValueProgram{}))
	if err := owner.programMemory.grow(bytes); err != nil {
		return nil, 0, err
	}
	// Count first, then compact only newly owned string backing. In particular,
	// DecodeString's builder may retain raw-literal capacity beyond decoded len.
	root, _, err := mutationReadProgramNode(program.root, expression, true)
	if err != nil {
		return nil, 0, err
	} // identical structural pass; defensive only
	program.root = root
	return program, bytes, nil
}

func (owner *mutationReadUseOwner) validProgram() error {
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.failure != nil {
		return owner.failure
	}
	if owner.closed {
		return unresolvedStatementError()
	}
	return nil
}

func (owner *mutationReadUseOwner) failedProgram(err error) *rowValueProgram {
	owner.mu.Lock()
	if owner.failure == nil {
		owner.failure = err
	}
	failure := owner.failure
	owner.mu.Unlock()
	return &rowValueProgram{root: &mutationReadUseFailedNode{err: failure}}
}

// mutationReadProgramText borrows only an exact byte window of the cache
// entry's independently owned expression, never equal text in another buffer.
func mutationReadProgramText(value *string, expression string, compact bool) int64 {
	if _, borrowed := borrowedExpressionOffset(expression, *value); borrowed || *value == "" {
		return 0
	}
	bytes := int64(len(*value))
	if compact {
		*value = strings.Clone(*value)
	}
	return bytes
}

func mutationReadProgramLabels(labels *labelExpression, expression string, compact bool) int64 {
	if labels == nil {
		return 0
	}
	bytes := int64(unsafe.Sizeof(*labels)) + int64(cap(labels.operands))*int64(unsafe.Sizeof((*labelExpression)(nil)))
	bytes += mutationReadProgramText(&labels.name, expression, compact) + mutationReadProgramText(&labels.expression, expression, compact)
	for _, operand := range labels.operands {
		bytes += mutationReadProgramLabels(operand, expression, compact)
	}
	return bytes
}

func mutationReadProgramNode(node rowValueNode, expression string, compact bool) (rowValueNode, int64, error) {
	var bytes int64
	var failure error
	text := func(value *string) { bytes += mutationReadProgramText(value, expression, compact) }
	child := func(value *rowValueNode) {
		if failure != nil {
			return
		}
		next, size, err := mutationReadProgramNode(*value, expression, compact)
		if err != nil {
			failure = err
			return
		}
		bytes += size
		if compact {
			*value = next
		}
	}
	children := func(values []rowValueNode) {
		bytes += int64(cap(values)) * int64(unsafe.Sizeof(rowValueNode(nil)))
		for index := range values {
			child(&values[index])
		}
	}
	switch n := node.(type) {
	case nil, rowUnresolvedNode, rowEmptyListNode:
	case rowConstNode:
		bytes += int64(unsafe.Sizeof(n))
		switch value := n.value.(type) {
		case nil, bool:
		case int64, float64:
			bytes += 8
		case string:
			bytes += stringHeaderBytes
			bytes += mutationReadProgramText(&value, expression, compact)
			if compact {
				n.value = value
				node = n
			}
		default:
			return nil, 0, fmt.Errorf("unexpected retained read literal %T", n.value)
		}
	case *profileSourceProgramNode:
		bytes += int64(unsafe.Sizeof(*n))
		child(&n.root)
	case *rowReadUseValueNode:
		bytes += int64(unsafe.Sizeof(*n))
		child(&n.inner)
	case *rowSourceValueNode:
		bytes += int64(unsafe.Sizeof(*n))
		child(&n.inner)
	case *rowRuntimeValueNode:
		bytes += int64(unsafe.Sizeof(*n))
		child(&n.inner)
	case *rowBoundNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
		child(&n.inner)
	case *rowPropertyChainNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
		text(&n.variable)
		text(&n.chain)
	case *rowLiteralNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
	case *rowSubqueryNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
		text(&n.kind)
		text(&n.body)
	case *rowPredicateLabelNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.variable)
		bytes += mutationReadProgramLabels(n.labels, expression, compact)
	case *rowTextNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
	case *rowFallbackNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
	case *rowListNode:
		bytes += int64(unsafe.Sizeof(*n))
		children(n.items)
	case *rowMembershipNode:
		bytes += int64(unsafe.Sizeof(*n))
		child(&n.needle)
		child(&n.haystack)
	case *rowStringPredicateNode:
		bytes += int64(unsafe.Sizeof(*n))
		child(&n.left)
		child(&n.right)
	case *rowArithmeticNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.leftText)
		text(&n.rightText)
		child(&n.left)
		child(&n.right)
	case *rowPropertyNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
		text(&n.chain)
		child(&n.base)
	case *rowEndpointPropertyNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.argument)
		text(&n.property)
	case *rowEndpointNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
		text(&n.function)
		text(&n.variable)
	case *rowUnaryFunctionNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.function)
		child(&n.operand)
	case *rowCoalesceNode:
		bytes += int64(unsafe.Sizeof(*n))
		children(n.operands)
	case *rowRangeOperandNode:
		bytes += int64(unsafe.Sizeof(*n))
		text(&n.text)
	default:
		return nil, 0, fmt.Errorf("unexpected retained read program node %T", node)
	}
	return node, bytes, failure
}
