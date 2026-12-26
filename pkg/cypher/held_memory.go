package cypher

import (
	"context"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/util"
)

// heldMemory is the second figure of a statement's memory account: the bytes
// its rows really hold, for the application memory limit. The first
// (memoryScope) is Neo4j's estimate for the transaction limits, in which an
// entity is a reference.
//
// A stage that keeps rows registers one heldRows, reports each row when it
// appends it, and so asks the limit before it keeps the next. What several rows
// or stages share counts once (util.KeptValues). A clause list gives its stages
// back when it ends (mark, releaseSince), and the stages before the last one as
// soon as their rows are used up (keepLast). The rows it returns count where its
// caller keeps them; the statement's own are counted once more, exactly, when it
// ends (settle).
//
// These stages report each row: the rows collected before a clause, WITH,
// RETURN with ORDER BY, DISTINCT, SKIP and LIMIT, CALL subqueries, UNION, and the
// result stream. MATCH, OPTIONAL MATCH and procedure calls report their rows
// when they hand them over, and aggregation the rows it makes of its groups. The
// result of any other route is counted when it is complete (settle).
//
// It belongs to the statement's goroutine.
type heldMemory struct {
	limit   func(total int64) error // nil: no limit
	values  util.KeptValues
	granted int64
	stages  []*heldRows
	refused error
}

// heldMemoryStep is how far ahead of a growing statement the limit is asked.
const heldMemoryStep = 64 << 10

// heldStatements counts the running statements that have a limit, so that the
// others do not look for one.
var heldStatements atomic.Int64

func heldMemoryFromContext(ctx context.Context) *heldMemory {
	if heldStatements.Load() == 0 {
		return nil
	}
	stream, _ := ctx.Value(resultStreamKey{}).(*ResultStream)
	if stream == nil || stream.held.limit == nil {
		return nil
	}
	return &stream.held
}

// heldRows are the rows one stage keeps. A nil one, of a statement without a
// limit, keeps nothing.
type heldRows struct {
	memory *heldMemory
	rows   util.KeptRows
	count  int
	buffer []any
}

// stage registers a stage.
func (h *heldMemory) stage() *heldRows {
	if h == nil {
		return nil
	}
	stage := &heldRows{memory: h, rows: h.values.Rows()}
	h.stages = append(h.stages, stage)
	return stage
}

// keep adds a result row, or fails with the error that ends the statement.
func (r *heldRows) keep(values []any) error {
	if r == nil {
		return nil
	}
	return r.add(values, 0)
}

// keepRow is keep for a binding row.
func (r *heldRows) keepRow(row pipelineRow) error {
	if r == nil {
		return nil
	}
	r.buffer = r.buffer[:0]
	for _, value := range row {
		r.buffer = append(r.buffer, value)
	}
	return r.add(r.buffer, 48+16*int64(len(row)))
}

func (r *heldRows) add(values []any, extra int64) error {
	r.count++
	r.rows.Keep(values, extra)
	return r.memory.ask()
}

// keepRows reports rows that a stage hands over at once.
func (h *heldMemory) keepRows(rows []pipelineRow) error {
	stage := h.stage()
	if stage == nil {
		return nil
	}
	for _, row := range rows {
		if err := stage.keepRow(row); err != nil {
			return err
		}
	}
	return nil
}

func (r *heldRows) release() {
	if r != nil {
		r.rows.Release()
		r.count = 0
	}
}

// mark is the place of the next stage, for releaseSince and keepLast.
func (h *heldMemory) mark() int {
	if h == nil {
		return 0
	}
	return len(h.stages)
}

func (h *heldMemory) releaseSince(mark int) {
	if h == nil || mark >= len(h.stages) {
		return
	}
	for _, stage := range h.stages[mark:] {
		stage.release()
	}
	clear(h.stages[mark:])
	h.stages = h.stages[:mark]
}

// keepLast gives back the stages since mark but the last one, whose rows are all
// that is left of them. rows is how many of those the stage's clause passes on:
// when it dropped some (SKIP, LIMIT, DISTINCT), the rest is counted anew.
func (h *heldMemory) keepLast(mark int, rows []pipelineRow) error {
	if h == nil || mark >= len(h.stages) {
		return nil
	}
	last := h.stages[len(h.stages)-1]
	h.stages = h.stages[:len(h.stages)-1]
	h.releaseSince(mark)
	h.stages = append(h.stages, last)
	if last.count == len(rows) {
		return nil
	}
	h.releaseSince(mark)
	return h.keepRows(rows)
}

// handOverRows is keepLast for a stage that reports its rows only now.
func (h *heldMemory) handOverRows(mark int, rows []pipelineRow) error {
	if h == nil {
		return nil
	}
	if err := h.keepRows(rows); err != nil {
		return err
	}
	return h.keepLast(mark, rows)
}

// ask asks the limit when what is held has outgrown what it granted, and gives
// back what is no longer held.
func (h *heldMemory) ask() error {
	if h.refused != nil {
		return h.refused
	}
	total := h.values.Bytes()
	if h.limit == nil || total <= h.granted && h.granted-total < 2*heldMemoryStep {
		return nil
	}
	ahead := (total + heldMemoryStep - 1) / heldMemoryStep * heldMemoryStep
	if h.limit(ahead) != nil {
		return h.set(total)
	}
	h.granted = ahead
	return nil
}

func (h *heldMemory) set(total int64) error {
	if err := h.limit(total); err != nil {
		h.refused = applicationMemoryRefusal(err)
		return h.refused
	}
	h.granted = total
	return nil
}

// settle counts exactly rows, all that is left of the statement.
func (h *heldMemory) settle(rows [][]any) error {
	if h.limit == nil || h.refused != nil {
		return h.refused
	}
	h.values, h.stages = util.KeptValues{}, nil
	stage := h.stage()
	for _, row := range rows {
		stage.rows.Keep(row, 0)
	}
	return h.set(h.values.Bytes())
}

// applicationMemoryRefusal is the error of a statement whose rows the
// application memory limit refused with cause. Its status ends the statement's
// transaction (EndsTransaction), as a transaction memory limit's does.
func applicationMemoryRefusal(cause error) error {
	return &classifiedCypherError{cause: localizedError(memory.RefusalMessage(cause), &memory.RefusedError{Cause: cause}), code: memory.RefusalCode}
}
