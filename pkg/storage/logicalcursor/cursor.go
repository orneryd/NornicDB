// Package logicalcursor prototypes a read-only cursor for a single authorized,
// sealed stream. It never uses search rank or an expected result count as proof
// of coverage. The ledger is a trusted input, independent of graph construction.
package logicalcursor

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// Scope binds one immutable admission revision to an authorized population.
// Stream identifies the entire predicate/subject filter, not a search term.
type Scope struct{ Database, Stream, Revision, Principal string }

// Receipt binds the admitted content of one relationship to its stable address.
// Recorded is the admission timeline, not the time of the reported event.
type Receipt struct {
	ID       storage.EdgeID
	Recorded int64
	Digest   [32]byte
}

// Admit captures original content before constructing any traversal links.
func Admit(id storage.EdgeID, recorded int64, content string) Receipt {
	return Receipt{id, recorded, sha256.Sum256([]byte(content))}
}

// Ledger represents a sealed caller-supplied sequence. Its zero value is unsealed.
type Ledger struct {
	scope Scope
	rows  []Receipt
}

// ErrIncomplete indicates an untrusted or incomplete read, never a negative fact.
var ErrIncomplete = errors.New("logical cursor: incomplete scope")

// Seal accepts a caller-certified complete list in (Recorded, ID) order.
// This prototype retains an immutable copy of the admission headers in memory.
func Seal(s Scope, rows []Receipt) (*Ledger, error) {
	if s.Database == "" || s.Stream == "" || s.Revision == "" || s.Principal == "" {
		return nil, ErrIncomplete
	}
	seen := make(map[storage.EdgeID]bool, len(rows))
	for i, r := range rows {
		if r.ID == "" || strings.HasPrefix(string(r.ID), prefix) || seen[r.ID] {
			return nil, ErrIncomplete
		}
		if i > 0 {
			prev := rows[i-1]
			if prev.Recorded > r.Recorded || (prev.Recorded == r.Recorded && prev.ID >= r.ID) {
				return nil, ErrIncomplete
			}
		}
		seen[r.ID] = true
	}
	return &Ledger{s, append([]Receipt(nil), rows...)}, nil
}

const prefix = "lc/"

func key(s Scope, role string, prev storage.EdgeID) storage.EdgeID {
	// Length framing keeps arbitrary identifiers distinct, including separators.
	var b strings.Builder
	for _, v := range []string{s.Database, s.Stream, s.Revision, s.Principal, role, string(prev)} {
		b.WriteString(strconv.Itoa(len(v)))
		b.WriteByte('/')
		b.WriteString(v)
	}
	d := sha256.Sum256([]byte(b.String()))
	return storage.EdgeID(prefix + base64.RawURLEncoding.EncodeToString(d[:]))
}

// Markers returns the start and end relationship IDs for this stream.
// The writer must create both markers and every Link before publishing a revision.
func Markers(s Scope) (storage.EdgeID, storage.EdgeID) { return key(s, "start", ""), key(s, "end", "") }

// Link constructs the single canonical NEXT slot after from. Other relationship
// IDs are outside the cursor index, even if they also have the type NEXT.
func Link(s Scope, from, to storage.EdgeID) *storage.Edge {
	return &storage.Edge{ID: key(s, "next", from), Type: "NEXT", StartNode: storage.EdgeEndpointID(from), EndNode: storage.EdgeEndpointID(to)}
}

// Coverage describes the delivery of this stream prefix. Complete says nothing
// about whether two delivered claims contradict each other.
type Coverage uint8

const (
	Incomplete Coverage = iota
	More
	Complete
)

// Authorize must check the caller's current permission to read the link or
// record, including its content. Denial invalidates this cursor.
type Authorize func(context.Context, Scope, *storage.Edge) bool

// Cursor owns a pinned snapshot. Use sequentially and always call Close.
type Cursor struct {
	view   storage.EntityReadSnapshot
	ledger *Ledger
	allow  Authorize
	cutoff int64
	after  storage.EdgeID
	pos    int
}

// Open pins a namespaced relationship snapshot. The caller supplies the
// authenticated scope separately from the ledger to detect scope substitution.
func Open(ctx context.Context, db *storage.NamespacedEngine, scope Scope, ledger *Ledger, cutoff int64, allow Authorize) (*Cursor, error) {
	if db == nil || ledger == nil || allow == nil || scope != ledger.scope || scope.Stream == "" || scope.Database != db.Namespace() {
		return nil, ErrIncomplete
	}
	view, err := storage.OpenEntityReadSnapshot(ctx, db, true)
	if err != nil {
		return nil, err
	}
	first, _ := Markers(scope)
	c := &Cursor{view: view, ledger: ledger, allow: allow, cutoff: cutoff, after: first}
	if _, err = c.read(ctx, first, "START"); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func (c *Cursor) read(ctx context.Context, id storage.EdgeID, kind string) (*storage.Edge, error) {
	e, err := c.view.ReadEdge(ctx, id)
	if err != nil {
		return nil, errors.Join(ErrIncomplete, err)
	}
	if e == nil || e.ID != id || e.Type != kind || !c.allow(ctx, c.ledger.scope, e) {
		return nil, ErrIncomplete
	}
	return e, nil
}

// Record contains only the fields covered by the receipt. Unchecked properties
// of the underlying edge never appear in this result.
type Record struct {
	ID       storage.EdgeID
	Recorded int64
	Content  string
}

// Check examines the boundary without consuming another report. More means
// there is another due receipt. Complete and errors both close the cursor.
func (c *Cursor) Check(ctx context.Context) (Coverage, error) {
	_, status, err := c.advance(ctx, false)
	return status, err
}

// Next returns one checked record and More, or nil and Complete after a checked
// boundary. Callers stopping early must keep More. Errors are terminal.
// A future record's body is not loaded. Its address and time come from the
// ordered admission ledger and its incoming NEXT must still agree.
func (c *Cursor) Next(ctx context.Context) (*Record, Coverage, error) {
	return c.advance(ctx, true)
}

func (c *Cursor) advance(ctx context.Context, deliver bool) (record *Record, status Coverage, err error) {
	if c.view == nil {
		return nil, Incomplete, ErrIncomplete
	}
	defer func() {
		if status != More {
			c.Close()
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, Incomplete, err
	}
	s := c.ledger.scope
	_, dest := Markers(s)
	end := c.pos == len(c.ledger.rows)
	var expected Receipt
	if !end {
		expected = c.ledger.rows[c.pos]
		dest = expected.ID
	}
	slot := Link(s, c.after, dest)
	link, err := c.read(ctx, slot.ID, slot.Type)
	if err != nil {
		return nil, Incomplete, err
	}
	if link.StartNode != slot.StartNode || link.EndNode != slot.EndNode {
		return nil, Incomplete, ErrIncomplete
	}
	if end {
		if _, err := c.read(ctx, dest, "END"); err != nil {
			return nil, Incomplete, err
		}
		return nil, Complete, nil
	}
	if expected.Recorded > c.cutoff {
		return nil, Complete, nil
	}
	if !deliver {
		return nil, More, nil
	}
	row, err := c.read(ctx, dest, "REPORT")
	if err != nil {
		return nil, Incomplete, err
	}
	content, ok := row.Properties["content"].(string)
	tick, valid := row.Properties["recorded"].(int64)
	if !ok || !valid || Admit(row.ID, tick, content) != expected {
		return nil, Incomplete, ErrIncomplete
	}
	c.after = dest
	c.pos++
	return &Record{row.ID, tick, content}, More, nil
}

// Close releases the pinned view. It is safe to call repeatedly.
func (c *Cursor) Close() {
	if c.view != nil {
		c.view.Close()
		c.view = nil
	}
}
