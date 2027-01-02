package workcensus

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/tools/go/ssa"
)

// ringProgram has types that all embed one interface and can hold each other, so that their
// generated methods call each other in any order. The method is called on the interface, on
// the implementation itself, and as a method value of both.
func ringProgram(t *testing.T, types int) (*Program, *ssa.Function) {
	t.Helper()
	var source strings.Builder
	source.WriteString(`package ring
type Store interface{ Read() int }
type base struct{}
func (*base) Read() int { return 1 }
func call(f func() int) int { return f() }
func Direct(b *base) int { return b.Read() }
func Through(s Store) int { return s.Read() }
func Value(s Store) int { return call(s.Read) }
func BaseValue(b *base) int { return call(b.Read) }
func Root(n int) int {
	var s Store = &base{}
	Direct(&base{})
	BaseValue(&base{})
	for range n {
		switch n {
`)
	for i := range types {
		fmt.Fprintf(&source, "\t\tcase %d:\n\t\t\ts = &w%d{s}\n", i, i)
	}
	source.WriteString("\t\t}\n\t}\n\treturn Through(s) + Value(s)\n}\n")
	for i := range types {
		fmt.Fprintf(&source, "type w%d struct{ Store }\n", i)
	}
	dir := t.TempDir()
	for name, text := range map[string]string{"go.mod": "module census.ring\n\ngo 1.26\n", "source.go": source.String()} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	p, err := LoadProgram(Config{Dir: dir, Patterns: []string{"./..."}})
	if err != nil {
		t.Fatal(err)
	}
	for _, fn := range p.Functions {
		if fn.Name() == "Read" && fn.Synthetic == "" {
			return p, fn
		}
	}
	t.Fatal("the implementation is missing")
	return nil, nil
}

// pathFact is what a client learns from a path.
type pathFact struct {
	site   ssa.CallInstruction
	direct bool
	bound  string
}

func factOf(path CallPath, name string) pathFact {
	fact := pathFact{site: path.Site, direct: len(path.Via) == 0}
	if receiver, ok := path.BoundReceiver(name); ok {
		fact.bound = receiver.String()
	}
	return fact
}

// everyPath follows each path without a repeated wrapper.
func everyPath(p *Program, fn *ssa.Function) (facts map[pathFact]bool, paths int) {
	facts = map[pathFact]bool{}
	on := map[*ssa.Function]bool{}
	var visit func(at *ssa.Function, via []*ssa.Function)
	visit = func(at *ssa.Function, via []*ssa.Function) {
		for _, edge := range p.CallGraph.Nodes[at].In {
			if edge.Site != nil && realSourceInstruction(edge.Site) {
				paths++
				facts[factOf(CallPath{Site: edge.Site, Via: via}, fn.Name())] = true
			} else if caller := edge.Caller.Func; caller.Synthetic != "" && !on[caller] {
				on[caller] = true
				visit(caller, append([]*ssa.Function{caller}, via...))
				delete(on, caller)
			}
		}
	}
	visit(fn, nil)
	return facts, paths
}

// The paths that are listed tell a client all that every path would.
func TestSourceCallPathsTellWhatEveryPathTells(t *testing.T) {
	p, read := ringProgram(t, 5)
	want, paths := everyPath(p, read)
	got := map[pathFact]bool{}
	listed := p.SourceCallPaths(read)
	for _, path := range listed {
		got[factOf(path, read.Name())] = true
	}
	if len(got) != len(want) || len(listed) >= paths {
		t.Fatalf("%d facts of %d, from %d paths of %d", len(got), len(want), len(listed), paths)
	}
	callers, direct, bound := map[string]bool{}, false, map[string]bool{}
	for fact := range want {
		if !got[fact] {
			t.Errorf("missing: %v", fact)
		}
		callers[fact.site.Parent().Name()] = true
		direct = direct || fact.direct
		if fact.bound != "" {
			bound[fact.bound] = true
		}
	}
	if !callers["Direct"] || !callers["Through"] || !callers["call"] || !direct || len(bound) != 2 {
		t.Fatalf("the program does not have each kind of call: callers %v, direct %v, method values of %v", callers, direct, bound)
	}
}

// With 24 types there are more paths than any walk could follow one by one.
func TestSourceCallPathsOfManyEmbeddingTypes(t *testing.T) {
	small, read := ringProgram(t, 5)
	few := len(small.SourceCallPaths(read))
	many, read := ringProgram(t, 24)
	if got := len(many.SourceCallPaths(read)); got != few {
		t.Fatalf("%d paths with 24 types, %d with 5", got, few)
	}
}
