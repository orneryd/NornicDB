package workcensus

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/tools/go/ssa"
)

func TestGuardedInlineFieldUses(t *testing.T) {
	tests := []struct {
		name, body, extra string
		proven            bool
	}{
		{"guarded", `if w.node!=nil{if w.ctx==nil{return};sink(w.ctx)};saved=append(saved,w)`, "", true},
		{"no context guard", `if w.node!=nil{sink(w.ctx)}`, "", false},
		{"inverted context guard", `if w.node!=nil{if w.ctx!=nil{return};sink(w.ctx)}`, "", false},
		{"no sibling guard", `if w.ctx==nil{return};sink(w.ctx)`, "", false},
		{"call before guard", `if w.node!=nil{sink(w.ctx);if w.ctx==nil{return}}`, "", false},
		{"clobbered field", `if w.node!=nil{if w.ctx==nil{return};w.ctx=nil;sink(w.ctx)}`, "", false},
		{"different aggregate", `if w.node!=nil{if w.ctx==nil{return};sink(other.ctx)}`, `var other write`, false},
		{"guarded replay", `if w.node!=nil{if w.ctx==nil{return};sink(w.ctx)};saved=append(saved,w)`, `func replay(w write){if w.node!=nil{if w.ctx==nil{return};sink(w.ctx)}}`, true},
		{"unguarded replay", `if w.node!=nil{if w.ctx==nil{return};sink(w.ctx)};saved=append(saved,w)`, `func replay(w write){sink(w.ctx)}`, false},
		{"address escape", `if w.node!=nil{if w.ctx==nil{return};escapeWrite(&w);sink(w.ctx)}`, `var escapeWrite func(*write)`, false},
		{"reflection escape", `if w.node!=nil{if w.ctx==nil{return};sink(w.ctx)};boxed=w`, `var boxed any`, false},
		{"callback escape", `if w.node!=nil{if w.ctx==nil{return};later=func(){sink(w.ctx)}}`, `var later func()`, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := genericConfig(t)
			config.IncludeProgram = true
			config.Overlay = map[string][]byte{filepath.Join(config.Dir, "guarded.go"): []byte(`package fixture
import "context"
type write struct{ctx context.Context;node *int}
var saved []write
func sink(ctx context.Context){_=ctx.Err()}
func queue(w write){` + tt.body + `}
func entry(){queue(write{})}
` + tt.extra)}
			p := mustExtract(t, config).Program
			found := false
			for _, fn := range p.Functions {
				if fn.Name() != "entry" {
					continue
				}
				for _, block := range fn.Blocks {
					for _, instruction := range block.Instrs {
						call, ok := instruction.(*ssa.Call)
						if !ok || call.Common().StaticCallee() == nil || call.Common().StaticCallee().Name() != "queue" {
							continue
						}
						found = true
						arg := call.Common().Args[0]
						projection := p.ProjectFieldAt(arg, []int{0}, call)
						if projection.Witness == nil {
							t.Fatal("negative context input missing")
						}
						if got := p.GuardedInlineFieldUses(arg, []int{0}, projection); got != tt.proven {
							t.Errorf("guarded=%v want%v", got, tt.proven)
						}
					}
				}
			}
			if !found {
				t.Fatal("fixture call missing")
			}
		})
	}
}

func TestGuardedInlineFieldActual(t *testing.T) {
	if os.Getenv("WORKCENSUS_CAPABILITY_ACTUAL") != "1" {
		t.Skip("opt-in actual field-use population")
	}
	p, err := LoadProgram(Config{Dir: filepath.Join("..", ".."), Patterns: []string{"./pkg/search"}, BuildFlags: []string{"-tags=noui,nolocalllm"}})
	if err != nil {
		t.Fatal(err)
	}
	// The queue now receives a context separately and must not retain it
	// inside a deferred write. Check the real calls, including IndexEdge.
	var edge, admission bool
	for _, fn := range p.Functions {
		for _, block := range fn.Blocks {
			for _, instruction := range block.Instrs {
				call, ok := instruction.(*ssa.Call)
				if !ok {
					continue
				}
				target := call.Common().StaticCallee()
				if fn.Pkg != nil && fn.Pkg.Pkg.Path() == "github.com/orneryd/nornicdb/pkg/search" && target != nil && target.Pkg == fn.Pkg && target.Name() == "admitQueuedNode" {
					contexts := SuppliedContexts(call, isContext)
					if admission || fn.Name() != "queueBuildWrite" || len(fn.Params) < 2 || !isContext(fn.Params[1].Type()) || len(contexts) != 1 || contexts[0] != fn.Params[1] {
						t.Fatal("queued node admission lost its caller context")
					}
					admission = true
				}
				for _, arg := range call.Common().Args {
					if arg.Type().String() != "github.com/orneryd/nornicdb/pkg/search.deferredIndexWrite" {
						continue
					}
					if paths := InlineFieldPaths(arg.Type(), isContext); len(paths) != 0 {
						t.Fatalf("%s retains context fields %v at %s", fn, paths, p.FileSet.Position(call.Pos()))
					}
					if fn.Name() == "IndexEdge" {
						edge = true
					}
				}
			}
		}
	}
	if !edge || !admission {
		t.Fatalf("missing search queue sites: IndexEdge=%v admission=%v", edge, admission)
	}
}
