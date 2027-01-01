package capturecensus

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The methods that Go generates for embedded types stand between a call and the function that
// loses the request. The census finds the holder of the request behind them: behind one that
// calls another, and behind types that can call each other in any order.
func TestRequestIsFoundBehindGeneratedMethods(t *testing.T) {
	const leaf = `
type innerStep interface{ run() error }
type outerStep interface{ run() error }
type entryStep interface{ run() error }
type leaf struct{ e *Engine }
func (l *leaf) run() error { return l.e.capture(context.Background()) }
func holder(ctx context.Context, s entryStep) error { _ = ctx; return s.run() }
`
	var ring strings.Builder
	ring.WriteString("func wire(ctx context.Context, e *Engine, n int) error {\n\tvar s innerStep = &leaf{e}\n\tfor range n {\n\t\tswitch n {\n")
	for i := range 6 {
		fmt.Fprintf(&ring, "\t\tcase %d:\n\t\t\ts = &ring%d{s}\n", i, i)
	}
	ring.WriteString("\t\t}\n\t}\n\treturn holder(ctx, &first{s})\n}\ntype first struct{ innerStep }\nvar _ = wire\n")
	for i := range 6 {
		fmt.Fprintf(&ring, "type ring%d struct{ innerStep }\n", i)
	}
	for name, body := range map[string]string{
		"one that calls another": `type inner struct{ innerStep }
type outer struct{ outerStep }
func wire(ctx context.Context, e *Engine) error { return holder(ctx, &outer{&inner{&leaf{e}}}) }
var _ = wire
`,
		"a ring": ring.String(),
	} {
		t.Run(name, func(t *testing.T) {
			require.Contains(t, strings.Join(routeCensus(t, leaf+body, nil).Violations, "\n"), "(*capture.fixture.leaf).run <- capture.fixture.holder")
		})
	}
}

// One call runs method values of two interfaces, of which one is public. Both hold a type with
// a generated method, so neither interface is that method's receiver. The route by the private
// one is followed, and the one by the public one is listed as a crossing.
func TestMethodValuesOfTwoInterfacesAreToldApart(t *testing.T) {
	census := func(t *testing.T, public, private bool) Inventory {
		c, p := fixture(t, routeEngine+"type Store interface{ Put() error }\nfunc (e *Engine) Reads(ctx context.Context) error { return e.capture(ctx) }\nvar _ = (*Engine).Reads\n")
		require.NoError(t, os.MkdirAll(filepath.Join(c.Dir, "api"), 0700))
		body := `package api
import (
	"context"
	fixture "capture.fixture"
)
type local interface{ Put() error }
type held interface{ Put() error }
type leaf struct{ e *fixture.Engine }
func (l *leaf) Put() error { return l.e.Reads(context.Background()) }
type wrapper struct{ held }
func run(ctx context.Context, f func() error) error { _ = ctx; return f() }
func byPublic(ctx context.Context, s fixture.Store) error { return run(ctx, s.Put) }
func byPrivate(ctx context.Context, s local) error { return run(ctx, s.Put) }
`
		if public {
			body += "func WirePublic(ctx context.Context, e *fixture.Engine) error { return byPublic(ctx, &wrapper{&leaf{e}}) }\n"
		}
		if private {
			body += "func WirePrivate(ctx context.Context, e *fixture.Engine) error { return byPrivate(ctx, &wrapper{&leaf{e}}) }\n"
		}
		require.NoError(t, os.WriteFile(filepath.Join(c.Dir, "api", "api.go"), []byte(body), 0600))
		p.Capture = []string{"(*capture.fixture.Engine).capture"}
		p.ContextOwners = p.Capture
		p.DeferredPublicAPI = ScopeEntry{Reason: "tracked public API", Approver: "control"}
		i, err := Extract(c, p)
		require.NoError(t, err)
		return i
	}
	const route = "(*capture.fixture/api.leaf).Put <- capture.fixture/api.run"
	for _, way := range []struct{ public, private bool }{{true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprintf("public %v, private %v", way.public, way.private), func(t *testing.T) {
			i := census(t, way.public, way.private)
			require.Equal(t, way.private, strings.Contains(strings.Join(i.Violations, "\n"), route), i.Violations)
			crossed := false
			for _, crossing := range i.BoundaryCrossings {
				crossed = crossed || strings.Contains(crossing.Entry, "api.leaf).Put")
			}
			require.Equal(t, way.public, crossed, i.BoundaryCrossings)
		})
	}
}
