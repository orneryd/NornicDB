// Package storeabilities guards what a wrapper around a store passes on.
//
// A caller asks a store for an ability beyond storage.Engine by an interface. A wrapper that
// has not got the methods says no for the store beneath it, without an error: the caller takes a
// slower way or gives another answer. So every interface of the module that a store, a
// transaction or a wrapper satisfies is either passed on by each wrapper or refused with a
// reason (passed_on.go). It does not matter who asks for it, or how: what no interface names
// cannot be asked for.
package storeabilities

import (
	"errors"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"golang.org/x/tools/go/packages"
)

const module = "github.com/orneryd/nornicdb/"

// census is what the source says: the abilities that a store, a transaction or a wrapper has,
// and for each wrapper those that it has.
type census struct {
	abilities map[string][]string // to the places that name the interface
	wrappers  map[string]map[string]bool
}

// planted is a file that takeCensus sees in pkg/storage and that is not there. It asks for an
// ability in each way that goes through a type parameter, and has one that nobody asks for.
const planted = `package storage

type (
	plantedDirect        interface{ PlantedDirect() }
	plantedForwarded     interface{ PlantedForwarded() }
	plantedOfType        interface{ PlantedOfType() }
	plantedUnasked       interface{ PlantedUnasked() }
	plantedReader[C any] struct{ engine Engine }
)

func (b *BadgerEngine) PlantedDirect()    {}
func (b *BadgerEngine) PlantedForwarded() {}
func (b *BadgerEngine) PlantedOfType()    {}
func (b *BadgerEngine) PlantedUnasked()   {}

func plantedDrop(n *Node) { n.ChunkEmbeddings = nil }

func plantedAsk[C any](engine Engine) bool           { _, ok := engine.(C); return ok }
func plantedForward[I ~string, C any](e Engine) bool { return plantedAsk[C](e) }
func (r plantedReader[C]) read() bool                { _, ok := r.engine.(C); return ok }

func plantedCalls(e Engine) bool {
	return plantedAsk[plantedDirect](e) || plantedForward[NodeID, plantedForwarded](e) || plantedReader[plantedOfType]{e}.read()
}
`

// loadModule loads the module once for all tests of the package.
var loadModule = sync.OnceValues(func() ([]*packages.Package, error) {
	plantedAt, err := filepath.Abs("../../pkg/storage/planted_for_the_guard.go")
	if err != nil {
		return nil, err
	}
	loaded, err := packages.Load(&packages.Config{
		Mode: packages.LoadAllSyntax, Dir: "../..", BuildFlags: []string{"-tags=noui,nolocalllm"},
		Env:     append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0"),
		Overlay: map[string][]byte{plantedAt: []byte(planted)},
	}, "./pkg/...", "./cmd/...")
	for _, p := range loaded {
		if len(p.Errors) != 0 {
			err = errors.Join(err, fmt.Errorf("%s does not build: %w", p.PkgPath, p.Errors[0]))
		}
	}
	return loaded, err
})

// takeCensus reads the type-checked packages of pkg and cmd, with the planted file.
func takeCensus(t *testing.T) census {
	t.Helper()
	loaded, err := loadModule()
	if err != nil {
		t.Fatal(err)
	}
	var engine *types.Interface
	for _, p := range loaded {
		if p.PkgPath == module+"pkg/storage" {
			engine = p.Types.Scope().Lookup("Engine").Type().Underlying().(*types.Interface)
		}
	}
	stores, wrappers := map[string]types.Type{}, map[string]types.Type{}
	var transactions []types.Type
	for _, p := range loaded {
		for _, name := range p.Types.Scope().Names() {
			object, ok := p.Types.Scope().Lookup(name).(*types.TypeName)
			if !ok || object.IsAlias() {
				continue
			}
			if p.Types.Name()+"."+name == "storage.BadgerTransaction" {
				transactions = append(transactions, types.NewPointer(object.Type()))
			}
			structure, ok := object.Type().Underlying().(*types.Struct)
			if !ok || !types.Implements(types.NewPointer(object.Type()), engine) {
				continue
			}
			full := p.Types.Name() + "." + name
			if slices.Contains(ownStores, full) {
				stores[full] = types.NewPointer(object.Type())
				continue
			}
			for field := range structure.Fields() {
				if types.Implements(field.Type(), engine) {
					wrappers[full] = types.NewPointer(object.Type())
				}
			}
		}
	}
	found := census{abilities: map[string][]string{}, wrappers: map[string]map[string]bool{}}
	for name := range wrappers {
		found.wrappers[name] = map[string]bool{}
	}
	// Each interface that some store, transaction or wrapper satisfies, named or written in place.
	having := slices.Concat(slices.Collect(maps.Values(stores)), slices.Collect(maps.Values(wrappers)), transactions)
	type ability struct {
		methods *types.Interface
		places  []string
	}
	named := map[string][]*ability{}
	for _, p := range loaded {
		add := func(kind types.Type, pos token.Pos) {
			if _, parameter := types.Unalias(kind).(*types.TypeParam); parameter {
				return // what it stands for is named where it is used
			}
			methods, ok := kind.Underlying().(*types.Interface)
			if !ok || methods.NumMethods() == 0 || !methods.IsMethodSet() || types.Implements(engine, methods) ||
				!slices.ContainsFunc(having, func(store types.Type) bool { return types.Implements(store, methods) }) {
				return
			}
			at := p.Fset.Position(pos)
			place := fmt.Sprintf("%s:%d", at.Filename[strings.LastIndex(at.Filename, "/nornicdb/")+1:], at.Line)
			name := abilityName(kind, methods)
			same := slices.IndexFunc(named[name], func(known *ability) bool { return types.Identical(known.methods, methods) })
			if same < 0 {
				same = len(named[name])
				named[name] = append(named[name], &ability{methods: methods})
			}
			named[name][same].places = append(named[name][same].places, place)
		}
		declared := map[ast.Expr]bool{} // the bodies of named interfaces, which are found by their names
		for _, file := range p.Syntax {
			ast.Inspect(file, func(node ast.Node) bool {
				if spec, ok := node.(*ast.TypeSpec); ok {
					declared[spec.Type] = true
				}
				return true
			})
		}
		for _, object := range p.TypesInfo.Defs {
			if name, ok := object.(*types.TypeName); ok && !name.IsAlias() {
				add(name.Type(), name.Pos())
			}
		}
		for expression, value := range p.TypesInfo.Types {
			if value.IsType() && !declared[expression] {
				add(value.Type, expression.Pos())
			}
		}
	}
	for name, abilities := range named {
		for _, one := range abilities {
			full := name
			if len(abilities) > 1 { // methods of one name and different signatures
				full += " " + types.TypeString(one.methods, func(p *types.Package) string { return p.Name() })
			}
			sort.Strings(one.places)
			found.abilities[full] = one.places
			for wrapper, store := range wrappers {
				found.wrappers[wrapper][full] = types.Implements(store, one.methods)
			}
		}
	}
	return found
}

// abilityName is the name of a declared interface, or the methods of one written in place.
func abilityName(asked types.Type, ability *types.Interface) string {
	if named, ok := asked.(*types.Named); ok {
		return named.Obj().Pkg().Name() + "." + named.Obj().Name()
	}
	names := make([]string, ability.NumMethods())
	for i := range names {
		names[i] = ability.Method(i).Name()
	}
	sort.Strings(names)
	return strings.Join(names, "+")
}

// differences lists every pair that the source and passed_on.go do not agree on.
func differences(found census) (list []string) {
	groupOf := map[string]string{}
	for group, names := range groups {
		for _, name := range names {
			if other, twice := groupOf[name]; twice {
				list = append(list, fmt.Sprintf("%s stands in two groups, %s and %s", name, other, group))
			}
			groupOf[name] = group
			if len(found.abilities[name]) == 0 {
				list = append(list, fmt.Sprintf("no store has %s any more, or no interface names it: take it out of the group %s", name, group))
			}
		}
	}
	for name, places := range found.abilities {
		if groupOf[name] == "" {
			var having []string
			for wrapper, has := range found.wrappers {
				if has[name] {
					having = append(having, wrapper)
				}
			}
			sort.Strings(having)
			list = append(list, fmt.Sprintf("%s, named at %s, is an ability of a store: put it into a group, and let each wrapper pass it on or refuse it. It is passed on now by: %s", name, places[0], strings.Join(having, " ")))
		}
	}
	for wrapper := range refused {
		if found.wrappers[wrapper] == nil {
			list = append(list, fmt.Sprintf("%s is no wrapper any more", wrapper))
		}
	}
	for wrapper, has := range found.wrappers {
		row, known := refused[wrapper]
		if !known {
			list = append(list, fmt.Sprintf("%s is a new wrapper around a store: say what it refuses, and why", wrapper))
			continue
		}
		for name, passed := range has {
			refusal, refuses := row[groupOf[name]]
			if refuses && refusal.reason == "" {
				list = append(list, fmt.Sprintf("%s refuses %s without a reason", wrapper, groupOf[name]))
			}
			if want := !refuses || slices.Contains(refusal.but, name); want != passed && groupOf[name] != "" {
				if passed {
					list = append(list, fmt.Sprintf("%s passes on %s, which passed_on.go lists as refused (%s)", wrapper, name, refusal.reason))
				} else {
					list = append(list, fmt.Sprintf("%s does not pass on %s, named at %s", wrapper, name, strings.Join(found.abilities[name], ", ")))
				}
			}
		}
	}
	sort.Strings(list)
	return list
}

func TestStoreAbilitiesArePassedOnOrRefused(t *testing.T) {
	found := takeCensus(t)
	for _, name := range []string{"storage.plantedDirect", "storage.plantedForwarded", "storage.plantedOfType", "storage.plantedUnasked"} {
		if len(found.abilities[name]) == 0 {
			t.Errorf("%s is not found", name)
		}
		delete(found.abilities, name)
		for _, has := range found.wrappers {
			delete(has, name)
		}
	}
	t.Logf("%d abilities, %d wrappers", len(found.abilities), len(found.wrappers))
	for _, difference := range differences(found) {
		t.Error(difference)
	}
	if t.Failed() {
		return
	}
	// The guard sees each kind of omission.
	for name, change := range map[string]func(){
		"a method taken away": func() { found.wrappers["multidb.sizeTrackingEngine"]["storage.NodeWithoutEmbeddingsReader"] = false },
		"a new wrapper":       func() { found.wrappers["storage.newWrapper"] = map[string]bool{} },
		"a new ability":       func() { found.abilities["storage.NewAbility"] = []string{"pkg/new.go:1"} },
	} {
		before := len(differences(found))
		change()
		if len(differences(found)) != before+1 {
			t.Errorf("%s is not noticed", name)
		}
	}
}
