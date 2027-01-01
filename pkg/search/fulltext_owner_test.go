package search

import (
	"go/ast"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fulltextMentions says for each field of the state of the full-text copies, and for each
// function that decides over them, who mentions it, in whatever form, to read it or to write it.
// A new place has to be entered here, where it is seen. What a place does that is entered is for
// the tests of behavior.
var fulltextMentions = map[string]string{
	"Service.documentOwner":        "Service.ExpectFulltextDocuments Service.PrepareFulltextDocuments Service.ReadFulltextDocuments",
	"Service.fulltextDocuments":    "Service.closeResources Service.documentOwner Service.knownDocumentOwner",
	"Service.knownDocumentOwner":   "Service.ExpectFulltextDocuments Service.FulltextDocumentsReady Service.FulltextRetention Service.FulltextStateRevision",
	"copy.again":                   "Service.followFulltextCorpus owner.followLocked",
	"copy.corpus":                  "Service.followOnce Service.readFulltextCorpus",
	"copy.following":               "Service.followFulltextCorpus owner.followLocked owner.observe",
	"copy.generation":              "Service.PrepareFulltextDocuments Service.followOnce Service.prepareFulltextCorpus Service.readFulltextCorpus Service.serveRecordedCorpus owner.dropUnprepared owner.followLocked",
	"copy.history":                 "Service.followOnce Service.passed Service.readFulltextCorpus Service.serveRecordedCorpus",
	"copy.lease":                   "Service.followOnce Service.readFulltextCorpus Service.serveRecordedCorpus owner.leaveEmpty owner.projectionOf owner.take",
	"copy.preparing":               "Service.FulltextDocumentsReady Service.prepareFulltextCorpus Service.readFulltextCorpus copy.cancelPreparation owner.dropUnprepared owner.followLocked owner.observe registration.populatingLocked",
	"copy.record":                  "Service.readFulltextCorpus copy.behindLocked owner.detachLocked",
	"copy.registration":            "Service.passed Service.prepareFulltextCorpus Service.readFulltextCorpus owner.accountDocuments owner.dropUnprepared owner.forget owner.holdsLocked owner.leaveEmpty owner.projectionOf",
	"copy.stopFollowing":           "Service.followFulltextCorpus owner.detachLocked",
	"copy.view":                    "Service.ReadFulltextDocuments Service.followOnce Service.passed Service.readFulltextCorpus Service.serveRecordedCorpus owner.leaveEmpty owner.readPolicyView",
	"memory.Admission":             "Service.PrepareFulltextDocuments",
	"memory.Budget":                "owner.accountDocuments",
	"memory.Close":                 "Service.closeResources",
	"memory.Look":                  "owner.hold",
	"memory.MakeRoom":              "owner.makeRoom",
	"memory.RegisterRetainedCache": "Service.documentOwner",
	"owner.cache":                  "Service.PrepareFulltextDocuments Service.closeResources Service.documentOwner owner.accountDocuments owner.hold owner.makeRoom",
	"owner.capPolicyViewsLocked":   "owner.hold owner.projectionOf",
	"owner.changes":                "Service.ExpectFulltextDocuments Service.FulltextDocumentsReady Service.FulltextRetention Service.FulltextStateRevision Service.PrepareFulltextDocuments Service.ReadFulltextDocuments Service.followFulltextCorpus Service.followOnce Service.passed Service.prepareFulltextCorpus Service.readFulltextCorpus Service.serveRecordedCorpus owner.accountDocuments owner.dropUnprepared owner.followSoon owner.forget owner.givenUp owner.hold owner.leaveEmpty owner.makeRoom owner.observe owner.observeReset owner.projectionOf owner.readPolicyView owner.register owner.release owner.reportTransitions owner.retireDocuments",
	"owner.closed":                 "Service.documentOwner owner.accountDocuments",
	"owner.detachLocked":           "Service.ReadFulltextDocuments owner.dropUnprepared owner.endLocked owner.leaveEmpty owner.release",
	"owner.endLocked":              "owner.capPolicyViewsLocked owner.forget owner.leaveEmpty owner.registerLocked owner.release owner.retireDocuments owner.standsLocked",
	"owner.events":                 "Service.ReadFulltextDocuments Service.readFulltextCorpus owner.observe owner.observeReset",
	"owner.follow":                 "Service.documentOwner owner.followLocked",
	"owner.lastUsedLocked":         "owner.release",
	"owner.makeRoom":               "Service.ReadFulltextDocuments Service.readRecordedFulltextDocuments owner.readOriginal owner.readPolicyView",
	"owner.namespaceReset":         "Service.ReadFulltextDocuments Service.followOnce Service.serveRecordedCorpus owner.observeReset",
	"owner.registrations":          "Service.FulltextDocumentsReady Service.FulltextRetention newFulltextDocumentOwner owner.capPolicyViewsLocked owner.endLocked owner.endUndeclaredLocked owner.lastUsedLocked owner.observe owner.observeReset owner.registerLocked owner.release owner.retireDocuments owner.standsLocked",
	"owner.release":                "Service.documentOwner",
	"owner.reportTransition":       "Service.documentOwner owner.reportTransitions",
	"owner.reporting":              "owner.queueTransition owner.reportTransitions",
	"owner.sizes":                  "newFulltextDocumentOwner owner.endUndeclaredLocked owner.makeRoom owner.registerLocked owner.retireDocuments",
	"owner.stateRevision":          "Service.FulltextStateRevision owner.settleLocked",
	"owner.subscribed":             "Service.PrepareFulltextDocuments Service.ReadFulltextDocuments Service.readRecordedFulltextDocuments owner.subscribe",
	"owner.subscriptionOnce":       "owner.subscribe",
	"owner.transitions":            "owner.queueTransition owner.reportTransitions",
	"registration.bytes":           "owner.release registration.sizedLocked",
	"registration.cost":            "registration.madeLocked registration.mayGoLocked",
	"registration.declaration":     "owner.registerLocked owner.standsLocked registration.of",
	"registration.declared":        "owner.registerLocked owner.standsLocked",
	"registration.definition":      "owner.registerLocked registration.of",
	"registration.expected":        "owner.expectLocked registration.populatingLocked",
	"registration.labels":          "owner.registerLocked registration.of",
	"registration.mayGoLocked":     "owner.release",
	"registration.name":            "Service.passed owner.endLocked owner.registerLocked owner.standsLocked owner.tellLocked",
	"registration.policy":          "owner.accountDocuments owner.capPolicyViewsLocked owner.hold owner.lastUsedLocked owner.leaveEmpty owner.projectionOf owner.registerLocked owner.release registration.sizedLocked",
	"registration.populating":      "owner.settleLocked",
	"registration.projection":      "Service.FulltextDocumentsReady owner.capPolicyViewsLocked owner.detachLocked owner.holdsLocked owner.lastUsedLocked owner.observe owner.observeReset owner.projectionOf owner.release registration.mayGoLocked registration.populatingLocked",
	"registration.relationships":   "owner.registerLocked registration.of",
	"registration.reported":        "owner.tellLocked",
	"registration.served":          "Service.ExpectFulltextDocuments Service.readFulltextCorpus registration.populatingLocked",
	"registration.size":            "owner.registerLocked registration.sizedLocked",
	"registration.status":          "Service.FulltextRetention owner.givenUp owner.tellLocked",
	"registration.usedAt":          "owner.capPolicyViewsLocked owner.lastUsedLocked registration.mayGoLocked registration.usedLocked",
	"registration.users":           "owner.capPolicyViewsLocked owner.hold owner.lastUsedLocked owner.leaveEmpty owner.release registration.mayGoLocked",
	"scope.present":                "owner.makeRoom owner.registerLocked owner.take",
	"size.bytes":                   "owner.makeRoom registration.sizedLocked",
	"size.declared":                "owner.endUndeclaredLocked owner.registerLocked",
}

// fulltextState is what the state consists of.
var fulltextState = map[string]string{"fulltextDocumentOwner": "owner", "fulltextRegistration": "registration", "fulltextDocumentProjection": "copy", "fulltextSize": "size"}

func TestFulltextCopiesHaveOneOwner(t *testing.T) {
	imp, self := listServingPkgs(t)
	files, err := parseServingFiles(imp.fset, self)
	require.NoError(t, err)
	search := checkServingPkg(t, imp, self.ImportPath, files, imp.from(self))
	watched, state := map[types.Object]string{}, map[types.Type]bool{}
	member := func(of types.Type, name string) types.Object {
		object, _, _ := types.LookupFieldOrMethod(of, true, search.pkg, name)
		return object
	}
	for name, short := range fulltextState {
		of := search.pkg.Scope().Lookup(name).Type()
		state[of] = true
		for field := range of.Underlying().(*types.Struct).Fields() {
			watched[field] = short + "." + field.Name()
		}
		for mentioned := range fulltextMentions {
			if method, is := strings.CutPrefix(mentioned, short+"."); is && member(of, method) != nil {
				watched[member(of, method)] = mentioned
			}
		}
	}
	scope, service, memory := search.pkg.Scope().Lookup("FulltextDocumentScope").Type(), search.pkg.Scope().Lookup("Service").Type(), imp.loaded["github.com/orneryd/nornicdb/pkg/memory"]
	for _, name := range []string{"fulltextDocuments", "documentOwner", "knownDocumentOwner"} {
		watched[member(service, name)] = "Service." + name
	}
	watched[member(scope, "present")] = "scope.present"
	watched[memory.Scope().Lookup("RegisterRetainedCache")] = "memory.RegisterRetainedCache"
	for method := range types.NewMethodSet(types.NewPointer(memory.Scope().Lookup("RetainedCache").Type())).Methods() {
		watched[method.Obj()] = "memory." + method.Obj().Name()
	}
	found := map[string][]string{}
	for _, file := range files {
		for _, declaration := range file.Decls {
			place := "(declaration)"
			if function, is := declaration.(*ast.FuncDecl); is {
				place = function.Name.Name
				if function.Recv != nil {
					of := strings.TrimPrefix(types.ExprString(function.Recv.List[0].Type), "*")
					if short := fulltextState[of]; short != "" {
						of = short
					}
					place = of + "." + place
				}
			}
			ast.Inspect(declaration, func(node ast.Node) bool {
				if name, is := node.(*ast.Ident); is {
					if mentioned := watched[search.info.Uses[name]]; mentioned != "" && !slices.Contains(found[mentioned], place) {
						found[mentioned] = append(found[mentioned], place)
					}
				}
				// Who copies or replaces a whole value mentions no field of it.
				if value, is := node.(ast.Expr); is && search.info.Types[value].IsValue() && state[search.info.Types[value].Type] {
					_, made := value.(*ast.CompositeLit)
					assert.True(t, made, "%s uses a whole %s: %s", place, search.info.Types[value].Type, types.ExprString(value))
				}
				return true
			})
		}
	}
	got := map[string]string{}
	for mentioned, places := range found {
		slices.Sort(places)
		got[mentioned] = strings.Join(places, " ")
	}
	assert.Equal(t, fulltextMentions, got)
	// Files for other systems are not checked by type here: none of them names the state.
	for _, name := range self.IgnoredGoFiles {
		text, err := os.ReadFile(filepath.Join(self.Dir, name))
		require.NoError(t, err)
		assert.NotRegexp(t, "fulltext(DocumentOwner|Registration|DocumentProjection|Size|Documents)\\b|[dD]ocumentOwner", string(text), name)
	}
}
