package search

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// answerOf is what a search of service answers that has ranked rank's hits.
func answerOf(ctx context.Context, service *Service, opts *SearchOptions, rank func(ctx context.Context) *ranking) ([]SearchResult, error) {
	response, err := endSearch(ctx, opts, func(ctx context.Context, opts *SearchOptions) (*SearchResponse, error) {
		return &SearchResponse{ranked: rank(service.withCandidates(ctx, opts))}, nil
	})
	if err != nil {
		return nil, err
	}
	return response.Results, nil
}

// hitWrite is a write to one hit of a search over newHitReads, while it is asked or before
// it is asked again.
type hitWrite struct {
	filter       func(*SearchOptions)
	relationship bool // the hit is one
	write        func(ctx context.Context, store *hitReads, service *Service, id string) error
}

const excludedGroup = "9"

func hitWrites() map[string]hitWrite {
	node := func(change func(*storage.Node)) func(context.Context, *hitReads, *Service, string) error {
		return func(ctx context.Context, store *hitReads, service *Service, id string) error {
			node, err := store.NamespacedEngine.GetNode(ctx, storage.NodeID(id))
			if err != nil {
				return err
			}
			change(node)
			if err := store.NamespacedEngine.UpdateNode(ctx, storage.NodeUpdateRequest{After: node}); err != nil {
				return err
			}
			// The index is told, as by every write, and has not looked yet.
			service.ReserveNodeMutation(storage.NodeID(id))
			return nil
		}
	}
	regroup := node(func(node *storage.Node) { node.Properties["group"] = excludedGroup })
	filters := func(o *SearchOptions) { o.Filters = map[string][]string{"group": {"0", "1"}} }
	where := func(o *SearchOptions) {
		o.Where = func(_ context.Context, node *storage.Node) (bool, error) {
			return node.Properties["group"] != excludedGroup, nil
		}
	}
	relationshipWhere := func(o *SearchOptions) {
		o.RelationshipWhere = func(_ context.Context, edge *storage.Edge, _, _ *storage.Node) (bool, error) {
			return edge.Properties["group"] != excludedGroup, nil
		}
	}
	remove := func(ctx context.Context, store *hitReads, service *Service, id string) error {
		return store.NamespacedEngine.DeleteNode(ctx, storage.NodeID(id))
	}
	return map[string]hitWrite{
		"another value, filters": {filter: filters, write: regroup},
		"another value, where":   {filter: where, write: regroup},
		"another label":          {filter: func(o *SearchOptions) { o.Types = []string{"Article"} }, write: node(func(node *storage.Node) { node.Labels = []string{"Note"} })},
		"another title":          {filter: filters, write: node(func(node *storage.Node) { node.Properties["title"] = "another" })},
		"deleted":                {write: remove},
		"deleted, filters":       {filter: filters, write: remove},
		"relationship, where": {filter: relationshipWhere, relationship: true, write: func(ctx context.Context, store *hitReads, _ *Service, id string) error {
			edge, err := store.NamespacedEngine.GetEdge(ctx, storage.EdgeID(id))
			if err != nil {
				return err
			}
			edge.Properties["group"] = excludedGroup
			return store.NamespacedEngine.UpdateEdge(ctx, storage.EdgeUpdateRequest{After: edge})
		}},
		"relationship, deleted": {relationship: true, write: func(ctx context.Context, store *hitReads, _ *Service, id string) error {
			return store.NamespacedEngine.DeleteEdge(ctx, storage.EdgeID(id))
		}},
	}
}

// isHit reports whether the node or relationship id is there and admitted by every filter of
// hitWrites.
func isHit(ctx context.Context, store *hitReads, id string) bool {
	if id[0] == 'r' {
		edge, err := store.NamespacedEngine.GetEdge(ctx, storage.EdgeID(id))
		return err == nil && edge.Properties["group"] != excludedGroup
	}
	node, err := store.NamespacedEngine.GetNode(ctx, storage.NodeID(id))
	return err == nil && node.Properties["group"] != excludedGroup && node.Labels[0] == "Article"
}

func firstHit(ids []string, relationship bool) string {
	for _, id := range ids {
		if (id[0] == 'r') == relationship {
			return id
		}
	}
	return ""
}

// A search returns what is a hit when it reads it: every kind of search, for every kind of
// result, whenever a hit is written to, and whether the page has room for all or for one.
// What is gone or no longer admitted is not returned, no hit is returned with what the filter
// excludes, and the page is as full as the hits that are left allow.
func TestEverySearchReturnsWhatIsAHitStill(t *testing.T) {
	vector := []float32{1, 1}
	type asking func(ctx context.Context, service *Service, opts *SearchOptions, betweenChunks func()) (*SearchResponse, error)
	search := func(query string, embedding []float32) asking {
		return func(ctx context.Context, service *Service, opts *SearchOptions, _ func()) (*SearchResponse, error) {
			return service.Search(ctx, query, embedding, opts)
		}
	}
	chunks := func(ctx context.Context, service *Service, opts *SearchOptions, betweenChunks func()) (*SearchResponse, error) {
		return SearchTextChunks(ctx, "common things", opts, func(context.Context, string) ([]string, error) { return []string{"common", "things"}, nil },
			func(_ context.Context, text string) ([]float32, error) {
				if text == "things" && betweenChunks != nil {
					betweenChunks()
				}
				return vector, nil
			}, service.Search)
	}
	graph := func(o *SearchOptions) { o.Graph = true }
	relationships := func(o *SearchOptions) { o.Relationships = true }
	for kind, one := range map[string]struct {
		ask           asking
		change        func(*SearchOptions)
		chunks        bool // the question has several
		matches       bool // are looked for, in whole nodes
		nodes         bool // are found
		relationships bool
	}{
		"words":                   {ask: search("common", nil), nodes: true},
		"vector":                  {ask: search("", vector), nodes: true},
		"words and vector":        {ask: search("common", vector), nodes: true},
		"MMR":                     {ask: search("common", vector), nodes: true, change: func(o *SearchOptions) { o.MMREnabled, o.MMRLambda = true, 0.5 }},
		"reranked":                {ask: search("common", vector), nodes: true, change: func(o *SearchOptions) { o.RerankEnabled = true }},
		"matches":                 {ask: search("common", vector), matches: true, nodes: true, change: func(o *SearchOptions) { o.SkipMatches = false }},
		"chunks":                  {ask: chunks, chunks: true, nodes: true},
		"chunks, matches":         {ask: chunks, chunks: true, matches: true, nodes: true, change: func(o *SearchOptions) { o.SkipMatches = false }},
		"graph":                   {ask: search("common", vector), nodes: true, relationships: true, change: graph},
		"graph, reranked":         {ask: search("common", vector), matches: true, nodes: true, relationships: true, change: func(o *SearchOptions) { o.Graph, o.RerankEnabled, o.SkipMatches = true, true, false }},
		"graph in chunks":         {ask: chunks, chunks: true, nodes: true, relationships: true, change: graph},
		"relationships":           {ask: search("common", vector), relationships: true, change: relationships},
		"relationships in chunks": {ask: chunks, chunks: true, relationships: true, change: relationships},
	} {
		for changed, write := range hitWrites() {
			if write.relationship && !one.relationships || !write.relationship && !one.nodes {
				continue
			}
			for form, read := range map[string]HitNodeRead{"whole": HitNodeWhole, "properties": HitNodeProperties, "identity": HitNodeIdentity} {
				if read != HitNodeWhole && (!one.nodes || one.matches) {
					continue
				}
				options := func(limit int) *SearchOptions {
					return hitReadOptions(func(o *SearchOptions) {
						o.Limit, o.HitNodes, o.HitProperties = limit, read, []string{"title", "group"}
						if one.change != nil {
							one.change(o)
						}
						if write.filter != nil {
							write.filter(o)
						}
					})
				}
				ids := func(response *SearchResponse) (ids []string) {
					for _, result := range response.Results {
						ids = append(ids, result.ID)
					}
					return ids
				}
				// All the hits, and how often the store is read for them.
				store, service := newHitReads(t, false, 1)
				response, err := one.ask(t.Context(), service, options(10), nil)
				require.NoError(t, err)
				all := ids(response)
				require.Len(t, all, map[bool]int{true: hitReadNodes}[one.nodes]+map[bool]int{true: hitReadNodes - 1}[one.relationships], "%s: %v", kind, all)

				for _, limit := range []int{1, 10} {
					// ask asks while the write is made at the read nth, or where the other
					// arguments say. moments that come before anything is decided leave no
					// room for a hit of an earlier state.
					moments := map[string]func(t *testing.T) (response *SearchResponse, store *hitReads, before bool){}
					moment := func(run func(store *hitReads, service *Service, change func()) (*SearchResponse, bool, error)) func(t *testing.T) (*SearchResponse, *hitReads, bool) {
						return func(t *testing.T) (*SearchResponse, *hitReads, bool) {
							store, service := newHitReads(t, false, 1)
							var failed error
							response, before, err := run(store, service, func() {
								failed = write.write(t.Context(), store, service, firstHit(all, write.relationship))
							})
							require.NoError(t, errors.Join(err, failed))
							return response, store, before
						}
					}
					moments["before the question"] = moment(func(_ *hitReads, service *Service, change func()) (*SearchResponse, bool, error) {
						change()
						response, err := one.ask(t.Context(), service, options(limit), nil)
						return response, true, err
					})
					moments["before the same question"] = moment(func(_ *hitReads, service *Service, change func()) (*SearchResponse, bool, error) {
						if _, err := one.ask(t.Context(), service, options(limit), nil); err != nil {
							return nil, true, err
						}
						change()
						response, err := one.ask(t.Context(), service, options(limit), nil)
						return response, true, err
					})
					if one.chunks {
						moments["between two chunks"] = moment(func(_ *hitReads, service *Service, change func()) (*SearchResponse, bool, error) {
							response, err := one.ask(t.Context(), service, options(limit), change)
							return response, true, err
						})
					}
					store, service = newHitReads(t, false, 1)
					store.armed = true
					_, err := one.ask(t.Context(), service, options(limit), nil)
					require.NoError(t, err)
					store.armed = false
					for nth := 1; nth <= len(store.seen); nth++ {
						moments[fmt.Sprintf("before read %d of %v", nth, store.seen)] = moment(func(store *hitReads, service *Service, change func()) (*SearchResponse, bool, error) {
							store.armed, store.change, store.changeAt = true, change, nth
							defer func() { store.armed = false }()
							response, err := one.ask(t.Context(), service, options(limit), nil)
							return response, false, err
						})
					}
					for when, ask := range moments {
						t.Run(fmt.Sprintf("%s/%s/%s/%d/%s", kind, changed, form, limit, when), func(t *testing.T) {
							response, store, before := ask(t)
							found := ids(response)
							for index, result := range response.Results {
								require.Contains(t, all, result.ID)
								require.NotContains(t, found[:index], result.ID, "twice")
								if !isHit(t.Context(), store, result.ID) {
									require.False(t, before, "%s of %v is no hit any more", result.ID, found)
									require.True(t, result.Relationship != nil || read != HitNodeIdentity, "%s of %v is no hit any more", result.ID, found)
								}
								if result.Relationship != nil {
									require.NotEqual(t, excludedGroup, result.Relationship.Properties["group"])
								} else if read != HitNodeIdentity {
									require.NotEqual(t, excludedGroup, result.Properties["group"], "%s has what the filter excludes", result.ID)
									require.Equal(t, []string{"Article"}, result.Labels)
								}
							}
							left := 0
							for _, id := range all {
								if isHit(t.Context(), store, id) {
									left++
								}
							}
							require.GreaterOrEqual(t, len(found), min(limit, left), "the page is not full: %v of %v", found, all)
							require.LessOrEqual(t, len(found), limit)
							require.Equal(t, len(found), response.Returned)
						})
					}
				}
			}
		}
	}
}

// The later pages of a cursor hold what is a hit when they are pulled. A hit that the filter
// no longer admits makes room for the next; one that is gone ends the cursor.
func TestCursorPagesHoldWhatIsAHitStill(t *testing.T) {
	embed := func(context.Context, string) ([]float32, error) { return []float32{1, 1}, nil }
	for kind, change := range map[string]func(*SearchOptions){
		"nodes":         nil,
		"reranked":      func(o *SearchOptions) { o.RerankEnabled = true },
		"graph":         func(o *SearchOptions) { o.Graph = true },
		"relationships": func(o *SearchOptions) { o.Relationships = true },
	} {
		for changed, write := range hitWrites() {
			if kind == "relationships" && !write.relationship || write.relationship && (kind == "nodes" || kind == "reranked") {
				continue
			}
			for _, limit := range []int{1, 10} {
				t.Run(fmt.Sprintf("%s/%s/%d", kind, changed, limit), func(t *testing.T) {
					// pages pulls one hit after the other, and calls between after the first.
					pages := func(between func(store *hitReads, service *Service, first string)) (found []SearchResult, store *hitReads, err error) {
						store, service := newHitReads(t, false, 1)
						opts := hitReadOptions(func(o *SearchOptions) {
							o.Limit = limit
							if change != nil {
								change(o)
							}
							if write.filter != nil {
								write.filter(o)
							}
						})
						request := SearchContinuationRequest{Owner: "reader", N: 1}
						for range 20 {
							page, err := service.SearchTextContinuation(t.Context(), "common", opts, request, nil, embed, service.Search, ChunkedSearchErrorPolicy{})
							if err != nil {
								return found, store, err
							}
							found = append(found, page.Results...)
							if between != nil {
								between(store, service, page.Results[0].ID)
								between = nil
							}
							if !page.HasMore {
								break
							}
							request.QID = page.QID
						}
						return found, store, nil
					}
					complete, _, err := pages(nil)
					require.NoError(t, err)
					var all []string
					for _, result := range complete {
						all = append(all, result.ID)
					}
					// The hit that is written to is on a later page.
					moved := firstHit(all[1:], write.relationship)
					require.NotEmpty(t, moved, "%v", all)
					found, store, err := pages(func(store *hitReads, service *Service, first string) {
						require.Equal(t, all[0], first)
						require.NoError(t, write.write(t.Context(), store, service, moved))
					})
					if errors.Is(err, resultstream.ErrInvalidated) {
						require.Contains(t, []string{"deleted", "deleted, filters", "relationship, deleted"}, changed)
						return
					}
					require.NoError(t, err)
					var want, got []string
					for index, id := range all {
						if index == 0 || isHit(t.Context(), store, id) {
							want = append(want, id)
						}
					}
					for _, result := range found {
						got = append(got, result.ID)
						if result.Relationship == nil {
							require.NotEqual(t, excludedGroup, result.Properties["group"])
							require.Equal(t, []string{"Article"}, result.Labels)
						} else {
							require.NotEqual(t, excludedGroup, result.Relationship.Properties["group"])
						}
					}
					slices.Sort(want)
					slices.Sort(got)
					require.Equal(t, want, got)
				})
			}
		}
	}
}
