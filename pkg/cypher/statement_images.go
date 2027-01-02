package cypher

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"sync"
	"weak"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// A node or relationship is one entity, however many values of a statement hold it:
// two names, several rows, a list, a map, a path or the row around a CALL. Each read
// makes an image of its own, and a write stores a whole one. So the images have to
// have the same state, or a write takes back what another one has stored, and a value
// still shows what the statement has changed (N152-1111, N152-1039).
//
// statementImages is the one owner of that, for a statement that writes and all texts
// it runs. It has two sides:
//
//   - What makes a value of an image gives it to hold: the exits of MATCH, MERGE and
//     CREATE, YIELD, and the functions that read the graph. A row gets the image that
//     the statement already holds, if that has all that its own has (storage.HasAllOf);
//     one within a list, a map or a path stays, and is kept in step.
//   - What changes an image calls changed: the write lock that replaces it with a later
//     commit, each assignment, and the update that has stored it. Every other image of
//     the entity gets that state, in place. From then on they share one map of
//     properties, and a write changes that map: each image is looked at once after it
//     was held, not again for every write. So whoever hands the map out as a value of
//     its own, properties(n), copies it (cypherfn.EntityProperties).
//
// Values that were computed from an image before, n.x AS old, are no images and stay. So do
// images from another point in time (storage.IsHistoric), which are not held.
// A statement that only reads has no owner and changes nothing.
type statementImages struct {
	mu    sync.Mutex
	nodes imagesByID[storage.NodeID, storage.Node]
	edges imagesByID[storage.EdgeID, storage.Edge]
	// lists are those that were looked through, and containers the map, path or typed
	// list that a row held last under a name.
	lists      map[listUse]bool
	sweep      int
	containers map[containerUse]lookedThrough
	// calls are the procedures that run for rows now.
	calls []*callRows
}

// A containerUse is a name of a row and what its value was looked through for.
type containerUse struct {
	name  string
	scope *storage.MutationReadScope
}

// A listUse is a list under a name. It does not keep the list alive.
type listUse struct {
	containerUse
	first  weak.Pointer[interface{}]
	length int
}

type lookedThrough struct {
	value interface{}
	// known: every image in it has a hand-out that is known of, or is no peer's.
	known bool
}

// lookThrough calls look for a list, a map or a path that a row holds under a name. One
// that many rows share is looked through once, not again for each of them. What a row
// carries of the parameters holds no node: a client cannot send one, and one that a
// statement hands to a text of its own is held where it came from.
func (images *statementImages) lookThrough(name string, scope *storage.MutationReadScope, value interface{}, look func() (known bool)) (known bool) {
	switch value.(type) {
	case nil, string, bool, int64, int, float64:
		return true
	}
	if strings.HasPrefix(name, "$") {
		return true
	}
	if images == nil {
		return look()
	}
	use := containerUse{name, scope}
	list, isList := value.([]interface{})
	if isList && len(list) == 0 {
		return true
	}
	images.mu.Lock()
	var shared listUse
	found := false
	if isList {
		shared = listUse{use, weak.Make(&list[0]), len(list)}
		known, found = images.lists[shared]
	} else if last, held := images.containers[use]; held && sameContainer(last.value, value) {
		known, found = last.known, true
	}
	images.mu.Unlock()
	if found {
		return known
	}
	known = look()
	images.mu.Lock()
	defer images.mu.Unlock()
	if !isList {
		if images.containers == nil {
			images.containers = make(map[containerUse]lookedThrough)
		}
		images.containers[use] = lookedThrough{value, known}
		return known
	}
	if len(images.lists) >= max(images.sweep, imagesBeforeSweep) {
		for use := range images.lists {
			if use.first.Value() == nil {
				delete(images.lists, use)
			}
		}
		images.sweep = 2 * len(images.lists)
	}
	if images.lists == nil {
		images.lists = make(map[listUse]bool)
	}
	images.lists[shared] = known
	return known
}

// sameContainer reports whether two values are one map or one list, not only equal.
func sameContainer(one, other interface{}) bool {
	left, right := reflect.ValueOf(one), reflect.ValueOf(other)
	if left.Kind() == reflect.Map && right.Kind() == reflect.Map {
		return left.Pointer() == right.Pointer()
	}
	return left.Kind() == reflect.Slice && right.Kind() == reflect.Slice && left.Type() == right.Type() &&
		left.Len() == right.Len() && left.Pointer() == right.Pointer()
}

// imagesByID are the images of all entities of a kind. It keeps none of them alive: a
// row that streams by takes its images with it.
type imagesByID[ID comparable, T any] struct {
	of map[ID]imagesOfOne[T]
	// sweep is the size at which the entities are looked through for those that nothing
	// holds any more.
	sweep int
}

type imagesOfOne[T any] struct {
	// first is what a row gets, and by whoever gave it.
	first weak.Pointer[T]
	by    *imageHolder
	// more are the images that rows could not share.
	more map[weak.Pointer[T]]struct{}
	// body is what those that are in step share, and fresh are the others.
	body  imageBody
	fresh []weak.Pointer[T]
}

// imageBody is what the images of an entity share when they are in step: all that a
// write changes but the time.
type imageBody struct {
	properties map[string]interface{}
	labels     []string
	named      map[string][]float32
	chunks     [][]float32
	embedded   map[string]interface{}
}

func nodeBody(node *storage.Node) imageBody {
	return imageBody{node.Properties, node.Labels, node.NamedEmbeddings, node.ChunkEmbeddings, node.EmbedMeta}
}

func edgeBody(edge *storage.Edge) imageBody { return imageBody{properties: edge.Properties} }

// is reports whether both are one body, not only equal.
func (body imageBody) is(other imageBody) bool {
	one := func(some, others interface{}) bool {
		return reflect.ValueOf(some).Pointer() == reflect.ValueOf(others).Pointer()
	}
	return body.properties != nil && one(body.properties, other.properties) &&
		len(body.labels) == len(other.labels) && one(body.labels, other.labels) && one(body.named, other.named) &&
		len(body.chunks) == len(other.chunks) && one(body.chunks, other.chunks) && one(body.embedded, other.embedded)
}

// An imageHolder is one run of a clause that gives images to rows.
type imageHolder struct{ _ byte }

const (
	imagesBeforeSweep      = 4096
	imagesOfOneBeforeSweep = 64
)

// hold makes image one of those of id. With share it returns the one that a row is to
// hold in its place, if covers says that it can; again tells that another holder had
// given that one.
func (held *imagesByID[ID, T]) hold(id ID, image *T, by *imageHolder, share bool, covers func(first, image *T) bool) (kept *T, again bool) {
	one, known := held.of[id]
	first := one.first.Value()
	switch {
	case first == image:
		return image, false
	case first == nil:
		one.first, one.by = weak.Make(image), by
	case covers(first, image):
		if share {
			return first, one.by != by
		}
		one.add(weak.Make(image))
	case covers(image, first):
		one.add(one.first)
		one.first, one.by = weak.Make(image), by
	default:
		one.add(weak.Make(image))
	}
	if !known && len(held.of) >= max(held.sweep, imagesBeforeSweep) {
		for id, one := range held.of {
			if one.first.Value() == nil && one.forgotten() {
				delete(held.of, id)
			}
		}
		held.sweep = 2 * len(held.of)
	}
	if held.of == nil {
		held.of = make(map[ID]imagesOfOne[T])
	}
	held.of[id] = one
	return image, false
}

func (one *imagesOfOne[T]) add(image weak.Pointer[T]) {
	if one.more == nil {
		one.more = make(map[weak.Pointer[T]]struct{}, 1)
	}
	if _, held := one.more[image]; held {
		return // It is in step, or fresh already.
	}
	if room := cap(one.fresh); len(one.fresh) == room && room >= imagesOfOneBeforeSweep && 2*room >= len(one.more) {
		// Many rows can each have a cut image of one entity, which goes with its row.
		one.forgotten()
		one.fresh = slices.DeleteFunc(one.fresh, func(image weak.Pointer[T]) bool { return image.Value() == nil })
		if 2*len(one.fresh) > room {
			one.fresh = slices.Grow(one.fresh, room)
		}
	}
	one.more[image] = struct{}{}
	one.fresh = append(one.fresh, image)
}

// forgotten takes out the images that nothing holds any more, and reports whether none
// is left.
func (one *imagesOfOne[T]) forgotten() bool {
	for image := range one.more {
		if image.Value() == nil {
			delete(one.more, image)
		}
	}
	if len(one.more) == 0 {
		one.fresh = nil
	}
	return len(one.more) == 0
}

// changed calls take for every other image of the entity that does not share the body of
// current, and for the one that rows get, which has to have its time as well.
func (held *imagesByID[ID, T]) changed(id ID, current *T, body imageBody, take func(image, current *T)) {
	one, known := held.of[id]
	if !known {
		return
	}
	step := func(image *T) {
		if image != nil && image != current {
			countLookedThrough(1)
			take(image, current)
		}
	}
	first := one.first.Value()
	step(first)
	if len(one.more) == 0 {
		return
	}
	if one.body.is(body) {
		for _, other := range one.fresh {
			step(other.Value())
		}
	} else {
		for other := range one.more {
			if image := other.Value(); image == nil {
				delete(one.more, other)
			} else {
				step(image)
			}
		}
	}
	one.body, one.fresh = body, nil
	held.of[id] = one
}

// statementImagesOf is the owner of the statement that ctx runs in, or nil.
func statementImagesOf(ctx context.Context) *statementImages {
	if state, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources); state != nil {
		return state.images
	}
	return nil
}

func (images *statementImages) holdNode(node *storage.Node, by *imageHolder, share bool) (*storage.Node, bool) {
	if images == nil || node == nil || node.IsVirtual() || node.IsHistoric() {
		return node, false
	}
	images.mu.Lock()
	defer images.mu.Unlock()
	return images.nodes.hold(node.ID, node, by, share, func(first, image *storage.Node) bool {
		return sameImageDatabase(first.RuntimeMetadata().Database, image.RuntimeMetadata().Database) && !image.UpdatedAt.After(first.UpdatedAt) && first.HasAllOf(image)
	})
}

func (images *statementImages) holdEdge(edge *storage.Edge, by *imageHolder, share bool) (*storage.Edge, bool) {
	if images == nil || edge == nil || edge.IsVirtual() || edge.IsHistoric() {
		return edge, false
	}
	images.mu.Lock()
	defer images.mu.Unlock()
	return images.edges.hold(edge.ID, edge, by, share, func(first, image *storage.Edge) bool {
		return sameImageDatabase(first.Database, image.Database) && !image.UpdatedAt.After(first.UpdatedAt) && first.HasAllOf(image)
	})
}

// sameImageDatabase reports whether two images can be of one entity. An image that the
// statement has made can lack the name of its database.
func sameImageDatabase(one, other string) bool { return one == other || one == "" || other == "" }

// changedNode gives every other image of the node the state of node.
func (images *statementImages) changedNode(node *storage.Node) {
	if images == nil || node == nil {
		return
	}
	images.mu.Lock()
	defer images.mu.Unlock()
	images.nodes.changed(node.ID, node, nodeBody(node), func(image, current *storage.Node) {
		if sameImageDatabase(image.RuntimeMetadata().Database, current.RuntimeMetadata().Database) {
			image.TakeImage(current)
		}
	})
}

// changedEdge does so for a relationship.
func (images *statementImages) changedEdge(edge *storage.Edge) {
	if images == nil || edge == nil {
		return
	}
	images.mu.Lock()
	defer images.mu.Unlock()
	images.edges.changed(edge.ID, edge, edgeBody(edge), func(image, current *storage.Edge) {
		if sameImageDatabase(image.Database, current.Database) {
			image.TakeImage(current)
		}
	})
}

// forget lets go of entities that the statement has deleted: what it makes under the
// same ID is another one.
func (images *statementImages) forget(store storage.Engine, nodes []storage.NodeID, edges map[storage.EdgeID]struct{}) {
	if images == nil {
		return
	}
	local := func(kind, id string) string {
		return storage.EntityIdentityFromKey(statementEntityIdentity(store, kind, id)).LocalID
	}
	images.mu.Lock()
	defer images.mu.Unlock()
	if len(images.nodes.of) != 0 {
		for _, id := range nodes {
			delete(images.nodes.of, storage.NodeID(local("4", string(id))))
		}
	}
	if len(images.edges.of) != 0 {
		for id := range edges {
			delete(images.edges.of, storage.EdgeID(local("5", string(id))))
		}
	}
}

// holdValue is value as a row holds it: an entity as the image that the statement
// already holds. Those within a list, a map or a path are held, too.
func holdValue(ctx context.Context, store storage.Engine, value interface{}) interface{} {
	images := statementImagesOf(ctx)
	if images == nil || value == nil {
		return value
	}
	recorder, _ := store.(storage.MutationSourceRecorder)
	hold := func(node *storage.Node, edge *storage.Edge) {
		if recorder != nil {
			recorder.HoldMutationRead(node, edge)
		}
	}
	// Rows of several statements or clauses hold it from now on, so none of them takes
	// back what was read of it.
	keep := func(node *storage.Node, edge *storage.Edge) {
		if read := storage.MutationReadOf(node, edge); recorder != nil && read != nil {
			recorder.KeepMutationRead(read)
		}
	}
	switch entity := value.(type) {
	case *storage.Node:
		hold(entity, nil)
		if kept, _ := images.holdNode(entity, nil, recorder != nil); kept != entity {
			keep(kept, nil)
			return kept
		}
	case *storage.Edge:
		hold(nil, entity)
		if kept, _ := images.holdEdge(entity, nil, recorder != nil); kept != entity {
			keep(nil, kept)
			return kept
		}
	default:
		eachHeldImage(value, func(node *storage.Node, edge *storage.Edge) {
			hold(node, edge)
			images.holdNode(node, nil, false)
			images.holdEdge(edge, nil, false)
		})
	}
	return value
}

// holdRowEntities does so for the nodes, relationships and paths that rows hold under a
// name, or for all values of names.
func (e *StorageExecutor) holdRowEntities(ctx context.Context, rows []pipelineRow, names ...string) {
	if statementImagesOf(ctx) == nil {
		return
	}
	store := e.getStorage(ctx)
	for _, row := range rows {
		for _, name := range names {
			if value, bound := row[name]; bound {
				row[name] = holdValue(ctx, store, value)
			}
		}
		if len(names) != 0 {
			continue
		}
		for name, value := range row {
			switch value.(type) {
			case *storage.Node, *storage.Edge:
				row[name] = holdValue(ctx, store, value)
			default:
				if _, path := pipelineRowPathValue(value); path {
					holdValue(ctx, store, value)
				}
			}
		}
	}
}

// callRows keeps what each row shows after a procedure that writes. The procedure runs
// for all rows before the next clause, while Neo4j passes each row on at once: a row
// shows an entity as its own call has left it, under a name as well as in a list, a map
// or a path. Before the call of a later row changes the entity (changing), the rows
// before get a copy of what they have. It is held, too, so the next change that the
// statement makes reaches it.
//
// A list or a map that rows of several calls share shows the entity as the last call has
// left it: one of its own for each row would take the square of the rows.
type callRows struct {
	images *statementImages
	// holding are the values of the rows before that hold an entity, and known the lists,
	// maps and paths among them.
	holding map[entityKey][]*heldValue
	known   map[containerKey]*heldValue
	copies  []interface{}
	number  int
}

type entityKey struct {
	kind byte
	id   string
}

// A containerKey tells two lists or maps apart. The heldValue keeps the first one alive.
type containerKey struct {
	at     uintptr
	length int
}

func containerKeyOf(value interface{}) (key containerKey, is bool) {
	switch value.(type) {
	case nil, string, bool, int64, int, float64, *storage.Node, *storage.Edge:
		return containerKey{}, false
	}
	switch of := reflect.ValueOf(value); of.Kind() {
	case reflect.Map:
		return containerKey{of.Pointer(), -1}, true
	case reflect.Slice:
		return containerKey{of.Pointer(), of.Len()}, of.Len() != 0
	}
	return containerKey{}, false
}

// A heldValue is one value of rows before, and where they hold it. When an entity in it
// changes for the first time, the rows get a list, map or path of their own, made anew
// once, and slots are where that one holds each entity.
type heldValue struct {
	first  interface{}
	places []rowPlace
	call   int
	slots  map[entityKey][]imageSlot
}

// An imageSlot is one place of a list, a map or a path that holds an image.
type imageSlot struct {
	image interface{}
	set   func(image interface{})
}

type rowPlace struct {
	row  pipelineRow
	name string
}

// callRowsFor is nil when nothing can differ: one row, or a procedure that only reads.
func (e *StorageExecutor) callRowsFor(ctx context.Context, rows []pipelineRow, writes bool) *callRows {
	images := statementImagesOf(ctx)
	if len(rows) < 2 || !writes || images == nil {
		return nil
	}
	calls := &callRows{images: images, holding: make(map[entityKey][]*heldValue), known: make(map[containerKey]*heldValue)}
	images.mu.Lock()
	defer images.mu.Unlock()
	images.calls = append(images.calls, calls)
	return calls
}

// call begins the call for row. What it shares with the rows before stays shared.
func (calls *callRows) call(row pipelineRow) {
	if calls == nil {
		return
	}
	calls.images.mu.Lock()
	defer calls.images.mu.Unlock()
	calls.number++
	for _, value := range row {
		if key, is := containerKeyOf(value); is {
			if held := calls.known[key]; held != nil {
				held.places = nil
			}
		}
	}
}

// made takes the rows that the call has made.
func (calls *callRows) made(rows ...pipelineRow) {
	if calls == nil {
		return
	}
	calls.images.mu.Lock()
	defer calls.images.mu.Unlock()
	for _, row := range rows {
		for name, value := range row {
			if strings.HasPrefix(name, "$") {
				continue
			}
			key, container := containerKeyOf(value)
			if container {
				if held := calls.known[key]; held != nil {
					if held.call == calls.number {
						held.places = append(held.places, rowPlace{row, name})
					}
					continue
				}
			}
			held := &heldValue{first: value, places: []rowPlace{{row, name}}, call: calls.number}
			if container {
				calls.known[key] = held
			}
			eachHeldImage(value, func(node *storage.Node, edge *storage.Edge) {
				key, is := keyOfImage(node, edge)
				if of := calls.holding[key]; is && (len(of) == 0 || of[len(of)-1] != held) {
					calls.holding[key] = append(of, held)
				}
			})
		}
	}
}

func keyOfImage(node *storage.Node, edge *storage.Edge) (key entityKey, is bool) {
	switch {
	case node != nil && !node.IsVirtual():
		return entityKey{'n', string(node.ID)}, true
	case edge != nil && !edge.IsVirtual():
		return entityKey{'e', string(edge.ID)}, true
	}
	return entityKey{}, false
}

// changing gives the rows before a copy of the entity that is about to change.
func (calls *callRows) changing(key entityKey) {
	of := calls.holding[key]
	if len(of) == 0 {
		return
	}
	delete(calls.holding, key)
	copies := make(map[interface{}]interface{}, 1)
	copyOf := func(image interface{}) interface{} {
		countLookedThrough(1)
		kept, found := copies[image]
		if !found {
			if node, edge := entityOf(image); node != nil {
				state := *node
				state.Properties = cloneStringAnyMap(node.Properties)
				kept = &state
			} else {
				state := *edge
				state.Properties = cloneStringAnyMap(edge.Properties)
				kept = &state
			}
			copies[image] = kept
			calls.copies = append(calls.copies, kept)
		}
		return kept
	}
	for _, held := range of {
		if len(held.places) == 0 {
			continue
		}
		if held.slots == nil {
			held.slots = make(map[entityKey][]imageSlot, 1)
			set := func(value interface{}) {
				for _, place := range held.places {
					place.row[place.name] = value
				}
			}
			set(held.ownValue(held.first, set))
		}
		for _, slot := range held.slots[key] {
			slot.set(copyOf(slot.image))
		}
		delete(held.slots, key)
	}
}

// end holds the copies: what the statement changes from now on they show, too.
func (calls *callRows) end() {
	if calls == nil {
		return
	}
	images := calls.images
	images.mu.Lock()
	images.calls = slices.DeleteFunc(images.calls, func(other *callRows) bool { return other == calls })
	images.mu.Unlock()
	for _, state := range calls.copies {
		node, edge := entityOf(state)
		images.holdNode(node, nil, false)
		images.holdEdge(edge, nil, false)
	}
}

// changingNode is told of a node that the statement is about to change.
func (images *statementImages) changingNode(node *storage.Node) {
	if key, is := keyOfImage(node, nil); images != nil && is {
		images.changing(key)
	}
}

// changingEdge is told of such a relationship.
func (images *statementImages) changingEdge(edge *storage.Edge) {
	if key, is := keyOfImage(nil, edge); images != nil && is {
		images.changing(key)
	}
}

func (images *statementImages) changing(key entityKey) {
	images.mu.Lock()
	defer images.mu.Unlock()
	for _, calls := range images.calls {
		calls.changing(key)
	}
}

// ownValue is value with every list, map and path in it made anew, and notes where that
// one holds each image; set puts another value in the place of this one. It finds what
// eachHeldImage visits.
func (held *heldValue) ownValue(value interface{}, set func(value interface{})) interface{} {
	switch of := value.(type) {
	case nil, string, bool, int64, int, float64:
		return value
	case *storage.Node, *storage.Edge:
		if key, is := keyOfImage(entityOf(value)); is {
			held.slots[key] = append(held.slots[key], imageSlot{value, set})
		}
		return value
	case PathResult:
		return held.ownPath(of)
	case *PathResult:
		if of == nil {
			return value
		}
		path := held.ownPath(*of)
		return &path
	case []interface{}:
		countLookedThrough(int64(len(of)))
		items := make([]interface{}, len(of))
		for index, item := range of {
			items[index] = held.ownValue(item, func(value interface{}) { items[index] = value })
		}
		return items
	case map[string]interface{}:
		countLookedThrough(int64(len(of)))
		entries := make(map[string]interface{}, len(of))
		for name, entry := range of {
			entries[name] = held.ownValue(entry, func(value interface{}) { entries[name] = value })
		}
		return entries
	}
	if list := reflect.ValueOf(value); list.Kind() == reflect.Slice && pipelineListElementMayHoldEntity(value) {
		countLookedThrough(int64(list.Len()))
		items := reflect.MakeSlice(list.Type(), list.Len(), list.Len())
		for index := range list.Len() {
			put := func(value interface{}) { items.Index(index).Set(reflect.ValueOf(value)) }
			if item := held.ownValue(list.Index(index).Interface(), put); item != nil {
				put(item)
			}
		}
		return items.Interface()
	}
	return value
}

func (held *heldValue) ownPath(path PathResult) PathResult {
	countLookedThrough(int64(len(path.Nodes) + len(path.Relationships)))
	path.Nodes, path.Relationships = slices.Clone(path.Nodes), slices.Clone(path.Relationships)
	for index, node := range path.Nodes {
		held.ownValue(node, func(value interface{}) { path.Nodes[index] = value.(*storage.Node) })
	}
	for index, edge := range path.Relationships {
		held.ownValue(edge, func(value interface{}) { path.Relationships[index] = value.(*storage.Edge) })
	}
	return path
}
