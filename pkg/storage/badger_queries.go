// Package storage provides storage engine implementations for NornicDB.
package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
)

const edgeBetweenSelfHealMaxEdges = 64

// Query Operations
// ============================================================================

// GetFirstNodeByLabel returns the first node with the specified label.
// This is optimized for MATCH...LIMIT 1 patterns - stops after first match.
func (b *BadgerEngine) GetFirstNodeByLabel(ctx context.Context, label string) (*Node, error) {
	return b.GetFirstNodeByLabelInScope(ctx, "", label)
}

// GetFirstNodeByLabelInScope is GetFirstNodeByLabel within one database
// (ScopedLabelNodeReader).
func (b *BadgerEngine) GetFirstNodeByLabelInScope(ctx context.Context, scope, label string) (*Node, error) {
	if err := b.pendingPrefixConflict(scope); err != nil {
		return nil, err
	}

	var node *Node
	if b.writeBehind != nil {
		// Share the overlay's shadowing and current-label decisions with the
		// ordinary stream, while stopping after its first visible node. The
		// caller's context ends the first-row wait; the stream stops on its
		// first row anyway.
		err := b.StreamNodesByLabelProjectedInScope(ctx, scope, label, nil, func(first *Node) error {
			node = first
			return ErrIterationStopped
		})
		if err == ErrIterationStopped {
			err = nil
		}
		return node, err
	}
	nowNanos := DecayScoringTime()
	err := b.withView(func(txn *badger.Txn) error {
		it, err := b.newLabelIndexReader(ctx, txn, scope, label, "", visibleRead, false)
		if err != nil {
			return err
		}
		defer it.Close()

		for it.Next() {
			indexKey := it.IndexKey()
			nodeID := it.NodeID()

			if b.decayEnabled && !b.revealAll.Load() && hasIndexTombstone(txn, indexKey) {
				continue
			}

			item, err := txn.Get(nodeKey(nodeID))
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}

			if err := item.Value(func(val []byte) error {
				var decodeErr error
				node, decodeErr = b.decodeNodeWithEmbeddings(txn, val, nodeID)
				return decodeErr
			}); err != nil {
				return err
			}
			if b.filterEntityByDecay(visibleRead, node, nowNanos) {
				node = nil
				continue
			}

			return nil // Found first node, stop
		}
		return it.Err()
	})

	return node, err
}

// ForEachNodeIDByLabel streams node IDs for a label without decoding nodes.
// Stops early when visit returns false.
func (b *BadgerEngine) ForEachNodeIDByLabel(ctx context.Context, label string, visit func(NodeID) bool) error {
	return b.ForEachNodeIDByLabelInScope(ctx, "", label, visit)
}

// ForEachNodeIDByLabelInScope streams only this database's label IDs. Empty
// scope preserves the unscoped interface's behavior.
func (b *BadgerEngine) ForEachNodeIDByLabelInScope(ctx context.Context, scope, label string, visit func(NodeID) bool) error {
	if err := b.pendingPrefixConflict(scope); err != nil {
		return err
	}

	if visit == nil {
		return nil
	}
	if err := b.ensureOpen(false); err != nil {
		return err
	}
	if b.writeBehind != nil {
		err := b.StreamNodesByLabelProjectedInScope(ctx, scope, label, []string{}, func(node *Node) error {
			if !visit(node.ID) {
				return ErrIterationStopped
			}
			return nil
		})
		if err == ErrIterationStopped {
			return nil
		}
		return err
	}

	cachedID, cachedOK := b.labelCacheGetFirst(label)
	// The first-ID cache is global. Scoped reads keep their own ordered
	// candidate stream instead of borrowing or replacing another scope's hint.
	if scope != "" {
		cachedID, cachedOK = "", false
	}
	cachedValid := false

	labelGen := b.labelFirstCacheGen.current()
	err := b.withView(func(txn *badger.Txn) error {
		ready, err := b.labelIndexReadyInTxn(txn)
		if err != nil {
			return err
		}
		if ready && cachedOK && cachedID != "" {
			cachedKey := b.labelIndexKeyStringLookup(label, cachedID)
			if cachedKey == nil {
				labelGen = b.labelCacheDropStaleFirst(labelGen, label, cachedID)
			} else {
				_, err := txn.Get(cachedKey)
				switch err {
				case nil:
					cachedValid = true
					if !visit(cachedID) {
						return ErrIterationStopped
					}
				case badger.ErrKeyNotFound:
					labelGen = b.labelCacheDropStaleFirst(labelGen, label, cachedID)
				default:
					return err
				}
			}
		}

		it, err := b.newLabelIndexReader(ctx, txn, scope, label, "", visibleRead, false)
		if err != nil {
			return err
		}
		defer it.Close()

		checkTombstones := b.decayEnabled && !b.revealAll.Load()
		for it.Next() {
			indexKey := it.IndexKey()
			nodeID := it.NodeID()
			if cachedValid && nodeID == cachedID {
				continue
			}
			if checkTombstones && hasIndexTombstone(txn, indexKey) {
				continue
			}
			if !cachedValid {
				if scope == "" {
					b.labelCacheSetFirst(labelGen, label, nodeID, txn.ReadTs())
				}
				cachedValid = true
			}
			if !visit(nodeID) {
				return ErrIterationStopped
			}
		}

		return it.Err()
	})
	if err == ErrIterationStopped {
		return nil
	}
	return err
}

// GetNodesByLabel returns all nodes with the specified label.
func (b *BadgerEngine) GetNodesByLabel(ctx context.Context, label string) ([]*Node, error) {
	return b.GetNodesByLabelInScope(ctx, "", label)
}

// GetNodesByLabelInScope is GetNodesByLabel within one database
// (ScopedLabelNodeReader).
func (b *BadgerEngine) GetNodesByLabelInScope(ctx context.Context, scope, label string) ([]*Node, error) {
	return b.getNodesByLabelInScope(ctx, scope, label, visibleRead)
}

// GetStoredNodesByLabel is GetNodesByLabel for integrity work: it also
// returns the nodes the visibility layer hides (StoredEntityReader).
func (b *BadgerEngine) GetStoredNodesByLabel(ctx context.Context, label string) ([]*Node, error) {
	return b.getNodesByLabelInScope(ctx, "", label, storedRead)
}

func (b *BadgerEngine) getNodesByLabelInScope(ctx context.Context, scope, label string, v readVisibility) ([]*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var sourceTs uint64
	// Single-pass: iterate label index and fetch nodes in same transaction
	// This reduces transaction overhead compared to two-phase approach
	var overlay []*Node
	var touched map[NodeID]bool
	var current bool
	var nodes []*Node
	var loaded []*Node
	nowNanos := DecayScoringTime()
	gen := b.nodeCacheGen.current()
	checkTombstones := b.checksIndexTombstones(v)
	var captureErr error
	err := b.withReadView(ctx, func(w *WriteBehindBuffer) {
		pendingNodes, err := b.readBufferedEntities(ctx, w, v, bufferedEntityRead{kind: bufferedLabel, label: label, prefix: scope})
		if err != nil {
			captureErr = err
			return
		}
		overlay, touched = pendingNodes.nodes, pendingNodes.nodesTouched
	}, func(txn *badger.Txn) error {
		if captureErr != nil {
			return captureErr // the canceled capture retires the scan
		}
		sourceTs = txn.ReadTs()
		nodes = nil
		loaded = nil
		it, err := b.newLabelIndexReader(ctx, txn, scope, label, "", v, false)
		if err != nil {
			return err
		}
		defer it.Close()

		var absence snapshotEmbeddingAbsence
		tail := labelScanTail{txn: txn}
		tail.cached = func(id NodeID) (*Node, bool, bool) {
			if !current {
				return nil, false, false
			}
			b.nodeCacheMu.RLock()
			cached, ok := b.nodeCache[id]
			b.nodeCacheMu.RUnlock()
			if !ok {
				return nil, false, false
			}
			node := copyNode(cached)
			if b.filterEntityByDecay(v, node, nowNanos) {
				return nil, true, false
			}
			return node, true, false
		}
		tail.decode = func(id NodeID, item *badger.Item, _ bool) (*Node, error) {
			absent, err := absence.recordsAbsent(ctx, txn)
			if err != nil {
				return nil, err
			}
			node, err := b.readNodeItemInTxn(txn, item, id, nodeItemFullEmbeddings, tail.admission, absent, nil)
			if err == nil && node != nil {
				if b.filterEntityByDecay(v, node, nowNanos) {
					return nil, nil
				}
				if tail.admission == nodeBodyCacheAdmit {
					loaded = append(loaded, node)
				}
			}
			return node, err
		}
		emit := func(node *Node) error {
			if node != nil {
				nodes = append(nodes, node)
			}
			return nil
		}
		return tail.walk(ctx, b, it, scope, label, "", checkTombstones, touched, emit)
	}, readViewOptions{scope: scope, scopeKind: readPrefixScope, current: &current})

	if err != nil {
		return nil, err
	}

	// Cache loaded nodes for future label scans.
	for _, n := range loaded {
		if n != nil {
			b.cacheFillNode(gen, n, nodeReadCacheFull, sourceTs)
		}
	}

	if len(touched) != 0 {
		nodes = mergeWriteBehindEntities(nodes, overlay, touched, func(n *Node) NodeID { return n.ID }, func(n *Node) *Node {
			if !nodeIDInScope(n.ID, scope) {
				return nil
			}
			return copyNode(n)
		})
	}
	return nodes, nil
}

// StreamNodesByLabelProjected iterates label-matching nodes in a single read
// transaction while decoding only the requested user properties.
func (b *BadgerEngine) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*Node) error) error {
	return b.StreamNodesByLabelProjectedInScope(ctx, "", label, properties, visit)
}

// StreamNodesByLabelProjectedInScope is StreamNodesByLabelProjected within
// one database (ScopedLabelNodeReader).
//
// Nodes are visited in label-index order. Scans that continue past
// labelScanPointLookups switch to one pass over the node records when the
// label is on at least half of the scope's nodes.
func (b *BadgerEngine) StreamNodesByLabelProjectedInScope(ctx context.Context, scope, label string, properties []string, visit func(*Node) error) error {
	return b.streamNodesByLabelProjectedInScope(ctx, scope, label, properties, visibleRead, visit)
}

// StreamStoredNodesByLabelProjected is StreamNodesByLabelProjected for
// integrity work: it also visits the nodes the visibility layer hides
// (StoredEntityReader).
func (b *BadgerEngine) StreamStoredNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*Node) error) error {
	return b.streamNodesByLabelProjectedInScope(ctx, "", label, properties, storedRead, visit)
}

// The scan's own options, when the caller has them (StreamNodesWithOptions),
// also select the one scan decoder that settles a property filter before a
// candidate is materialized; without them the owner keeps its projected read.
func (b *BadgerEngine) streamNodesByLabelProjectedInScope(ctx context.Context, scope, label string, properties []string, v readVisibility, visit func(*Node) error, readOptions ...StreamNodesOptions) error {
	var options StreamNodesOptions
	if len(readOptions) > 0 {
		options = readOptions[0]
	}
	queryNodes := options.QueryNodes && !options.WithEmbeddings
	if visit == nil {
		return ErrInvalidData
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurScan)
	if err := b.ensureOpen(false); err != nil {
		return err
	}

	// Write-behind overlay: acknowledged-but-unflushed writes replace or
	// shadow committed rows for their IDs and are visited after the scan.
	var overlay []*Node
	var touched map[NodeID]bool
	var captureErr error
	capture := func(w *WriteBehindBuffer) {
		pendingNodes, err := b.readBufferedEntities(ctx, w, v, bufferedEntityRead{kind: bufferedLabel, label: label, prefix: scope})
		if err != nil {
			captureErr = err
			return
		}
		overlay, touched = pendingNodes.nodes, pendingNodes.nodesTouched
	}

	include := propertyProjectionSet(properties)
	nowNanos := DecayScoringTime()
	checkTombstones := b.checksIndexTombstones(v)
	// Unfiltered reads delay the density decision until labelScanPointLookups
	// so small/LIMIT-stopped scans avoid the count reads. Filtered scans choose
	// before reading candidates: a dense selective scan must not point-read
	// and materialize thousands of bodies it will reject.

	// A filtered scan settles its filter on an image the node read cache holds
	// of a node, as the other label reads do, and reads the node records the
	// cache does not hold. When the scan of a label the cache can hold repeats,
	// the query images of the nodes it reads are kept for the next scan: a
	// statement that scans the label once per row (a correlated EXISTS over
	// MATCH (:L {id: ...})) then reads the store once, not once per row
	// (NOR-407). A first scan keeps the scan decoder, which spares a rejected
	// body its decoding, and so does the scan of a label the cache cannot
	// hold: one with more nodes than the cache has entries, or one whose
	// images the cache refused because they outgrow its byte budget
	// (cacheFillLabelNodes). Such images would only push each other out. The
	// scan keeps no count of its own: the cache decides on what it holds when
	// the images are offered, so a label that fits is kept again after the
	// cache has evicted or invalidated its images.
	//
	// An image is the filtered scan's view of a node only while no write has
	// reached the cache since the scan captured the cache's generation, before
	// its view (cacheGeneration): the rule every read of the cache at a view
	// follows (withCurrentReadView). A stream cannot run again as those reads
	// do, so it asks with each image, and reads the store once a write has
	// come. The unfiltered scan's image reads are the release's and are not
	// changed.
	//
	// Such a scan also remembers the label's nodes in index order once it has
	// walked the whole label, and the next scans read that list instead of
	// walking the label index and counting the label again. The label index
	// stays the one owner of label membership: the list is a copy of one walk
	// of it, good only until a commit writes or removes an entry of the label
	// (rememberedLabelNodes). A label whose entries decay tombstones can hide
	// keeps the scan decoder: a tombstone is no label index write.
	gen := b.nodeCacheGen.current()
	var sourceTs uint64
	var loaded []*Node
	// absence is this scan's view's one embedding-absence proof: the view's own
	// snapshot answers its embedding range question once, instead of one missing
	// sidecar and chunk lookup per hydrated row (snapshotEmbeddingAbsence). It
	// is keyed by that view's read version, so another view proves again.
	var absence snapshotEmbeddingAbsence
	resident := false
	var population, walked []NodeID
	keepWalk, walkedAll := false, false
	// offered is what the images this scan has read for the cache take of its
	// byte budget.
	var offered int64
	err := b.withReadView(ctx, capture, func(txn *badger.Txn) error {
		if captureErr != nil {
			return captureErr // the canceled capture retires the scan
		}
		emit := func(node *Node) error {
			if node == nil {
				return nil
			}
			if len(touched) > 0 && touched[node.ID] {
				return nil // the overlay shadows committed rows for this ID
			}
			hidden, err := b.filterProjectedNodeByDecay(txn, v, node, properties != nil || options.Projection != nil, nowNanos)
			if hidden || err != nil {
				return err
			}
			return visit(node)
		}
		// A dense filtered label is cheaper as one sequential physical scan:
		// collecting thousands of candidate IDs and point-reading every body
		// defeats filter-before-materialization. Reuse the existing density
		// decision and scanner; emit still enforces labels, overlay and visibility.
		population, walked, keepWalk, walkedAll = nil, nil, false, false
		offered = 0
		// holds says that the cache takes the images a scan reads of the label:
		// it has not refused them (labelImagesRefused).
		holds := options.scanDecodesFilter() && b.writeBehind == nil && !checkTombstones && !b.labelImagesRefused(scope, label)
		if holds {
			population = b.rememberedLabelNodes(scope, label, v, txn.ReadTs())
		}
		if population != nil {
			// The label index has not changed for the label since a scan that
			// found it sparse and within the cache walked it.
			resident = true
			sourceTs, loaded = txn.ReadTs(), nil
		} else if options.scanDecodesFilter() || options.unorderedProjection() {
			var err error
			var labelled int64
			var covers bool
			// Failed count hints (labelled < 0) retain point lookups.
			if covers, labelled, err = b.labelCoversScope(ctx, scope, label); err != nil {
				return err
			}
			// An unordered reduction can take the direct record walk when
			// the label cannot fit. Otherwise retain the ordinary projected
			// scan, which verifies each cache hit and reads misses at this view.
			if options.unorderedProjection() && b.projectedLabelBodyAdmission(labelled) {
				covers = false
			}
			resident = holds && labelled >= 0 && !covers && label != "" &&
				(b.nodeCacheMaxEntries <= 0 || labelled <= int64(b.nodeCacheMaxEntries)) &&
				b.filteredLabelScans.repeats(scope, label)
			keepWalk = resident
			sourceTs, loaded = txn.ReadTs(), nil
			if covers {
				// Match the index owner at this snapshot: an unfinished index
				// discovers labels from bodies; a ready visible index also hides
				// its tombstoned entries. No extra lookup is needed without policy.
				denseTombstones := false
				if checkTombstones {
					denseTombstones, err = b.labelIndexReadyInTxn(txn)
					if err != nil {
						return err
					}
				}
				physical := options
				physical.Prefix = scope
				physical.Label = ""               // one pass over every record; the label is tested below
				physical.ApplyDecayFilter = false // emit owns visibility once
				physical.StripEmbeddings = false  // the public options visitor owns stripping
				stopped := false
				err := b.streamNodesWithOptionsInTxn(ctx, txn, physical, nodeBodyCacheAdmit, func(node *Node) error {
					if !hasLabel(node.Labels, label) || (denseTombstones && hasIndexTombstone(txn, b.labelIndexKeyStringLookup(label, node.ID))) {
						return nil
					}
					err := emit(node)
					stopped = err == ErrIterationStopped
					return err
				})
				if err != nil {
					return err
				}
				if stopped {
					return ErrIterationStopped // do not visit the overlay after an early stop
				}
				return nil
			}
		}
		// One scan decoder settles the property filter on a candidate's body
		// before that candidate is materialized, exactly as the generic scan
		// does (#857, #1682): the sparse index walk spares this scan another
		// label's bodies, and the decoder spares it the row and the sidecar of a
		// body the filter rejects. It resolves property tokens through this read
		// snapshot, so the names it selects are the ones the bodies were written
		// with.
		var filtered *projectedNodeDecoder
		if options.scanDecodesFilter() {
			filtered = newProjectedNodeDecoder(b, txn, options)
		}
		var projectionTokens *projectedTokenResolver
		if b.projected && properties != nil {
			projectionTokens = &projectedTokenResolver{b: b, txn: txn}
		}
		ordinary := projectedNodeDecoder{
			b: b, txn: txn, include: include,
			stripNamed: options.StripEmbeddings && !options.WithEmbeddings && !options.QueryNodes && projectionHydration(nodeItemBodyOnly, include) == nodeItemBodyOnly,
		}
		// A names-only query needs the token bindings from this snapshot,
		// never a second lookup for vectors. Do not admit partial rows.
		// A decay-filtered read needs the same values as a complete row
		// for scoring. The scan's visibility decision already covers reveal
		// scopes and stored reads, so no extra body lookup is required.
		ordinary.keysOnly = options.PropertyKeysOnly && !checkTombstones && queryNodes && options.StripEmbeddings && properties == nil && filtered == nil
		if ordinary.keysOnly {
			ordinary.stripNamed = true
		}
		tail := labelScanTail{txn: txn}
		// readHydrated reads one label row with the embedding hydration the scan
		// asks of it. A row that settles embedding state takes this view's
		// absence proof, so a view whose whole embedding range is empty pays no
		// per-node sidecar and chunk lookup; a body-only row asks none of it.
		readHydrated := func(nodeID NodeID, item *badger.Item, hydrate nodeItemHydration) (*Node, error) {
			absent := false
			if hydrate != nodeItemBodyOnly {
				var absentErr error
				if absent, absentErr = absence.recordsAbsent(ctx, txn); absentErr != nil {
					return nil, absentErr
				}
			}
			return b.readNodeItemInTxn(txn, item, nodeID, hydrate, tail.admission, absent, nil)
		}
		// Decode one label entry. kept says that the filter
		// has already kept the node on a cached image: a filter is settled
		// once for a node.
		tail.decode = func(nodeID NodeID, item *badger.Item, kept bool) (*Node, error) {
			if filtered != nil && resident && !kept {
				// The scan repeats: keep the node's query image, which holds the
				// properties the filter reads and none of the stored vectors. A
				// node whose image cannot be read is left to the scan decoder; a
				// proof this view cannot take is a scan failure.
				absent, absentErr := absence.recordsAbsent(ctx, txn)
				if absentErr != nil {
					return nil, absentErr
				}
				if image, err := b.readNodeItemInTxn(txn, item, nodeID, nodeItemQueryMetadata, nodeBodyCacheAdmit, absent, nil); err == nil {
					// Images that together are more than the cache's whole byte
					// budget cannot all be kept, as one such image cannot
					// (copyNodeForReadCache): the scan reads no further one, and
					// the cache refuses them below.
					loaded = append(loaded, image)
					if offered += EstimateNodeReadCacheBytes(image); offered > b.nodeReadCacheLimit() {
						resident = false
					}
					if !options.keepsResidentNode(image) {
						return nil, nil
					}
					if queryNodes {
						// The cache copies what it keeps (cacheFillNode), and the row
						// is the copy a scan gets from the cached image.
						return projectCachedNodeForRead(image, properties, false), nil
					}
					kept = true
				}
			}
			if kept {
				// The row the scan's options ask for, as the scan decoder
				// hydrates a body it keeps.
				node, err := readHydrated(nodeID, item, filtered.hydration)
				if err != nil {
					return nil, storedNodeScanError(ctx, nodeID, err)
				}
				if properties != nil {
					node = projectCachedNodeForRead(node, properties, false)
				}
				return node, nil
			}
			if filtered != nil {
				node, usedPhysical, err := filtered.decodePhysicalItem(item)
				if !usedPhysical && err == nil {
					err = item.Value(func(val []byte) error {
						var decodeErr error
						node, decodeErr = filtered.decode(item.Key(), val)
						return decodeErr
					})
				}
				if err != nil {
					// A decode failure is a scan error, just as in the generic scanner.
					// The decoder may skip unneeded values on a rejected row; it
					// never suppresses a failure while decoding a kept value.
					return nil, storedNodeScanError(ctx, nodeID, err)
				}
				return node, nil
			}
			if ordinary.keysOnly {
				var node *Node
				ordinary.useNamespace([]byte(nodeID))
				err := item.Value(func(raw []byte) error {
					var decodeErr error
					node, decodeErr = b.decodeStoredNodeProjection(txn, ordinary.namespace, raw, nil, nil, nil, &ordinary)
					return decodeErr
				})
				if err != nil {
					return nil, storedNodeScanError(ctx, nodeID, err)
				}
				return node, nil
			}
			if queryNodes {
				node, err := readHydrated(nodeID, item, nodeItemQueryMetadata)
				if err != nil {
					return nil, storedNodeScanError(ctx, nodeID, err)
				}
				return node, nil
			}
			if properties == nil {
				node, err := readHydrated(nodeID, item, nodeItemFullEmbeddings)
				if err != nil {
					return nil, storedNodeScanError(ctx, nodeID, err)
				}
				return node, nil
			}
			if projectionTokens != nil {
				node, err := b.readProjectedNodeItemProjectedInTxn(txn, item, nodeID, properties, include, nodeBodyDetached, projectionTokens, tail.admission == nodeBodyCacheAdmit)
				if err != nil {
					return nil, storedNodeScanError(ctx, nodeID, err)
				}
				return node, nil
			}
			node, err := b.readProjectedNodeItemWithScan(txn, item, nodeID, properties, include, nodeBodyDetached, &ordinary, tail.admission == nodeBodyCacheAdmit)
			if err != nil {
				return nil, storedNodeScanError(ctx, nodeID, err)
			}
			return node, nil
		}
		// Consult the node read cache first for a label entry.
		// For a filtered scan it reports kept when the filter kept the node on
		// an image that is not the row: that row is then read.
		tail.cached = func(nodeID NodeID) (node *Node, cached, kept bool) {
			b.nodeCacheMu.RLock()
			if (filtered != nil || ordinary.keysOnly) && b.nodeCacheGen.current() != gen {
				// A write has reached the cache since the scan captured its
				// generation: an image may be newer than the scan's view. The
				// scan reads the store from here on, and keeps nothing of what
				// it reads, which the cache would refuse (cacheFillNode).
				b.nodeCacheMu.RUnlock()
				resident = false
				return nil, false, false
			}
			mode := nodeReadCacheFull
			if ordinary.keysOnly {
				mode = nodeReadCacheProjection
			} else if queryNodes {
				mode = nodeReadCacheQuery
			}
			row, ok := b.nodeReadCacheImageLocked(nodeID, mode)
			image := row
			if filtered != nil && !ok {
				// Every image of a node holds the properties the filter reads.
				image, _ = b.nodeReadCacheImageLocked(nodeID, nodeReadCacheProjection)
			}
			b.nodeCacheMu.RUnlock()
			if b.writeBehind != nil {
				return nil, false, false
			}
			if filtered == nil {
				if !ok {
					return nil, false, false
				}
				if ordinary.keysOnly {
					// Both read images contain the complete set of keys. Leave
					// their values and all vector data with the cache.
					names := projectCachedNodeForRead(row, []string{}, true)
					for name := range row.Properties {
						names.Properties[name] = nil
					}
					return names, true, false
				}
				return projectCachedNodeForRead(row, properties, false), true, false
			}
			if image == nil {
				return nil, false, false
			}
			// A rejected image costs no point read, no decode and no copy.
			if !options.keepsResidentNode(image) {
				return nil, true, false
			}
			// A kept node is read unless the cache holds the image the scan's
			// rows are: a query image, or the full image of a scan that returns
			// stored vectors.
			if !ok || !(queryNodes || options.WithEmbeddings) {
				return nil, false, true
			}
			return projectCachedNodeForRead(row, properties, false), true, false
		}
		var cancel bulkReadCancellation
		if population != nil {
			for _, nodeID := range population {
				if err := cancel.check(ctx); err != nil {
					return err
				}
				if err := tail.point(nodeID, emit); err != nil {
					return err
				}
			}
			return nil
		}
		it, err := b.newLabelIndexReader(ctx, txn, scope, label, "", v, false)
		if err != nil {
			return err
		}
		defer it.Close()
		if filtered == nil {
			return tail.walk(ctx, b, it, scope, label, "", checkTombstones, nil, emit)
		}
		for it.Next() {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			indexKey := it.IndexKey()
			nodeID := it.NodeID()
			if checkTombstones && hasIndexTombstone(txn, indexKey) {
				continue
			}
			if keepWalk {
				walked = append(walked, nodeID)
			}

			if err := tail.point(nodeID, emit); err != nil {
				if keepWalk && err == ErrIterationStopped {
					// The visitor has its rows. Finish the walk of the label
					// index, which reads no node, for the scans that follow.
					for it.Next() {
						if cancel.check(ctx) != nil {
							return err
						}
						walked = append(walked, it.NodeID())
					}
					walkedAll = it.Err() == nil
				}
				return err
			}
		}
		if err := it.Err(); err != nil {
			return err
		}
		walkedAll = keepWalk
		return nil
	}, readViewOptions{scope: scope, scopeKind: readPrefixScope})
	if walkedAll {
		b.filteredLabelScans.keepPopulation(scope, label, v, sourceTs, walked)
		population = walked
	}
	// Offer the cache what this scan read, whether or not the visitor let it
	// run to its end: the cache decides, on what it holds of the label's nodes
	// now, whether it keeps the images (cacheFillLabelNodes). A refusal is
	// remembered with the view it was made at, so the label's next scans read
	// no image while the label's nodes are what they were (labelImagesRefused).
	if len(loaded) > 0 && population != nil && !b.cacheFillLabelNodes(gen, population, loaded, sourceTs) {
		b.filteredLabelScans.refuse(scope, label, sourceTs)
	}
	if err != nil {
		return err
	}
	var overlayCancel bulkReadCancellation
	for _, n := range overlay {
		if err := overlayCancel.check(ctx); err != nil {
			return err
		}
		if !nodeIDInScope(n.ID, scope) {
			continue
		}
		if err := visit(projectCachedNodeForRead(n, properties, false)); err != nil {
			return err
		}
	}
	return nil
}

// mergeWriteBehindEntities folds the write-behind overlay over
// committed rows: rows whose IDs the buffer touched are dropped and the
// buffered versions (copied, or projected for the caller) take their place.
func mergeWriteBehindEntities[T any, K comparable](committed, overlay []*T, touched map[K]bool, id func(*T) K, read func(*T) *T) []*T {
	if len(touched) == 0 {
		return committed
	}
	out := committed[:0]
	for _, entity := range committed {
		if !touched[id(entity)] {
			out = append(out, entity)
		}
	}
	for _, entity := range overlay {
		if copy := read(entity); copy != nil {
			out = append(out, copy)
		}
	}
	return out
}

// copyNodeForStrippedRead keeps the presence of inline chunks when a
// whole query row or a projection naming has_embedding drops the vectors.
// Direct storage writes can omit the count. Only the detached result may
// gain metadata, never the stored body or its cached image.
func copyNodeForStrippedRead(node *Node, properties []string) *Node {
	result := copyNodeWithoutEmbeddings(node)
	if node != nil && len(node.ChunkEmbeddings) > 0 && node.HasChunkEmbeddings() &&
		!result.HasChunkEmbeddings() && (properties == nil || slices.Contains(properties, hasEmbeddingProperty)) {
		if result.EmbedMeta == nil {
			result.EmbedMeta = make(map[string]any, 1)
		}
		result.EmbedMeta["chunk_count"] = len(node.ChunkEmbeddings)
	}
	return result
}

func projectCachedNodeForRead(node *Node, properties []string, stripEmbeddings bool) *Node {
	if node == nil {
		return nil
	}
	if properties == nil {
		if stripEmbeddings {
			return copyNodeForStrippedRead(node, nil)
		}
		return copyNode(node)
	}
	// Copy only returned fields, once. Labels and embedding metadata remain
	// part of a stripped result; vector payloads and omitted properties do not.
	source := *node
	source.Properties = nil
	var projected *Node
	if stripEmbeddings {
		projected = copyNodeForStrippedRead(&source, properties)
	} else {
		projected = copyNode(&source)
	}

	projected.Properties = make(map[string]any, len(properties))
	for _, property := range properties {
		if value, ok := node.Properties[property]; ok {
			projected.Properties[property], _ = ownRetainedValue(value)
		}
	}
	return projected
}

// AllNodes returns all nodes (implements Engine interface).
func (b *BadgerEngine) AllNodes(ctx context.Context) ([]*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var sourceTs uint64
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurScan)
	var current bool
	var nodes []*Node
	var loaded []*Node
	var overlay []*Node
	var touched map[NodeID]bool
	var captureErr error
	capture := func(w *WriteBehindBuffer) {
		pendingNodes, err := b.readBufferedEntities(ctx, w, visibleRead, bufferedEntityRead{kind: bufferedNodes})
		if err != nil {
			captureErr = err
			return
		}
		overlay, touched = pendingNodes.nodes, pendingNodes.nodesTouched
	}
	nowNanos := DecayScoringTime()
	gen := b.nodeCacheGen.current()
	err := b.withReadView(ctx, capture, func(txn *badger.Txn) error {
		if captureErr != nil {
			return captureErr // the canceled capture retires the scan and its caches
		}
		sourceTs = txn.ReadTs()
		nodes = nil
		loaded = nil
		prefix := []byte{prefixNode}
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()

		var cancel bulkReadCancellation
		for it.Rewind(); it.Valid(); it.Next() {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			// Extract nodeID from key (skip prefix byte)
			key := it.Item().Key()
			if len(key) <= 1 {
				continue
			}
			nodeID := NodeID(key[1:])
			if len(touched) > 0 && touched[nodeID] {
				continue // the write-behind overlay shadows committed rows
			}

			b.nodeCacheMu.RLock()
			if cached, ok := b.nodeCache[nodeID]; ok && current {
				b.nodeCacheMu.RUnlock()
				nodeCopy := copyNode(cached)
				if b.filterEntityByDecay(visibleRead, nodeCopy, nowNanos) {
					continue
				}
				nodes = append(nodes, nodeCopy)
				continue
			}
			b.nodeCacheMu.RUnlock()

			var node *Node
			var readErr error
			node, readErr = b.readNodeItemInTxn(txn, it.Item(), nodeID, nodeItemFullEmbeddings, nodeBodyCacheAdmit, false, nil)
			if readErr != nil {
				return readErr
			}

			if b.filterEntityByDecay(visibleRead, node, nowNanos) {
				continue
			}

			loaded = append(loaded, node)
			nodes = append(nodes, node)
		}

		return nil
	}, readViewOptions{current: &current})

	if err != nil {
		return nil, err
	}
	for _, node := range loaded {
		if node != nil {
			b.cacheFillNode(gen, node, nodeReadCacheFull, sourceTs)
		}
	}
	for _, node := range overlay {
		nodes = append(nodes, copyNode(node))
	}
	return nodes, err
}

// AllEdges returns all edges (implements Engine interface).
func (b *BadgerEngine) AllEdges(ctx context.Context) ([]*Edge, error) {
	return b.allEdges(ctx, visibleRead)
}

func (b *BadgerEngine) allEdges(ctx context.Context, v readVisibility) ([]*Edge, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurScan)
	var edges []*Edge
	var overlay []*Edge
	var touched map[EdgeID]bool
	var captureErr error
	capture := func(w *WriteBehindBuffer) {
		pendingEdges, err := b.readBufferedEntities(ctx, w, v, bufferedEntityRead{kind: bufferedEdges})
		if err != nil {
			captureErr = err
			return
		}
		overlay, touched = pendingEdges.edges, pendingEdges.edgesTouched
	}
	nowNanos := DecayScoringTime()
	err := b.withReadView(ctx, capture, func(txn *badger.Txn) error {
		if captureErr != nil {
			return captureErr // the canceled capture retires the scan
		}
		prefix := []byte{prefixEdge}
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()

		var cancel bulkReadCancellation
		for it.Rewind(); it.Valid(); it.Next() {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			key := it.Item().Key()
			var edgeID EdgeID
			if len(key) > 1 {
				edgeID = EdgeID(key[1:])
			}
			if len(touched) > 0 && touched[edgeID] {
				continue // the write-behind overlay shadows committed rows
			}
			var edge *Edge
			if err := it.Item().Value(func(val []byte) error {
				var decodeErr error
				edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), val, edgeID)
				return decodeErr
			}); err != nil {
				return err
			}

			if b.filterEntityByDecay(v, edge, nowNanos) {
				continue
			}

			edges = append(edges, edge)
		}

		return nil
	})

	if err != nil {
		return nil, err
	}
	for _, edge := range overlay {
		edges = append(edges, copyEdge(edge))
	}
	return edges, err
}

// GetEdgesByType returns all edges of a specific type using the edge type index.
// This is MUCH faster than AllEdges() for queries like mutual follows.
// Relationship types match exactly, as in Neo4j (#862).
// Results are cached per type to speed up repeated queries.
func (b *BadgerEngine) GetEdgesByType(ctx context.Context, edgeType string) ([]*Edge, error) {
	return b.getEdgesByType(ctx, edgeType, visibleRead)
}

// GetStoredEdgesByType is GetEdgesByType for integrity work: it also returns
// the relationships the visibility layer hides (StoredEntityReader). It never
// reads or fills the per-type cache, which holds visible results.
func (b *BadgerEngine) GetStoredEdgesByType(ctx context.Context, edgeType string) ([]*Edge, error) {
	return b.getEdgesByType(ctx, edgeType, storedRead)
}

func (b *BadgerEngine) getEdgesByType(ctx context.Context, edgeType string, v readVisibility) ([]*Edge, error) {
	return b.scanEdgesByType(ctx, edgeType, v, false)
}

// getStoredEdgesByTypeHeld is for schema loaders at startup and during native
// restore, where the caller already owns the read hold. It uses the same type
// scan kernel as ordinary integrity reads without trying to reacquire the hold.
func (b *BadgerEngine) getStoredEdgesByTypeHeld(ctx context.Context, edgeType string) ([]*Edge, error) {
	return b.scanEdgesByType(ctx, edgeType, storedRead, true)
}

func (b *BadgerEngine) scanEdgesByType(ctx context.Context, edgeType string, v readVisibility, held bool) ([]*Edge, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if edgeType == "" {
		if held {
			return nil, fmt.Errorf("held relationship type scan requires a type: %w", ErrInvalidData)
		}
		if v == storedRead {
			return b.allEdges(ctx, storedRead)
		}
		return b.AllEdges(ctx) // No type filter = all edges
	}

	// With write-behind active, buffered edges are not in the whole-type
	// cache, so a cached result would miss them; bypass it.
	useCache := !held && b.writeBehind == nil && v == visibleRead
	if useCache {
		// A whole-type result spans every database, and the type cache retains
		// unrelated prefixes' results across a DROP, so a cached body is not
		// admission to the population a pending DROP is changing. Take the same
		// admission the uncached scan below takes.
		if err := b.pendingNamespaceConflict(""); err != nil {
			return nil, err
		}
		// Check cache first
		b.edgeTypeCacheMu.RLock()
		if cached, ok := b.edgeTypeCache[edgeType]; ok {
			b.edgeTypeCacheMu.RUnlock()
			return cached, nil
		}
		b.edgeTypeCacheMu.RUnlock()
	}

	var sourceTs uint64
	var overlay []*Edge
	var touched map[EdgeID]bool
	var edges []*Edge
	nowNanos := DecayScoringTime()
	gen := b.edgeTypeCacheGen.current()
	var captureErr error
	capture := func(w *WriteBehindBuffer) {
		pendingEdges, err := b.readBufferedEntities(ctx, w, v, bufferedEntityRead{kind: bufferedType, edgeType: edgeType})
		if err != nil {
			captureErr = err
			return
		}
		overlay, touched = pendingEdges.edges, pendingEdges.edgesTouched
	}
	read := func(txn *badger.Txn) error {
		if captureErr != nil {
			return captureErr // the canceled capture retires the scan and its cache
		}
		sourceTs = txn.ReadTs()
		prefix := edgeTypeIndexPrefix(edgeType)
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()

		// Collect edge IDs from index. Keys now carry an 8-byte edge
		// numID in the suffix — resolve via the reverse dict.
		checkTombstones := b.checksIndexTombstones(v)
		var edgeIDs []EdgeID
		for it.Rewind(); it.Valid(); it.Next() {
			key := it.Item().KeyCopy(nil)
			if checkTombstones && hasIndexTombstone(txn, key) {
				continue
			}
			edgeNum, ok := extractEdgeNumIDFromEdgeTypeKey(key)
			if !ok {
				continue
			}
			edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum)
			if !ok {
				continue
			}
			edgeIDs = append(edgeIDs, edgeID)
		}

		// Batch fetch edges
		edges = make([]*Edge, 0, len(edgeIDs))
		for _, edgeID := range edgeIDs {
			item, err := txn.Get(edgeKey(edgeID))
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}

			var edge *Edge
			if err := item.Value(func(val []byte) error {
				var decodeErr error
				edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), val, edgeID)
				return decodeErr
			}); err != nil {
				return err
			}

			if b.filterEntityByDecay(v, edge, nowNanos) {
				continue
			}

			edges = append(edges, edge)
		}

		return nil
	}
	var err error
	if held {
		err = b.db.viewHeld(read)
	} else {
		err = b.withReadView(ctx, capture, read)
	}

	if err != nil {
		return nil, err
	}
	if held {
		return edges, nil
	}

	if b.writeBehind != nil {
		edges = mergeWriteBehindEntities(edges, overlay, touched, func(e *Edge) EdgeID { return e.ID }, copyEdge)
		return edges, nil
	}

	if useCache {
		b.edgeTypeCacheFill(gen, edgeType, edges, sourceTs)
	}
	return edges, nil
}

// BatchGetNodes materializes a batch through one capture, with no overlay map
// or transaction when every requested body is cached.
func (b *BadgerEngine) BatchGetNodes(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error) {
	return b.readNodeBatch(ctx, ids, true)
}

func (b *BadgerEngine) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error) {
	return b.readNodeBatch(ctx, ids, false)
}

func (b *BadgerEngine) readNodeBatch(ctx context.Context, ids []NodeID, embeddings bool) (map[NodeID]*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var sourceTs uint64
	result := make(map[NodeID]*Node, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	if err := b.ensureOpen(false); err != nil {
		return nil, err
	}
	copyForRead := func(node *Node) *Node { return copyNodeForStrippedRead(node, nil) }
	if embeddings {
		copyForRead = copyNode
	}
	// A read with stored vectors is served by a node's full image alone; a read
	// without them by either image the cache holds of the node, so a node whose
	// full image the caches' shared budget gave up is not decoded again on
	// every call (NOR-407). The caller of cachedImage holds nodeCacheMu.
	cacheMode := nodeReadCacheProjection
	if embeddings {
		cacheMode = nodeReadCacheFull
	}
	cachedImage := func(id NodeID) *Node {
		node, _ := b.nodeReadCacheImageLocked(id, cacheMode)
		return node
	}
	now := DecayScoringTime()
	// Author: storage-format-owners lane (Codex), 1 November 2026.
	// One bounded poll follows the batch through selection and caller copying.
	var cancel bulkReadCancellation
	cached := func(w *WriteBehindBuffer) (bool, error) {
		clear(result)
		b.nodeCacheMu.RLock()
		defer b.nodeCacheMu.RUnlock()
		for _, id := range ids {
			if err := cancel.check(ctx); err != nil {
				return false, err
			}
			if id == "" {
				continue
			}
			var node *Node
			if w != nil {
				state := w.entityStateLocked(bufferedNodeEntity, string(id), bufferedReadVisibility{engine: b, visibility: visibleRead})
				if state.deleted {
					continue
				}
				node = state.node
			}
			if node == nil {
				node = cachedImage(id)
			}
			if node == nil {
				return false, nil
			}
			if !b.filterEntityByDecay(visibleRead, node, now) {
				result[id] = node
			}
		}
		return true, nil
	}
	var states map[NodeID]bufferedEntityState
	gen := b.nodeCacheGen.current()
	var loaded []*Node
	var current bool
	var captureErr error
	err := b.withReadView(ctx, func(w *WriteBehindBuffer) {
		for _, id := range ids {
			if err := cancel.check(ctx); err != nil {
				captureErr = err
				return
			}
			if state := w.entityStateLocked(bufferedNodeEntity, string(id), bufferedReadVisibility{engine: b, visibility: visibleRead}); state.found {
				if states == nil {
					states = make(map[NodeID]bufferedEntityState)
				}
				states[id] = state
			}
		}
	}, func(txn *badger.Txn) error {
		if captureErr != nil {
			return captureErr
		}
		sourceTs = txn.ReadTs()
		clear(result)
		loaded = nil
		for _, id := range ids {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			if id == "" {
				continue
			}
			state := states[id]
			if state.deleted {
				continue
			}
			node := state.node
			if !state.found && current {
				b.nodeCacheMu.RLock()
				node = cachedImage(id)
				b.nodeCacheMu.RUnlock()
			}
			if !state.found && node == nil {
				item, err := txn.Get(nodeKey(id))
				if errors.Is(err, badger.ErrKeyNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				// A read keeps the image it decodes for the next one: the full
				// image, or for a read without vectors the query image, which
				// holds none of the separately stored ones. A node whose
				// embedding metadata cannot be read is still read without it,
				// and is not kept.
				hydrate := nodeItemQueryMetadata
				if embeddings {
					hydrate = nodeItemFullEmbeddings
				}
				node, err = b.readNodeItemInTxn(txn, item, id, hydrate, nodeBodyCacheAdmit, false, nil)
				if err == nil {
					loaded = append(loaded, node)
				} else if !embeddings {
					node, err = b.readNodeItemInTxn(txn, item, id, nodeItemBodyOnly, nodeBodyCacheAdmit, false, nil)
				}
				if err != nil {
					return err
				}
			}
			if !b.filterEntityByDecay(visibleRead, node, now) {
				result[id] = node
			}
		}
		return nil
	}, readViewOptions{scopeKind: readNodeIDsScope, nodeIDs: ids, cached: cached, current: &current})
	if err != nil {
		return nil, err
	}
	// Selection completes at the captured view. Copy its immutable bodies
	// afterwards, once, outside the buffer and cache locks.
	for id, node := range result {
		if err := cancel.check(ctx); err != nil {
			return nil, err
		}
		result[id] = copyForRead(node)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fill := nodeReadCacheQuery
	if embeddings {
		fill = nodeReadCacheFull
	}
	for _, node := range loaded {
		b.cacheFillNode(gen, node, fill, sourceTs)
	}
	return result, nil
}

// HasLabelBatch checks label membership for a batch of node IDs using the label index.
// This avoids decoding node records and is significantly faster for large batches.
func (b *BadgerEngine) HasLabelBatch(ids []NodeID, label string) (map[NodeID]bool, error) {
	// This context-free owner has no request cancellation; its read capture
	// shares the synchronous operation's lifetime.

	if len(ids) == 0 {
		return make(map[NodeID]bool), nil
	}

	var states map[NodeID]bufferedEntityState
	result := make(map[NodeID]bool, len(ids))
	err := b.withReadView(context.Background(), func(w *WriteBehindBuffer) {
		for _, id := range ids {
			if state := w.entityStateLocked(bufferedNodeEntity, string(id), bufferedReadVisibility{engine: b, visibility: storedRead}); state.found {
				if states == nil {
					states = make(map[NodeID]bufferedEntityState)
				}
				states[id] = state
			}
		}
	}, func(txn *badger.Txn) error {
		for _, id := range ids {
			if state, found := states[id]; found {
				if !state.deleted && hasLabel(state.node.Labels, label) {
					result[id] = true
				}
				continue
			}
			if id == "" {
				continue
			}
			key := b.labelIndexKeyStringLookup(label, id)
			if key == nil {
				continue
			}
			_, err := txn.Get(key)
			if err == nil {
				result[id] = true
				continue
			}
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			return err
		}
		return nil
	}, readViewOptions{scopeKind: readNodeIDsScope, nodeIDs: ids})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// ReadAdjacentEdges answers one adjacent-edge request from the engine's
// current view: the node's relationships in the requested direction, of the
// requested types, as full relationships or as headers, whichever the request
// asks for.
//
// On a hot path the per-node adjacency cache short-circuits the Badger
// iterator entirely; a miss falls back to a single view transaction for every
// direction the request lists. An entry of another type is rejected from the
// adjacency value before its relationship is read or allocated.
func (b *BadgerEngine) ReadAdjacentEdges(ctx context.Context, request AdjacentEdgeRead) ([]*Edge, error) {
	return b.readAdjacentEdges(ctx, request, visibleRead)
}

// ReadStoredAdjacentEdges is ReadAdjacentEdges over the physically stored
// relationships, the hidden bodies an integrity read needs included
// (StoredEntityReader).
func (b *BadgerEngine) ReadStoredAdjacentEdges(ctx context.Context, request AdjacentEdgeRead) ([]*Edge, error) {
	return b.readAdjacentEdges(ctx, request, storedRead)
}

// readAdjacentEdges is the engine's one adjacency kernel: it answers a between
// bounded directional request from the between index and unbounded directions from the native
// adjacency capture.
func (b *BadgerEngine) readAdjacentEdges(ctx context.Context, request AdjacentEdgeRead, v readVisibility) ([]*Edge, error) {
	if err := request.validate(); err != nil {
		return nil, err
	}
	if request.Other != "" {
		if request.Direction == AdjacentBoth {
			return readBothAdjacentEdges(ctx, request, func(half AdjacentEdgeRead) ([]*Edge, error) {
				return b.readAdjacentEdges(ctx, half, v)
			})
		}
		if request.Direction == AdjacentIncoming {
			request.Node, request.Other = request.Other, request.Node
		}
		request.Direction = AdjacentBetween
	}
	if request.Direction == AdjacentBetween {
		return b.readAdjacentEdgesBetween(ctx, request, v)
	}
	if request.Headers {
		// A header request is answered from the adjacency values; a read-time
		// visibility filter or an overlay state the values cannot describe
		// falls through to the full read, whose records decide visibility and
		// whose relationships are a valid answer to a header request.
		if edges, answered, err := b.readAdjacentEdgeHeaders(ctx, request, v); err != nil || answered {
			return edges, err
		}
		// The values cannot list the request faithfully, so the record read decides
		// and its relationships are the answer to the header request.
		request.Headers = false
	}
	reader, err := b.captureAdjacencyReader(ctx, request, v)
	if err != nil {
		return nil, err
	}
	if reader.view != nil {
		defer reader.view.Close()
		if observe := adjacencyReadCaptureObserver.Load(); observe != nil {
			(*observe)(b)
		}
	}
	// The request's direction selects the side it lists: a one-direction read
	// returns that side, and a both-direction read combines the outgoing
	// relationships with the incoming ones exactly once.
	first, err := reader.read(ctx, request.Direction != AdjacentIncoming)
	if err != nil {
		return nil, err
	}
	if request.Direction != AdjacentBoth {
		return first, nil
	}
	incoming, err := reader.read(ctx, false)
	if err != nil {
		return nil, err
	}
	if reader.view != nil {
		reader.view.Close()
	}
	return combineAdjacentEdgeHalves(ctx, request.Node, first, incoming)
}

// materializeAdjEdges resolves a list of EdgeIDs to live *Edge bodies by
// hitting the edge body cache first, then falling back to a one-shot view
// transaction for any IDs that miss. It is the body-materialization kernel of
// the adjacency-cache fast path, so it visits the IDs under the caller's own
// context: a canceled read retires before it decodes the rest, returns the
// caller's error and no edges, and never fills the edge cache afterwards.
func (b *BadgerEngine) materializeAdjEdges(ctx context.Context, ids []EdgeID, v readVisibility) ([]*Edge, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	nowNanos := DecayScoringTime()
	out := make([]*Edge, 0, len(ids))
	var miss []EdgeID
	var cancel bulkReadCancellation
	for _, id := range ids {
		if err := cancel.check(ctx); err != nil {
			return nil, err
		}
		if cached, ok := b.cacheLoadEdge(id); ok {
			if b.filterEntityByDecay(v, cached, nowNanos) {
				continue
			}
			out = append(out, cached)
			continue
		}
		miss = append(miss, id)
	}
	if len(miss) == 0 {
		return out, nil
	}
	gen := b.edgeCacheGen.current()
	err := b.withView(func(txn *badger.Txn) error {
		for _, id := range miss {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			item, err := txn.Get(edgeKey(id))
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			var edge *Edge
			if err := item.Value(func(val []byte) error {
				var decodeErr error
				edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(id), val, id)
				return decodeErr
			}); err != nil {
				return err
			}
			b.cacheFillEdgeAtVersion(gen, edge, item.Version(), txn.ReadTs())
			if b.filterEntityByDecay(v, edge, nowNanos) {
				continue
			}
			out = append(out, edge)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// collectEdgesByIndexPrefix iterates the outgoing/incoming edge index under
// prefix. Returns the live (non-decayed) edges AND the ordered EdgeID list
// the caller should hand to the adjacency cache. The ID list is the
// authoritative cache value — using it on subsequent reads lets us skip the
// Badger iterator entirely.
//
// Edge bodies are looked up in the per-engine edge cache before falling
// back to a Badger Txn.Get. The cache turns BFS-style traversals (which
// revisit a small set of edges thousands of times per request) into
// memory-bound work after the first encounter. edgeGen is the edge cache's
// generation captured before txn was opened (cacheGeneration).
//
// types is the request's type set. An entry whose value names another type is
// rejected before its relationship is read, so the unrelated part of a node's
// adjacency costs one value comparison and no allocation. For one type,
// ids contains only that type's committed IDs, including decayed edges.
// Untyped and multi-type reads retain the complete directional list.
func (b *BadgerEngine) collectEdgesByIndexPrefix(txn *badger.Txn, prefix []byte, nowNanos int64, edgeGen uint64, v readVisibility, types []string) ([]*Edge, []EdgeID, error) {
	it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer it.Close()

	var edges []*Edge
	var ids []EdgeID
	for it.Rewind(); it.Valid(); it.Next() {
		edgeNum, ok := extractEdgeNumIDFromOutgoingKey(it.Item().KeyCopy(nil))
		if !ok {
			continue
		}
		edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum)
		if !ok {
			continue
		}
		if len(types) != 1 {
			ids = append(ids, edgeID)
		}

		if len(types) > 0 {
			rejected := false
			_ = it.Item().Value(func(value []byte) error {
				matched, known := adjacencyEntryTypeMatches(value, types)
				rejected = known && !matched
				return nil
			})
			if rejected {
				continue
			}
		}
		edge, err := b.readIndexedEdgeInTxn(txn, edgeID, edgeGen)
		if err != nil {
			return nil, nil, err
		}
		if len(types) == 1 && edge != nil && edge.Type == types[0] {
			ids = append(ids, edgeID)
		}
		if edge == nil || b.filterEntityByDecay(v, edge, nowNanos) {
			continue
		}
		if len(types) > 0 && !adjacentTypesAdmit(types, edge.Type) {
			continue
		}
		edges = append(edges, edge)
	}
	return edges, ids, nil
}

// readAdjacentEdgeHeaders answers a header request from the adjacency entries'
// values, each a copy of the relationship record's compact header
// (adjacencyValueFromRecord). answered is false when the request must be
// answered from relationship records instead: a between read, a read-time
// visibility filter, or an engine state in which the values cannot list the
// node's relationships faithfully. An entry of another type is rejected from
// its value alone, so an unrelated relationship is neither decoded nor
// hydrated.
func (b *BadgerEngine) readAdjacentEdgeHeaders(ctx context.Context, request AdjacentEdgeRead, v readVisibility) ([]*Edge, bool, error) {
	// ctx is the caller's read context: it owns admission and the read capture,
	// so a canceled traversal never answers with a header set.
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	if request.Direction == AdjacentBetween {
		return nil, false, nil
	}
	if err := b.pendingNamespaceConflict(namespaceForNodeID(request.Node)); err != nil {
		return nil, true, err
	}
	if request.Node == "" {
		return nil, true, ErrInvalidID
	}
	if b.visibilityFiltered() {
		return nil, false, nil
	}
	outgoingRequest, incomingRequest := request.halves()
	wantOut := request.Direction != AdjacentIncoming
	wantIn := request.Direction != AdjacentOutgoing
	if b.writeBehind == nil {
		// A one-direction request lists that side; a both-direction request
		// lists the outgoing relationships and then the incoming ones.
		if request.Direction != AdjacentBoth {
			read, err := b.adjacentEdgeHeadersCommitted(ctx, request)
			return read, true, err
		}
		outgoing, err := b.adjacentEdgeHeadersCommitted(ctx, outgoingRequest)
		if err != nil {
			return nil, true, err
		}
		incoming, err := b.adjacentEdgeHeadersCommitted(ctx, incomingRequest)
		if err != nil {
			return nil, true, err
		}
		combined, err := combineAdjacentEdgeHalves(ctx, request.Node, outgoing, incoming)
		return combined, true, err
	}

	// Fold the write-behind overlay into the header list so a node's
	// unnamed-relationship expansion sees acknowledged-but-unflushed edges
	// (PR #1043 read-overlay parity; monster retest part 1).
	type adjacencyOverlay struct {
		live       []*Edge
		suppressed map[EdgeID]struct{}
		deleted    bool
	}
	var outOverlay, inOverlay adjacencyOverlay
	var captureErr error
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) {
		if wantOut {
			pendingAdjacency, readErr := b.readBufferedEntities(ctx, w, v, bufferedEntityRead{kind: bufferedAdjacency, source: request.Node, outgoing: true})
			if readErr != nil {
				captureErr = readErr
				return
			}
			outOverlay = adjacencyOverlay{live: pendingAdjacency.edges, suppressed: pendingAdjacency.suppressed, deleted: pendingAdjacency.sourceDeleted}
		}
		if wantIn {
			pendingAdjacency, readErr := b.readBufferedEntities(ctx, w, v, bufferedEntityRead{kind: bufferedAdjacency, source: request.Node, outgoing: false})
			if readErr != nil {
				captureErr = readErr
				return
			}
			inOverlay = adjacencyOverlay{live: pendingAdjacency.edges, suppressed: pendingAdjacency.suppressed, deleted: pendingAdjacency.sourceDeleted}
		}
	}, readViewOptions{scope: namespaceForNodeID(request.Node)})
	if err != nil {
		return nil, true, err
	}
	if captureErr != nil {
		view.Close()
		return nil, true, captureErr
	}
	defer view.Close()
	read := func(directionRequest AdjacentEdgeRead, overlay adjacencyOverlay, wanted bool) ([]*Edge, error) {
		if !wanted || overlay.deleted {
			return nil, nil
		}
		committed, err := b.adjacentEdgeHeadersCommitted(ctx, directionRequest, view.withView)
		if err != nil {
			return nil, err
		}
		if len(overlay.suppressed) > 0 {
			filtered := committed[:0]
			for _, edge := range committed {
				if _, hidden := overlay.suppressed[edge.ID]; hidden {
					continue
				}
				filtered = append(filtered, edge)
			}
			committed = filtered
		}
		for _, edge := range overlay.live {
			if !directionRequest.admits(edge) {
				continue
			}
			// This request promises ID/type/endpoints, not properties. Do not
			// let a header expose the overlay's retained property map.
			committed = append(committed, directionRequest.header(edge))
		}
		return committed, nil
	}
	firstRequest, firstOverlay, firstWanted := outgoingRequest, outOverlay, wantOut
	if request.Direction == AdjacentIncoming {
		firstRequest, firstOverlay, firstWanted = incomingRequest, inOverlay, wantIn
	}
	first, err := read(firstRequest, firstOverlay, firstWanted)
	if err != nil {
		return nil, true, err
	}
	if request.Direction != AdjacentBoth {
		return first, true, nil
	}
	incoming, err := read(incomingRequest, inOverlay, wantIn)
	if err != nil {
		return nil, true, err
	}
	combined, err := combineAdjacentEdgeHalves(ctx, request.Node, first, incoming)
	return combined, true, err
}

// adjacentEdgeHeadersCommitted reads the request's adjacency entries through
// the supplied view, or a fresh one, and returns the relationships their
// values describe.
func (b *BadgerEngine) adjacentEdgeHeadersCommitted(ctx context.Context, request AdjacentEdgeRead, views ...func(context.Context, func(*badger.Txn) error) error) ([]*Edge, error) {
	edgeGen := b.edgeCacheGen.current()
	var edges []*Edge
	read := func(txn *badger.Txn) error {
		var err error
		edges, err = b.readAdjacentEdgeHeadersInTxn(ctx, txn, request, request.Direction != AdjacentIncoming, edgeGen)
		return err
	}
	if len(views) > 0 {
		runErr := views[0](ctx, read)
		return edges, runErr
	}
	runErr := b.withView(read)
	return edges, runErr
}

func (b *BadgerEngine) readAdjacentEdgeHeadersInTxn(ctx context.Context, txn *badger.Txn, request AdjacentEdgeRead, outgoing bool, edgeGen uint64) ([]*Edge, error) {
	nodeNum, ok := b.idDict.lookupNodeNumID(request.Node)
	if !ok {
		return nil, nil
	}
	prefix := incomingIndexPrefix(nodeNum)
	if outgoing {
		prefix = outgoingIndexPrefix(nodeNum)
	}
	var edges []*Edge
	var cancel bulkReadCancellation
	visit := func(item *badger.Item, edgeID EdgeID) error {
		if len(request.Types) > 0 {
			decided := false
			_ = item.Value(func(value []byte) error {
				matched, known := adjacencyEntryTypeMatches(value, request.Types)
				decided = known && !matched
				return nil
			})
			if decided {
				return nil
			}
		}
		// A value that can't be read is treated as absent: the record
		// answers instead.
		var header *Edge
		_ = item.Value(func(value []byte) error {
			header = b.decodeAdjacencyHeader(edgeID, value)
			return nil
		})
		if header != nil {
			if request.admits(header) {
				edges = append(edges, header)
			}
			return nil
		}
		edge, err := b.readIndexedEdgeInTxn(txn, edgeID, edgeGen)
		if err != nil {
			return err
		}
		if request.admits(edge) {
			edges = append(edges, request.header(edge))
		}
		return nil
	}
	gen := b.adjCacheGen.current()
	if len(request.Types) == 1 {
		key := typedAdjacencyKey{request.Node, outgoing, request.Types[0]}
		// Prefer ordered point reads for a selective posting. Large postings
		// use the existing sequential iterator rather than one seek per edge.
		if ids, hit := b.typedAdjCacheLoad(key, txn.ReadTs()); hit && len(ids) <= snapshotAdjacencyCacheMaxEdgeIDs {
			for _, id := range ids {
				if err := cancel.check(ctx); err != nil {
					return nil, err
				}
				num, ok := b.idDict.lookupEdgeNumID(id)
				if !ok {
					continue
				}
				key := incomingIndexKey(nodeNum, num)
				if outgoing {
					key = outgoingIndexKey(nodeNum, num)
				}
				item, err := txn.Get(key)
				if errors.Is(err, badger.ErrKeyNotFound) {
					continue
				}
				if err != nil {
					return nil, err
				}
				if err := visit(item, id); err != nil {
					return nil, err
				}
			}
			return edges, nil
		}
	}
	it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		if err := cancel.check(ctx); err != nil {
			return nil, err
		}
		item := it.Item()
		edgeNum, ok := extractEdgeNumIDFromOutgoingKey(item.Key())
		if !ok {
			continue
		}
		edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum)
		if !ok {
			continue
		}
		if err := visit(item, edgeID); err != nil {
			return nil, err
		}
	}
	// A transaction can restrict the far endpoint. That subset may use a
	// full posting but must never replace it or seed an incomplete one.
	if request.Other == "" && len(request.Types) == 1 && len(edges) <= snapshotAdjacencyCacheMaxEdgeIDs {
		ids := make([]EdgeID, len(edges))
		for i, edge := range edges {
			ids[i] = edge.ID
		}
		b.adjCacheStore(gen, request.Node, ids, txn.ReadTs(), outgoing, request.Types...)
	}
	return edges, nil
}

// decodeAdjacencyHeader returns the relationship, without properties, that an
// adjacency entry value (adjacencyValueFromRecord) describes, or nil when the
// value is empty, can't be decoded, or names an endpoint the ID dictionary
// doesn't know.
func (b *BadgerEngine) decodeAdjacencyHeader(edgeID EdgeID, value []byte) *Edge {
	edge := new(Edge)
	startNum, endNum, _, err := decodeEdgeCompactHeaderInto(value, edgeFormatCompactV2, edge)
	if err != nil {
		return nil
	}
	start, startKnown := b.idDict.lookupNodeIDByNum(startNum)
	end, endKnown := b.idDict.lookupNodeIDByNum(endNum)
	if !startKnown || !endKnown {
		return nil
	}
	edge.ID, edge.StartNode, edge.EndNode = edgeID, start, end
	return edge
}

// adjacentSnapshotHeadersInTxn lists nodeID's adjacency entries in direction
// from txn as a pinned read may use them. An entry's header is usable only when
// the relationship's MVCC head in that same view is live and not newer than the
// read version, so a later write cannot have changed the relationship's type,
// endpoints or existence since it. decided reports that the current header was
// usable, which makes its type the relationship's type at the read version —
// including when that type is not one the request lists.
func (b *BadgerEngine) adjacentSnapshotHeadersInTxn(ctx context.Context, txn *badger.Txn, request AdjacentEdgeRead, version MVCCVersion) (headers map[EdgeID]*Edge, decided map[EdgeID]struct{}, err error) {
	nodeNum, ok := b.idDict.lookupNodeNumID(request.Node)
	if !ok {
		return nil, nil, nil
	}
	prefix := incomingIndexPrefix(nodeNum)
	if request.Direction != AdjacentIncoming {
		prefix = outgoingIndexPrefix(nodeNum)
	}
	it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer it.Close()
	var cancellation bulkReadCancellation
	for it.Rewind(); it.Valid(); it.Next() {
		if err := cancellation.check(ctx); err != nil {
			return nil, nil, err
		}
		item := it.Item()
		edgeNum, ok := extractEdgeNumIDFromOutgoingKey(item.Key())
		if !ok {
			continue
		}
		edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum)
		if !ok {
			continue
		}
		head, err := b.loadEdgeMVCCHeadInTxn(txn, edgeID)
		if err != nil || head.Tombstoned || version.Compare(head.Version) < 0 {
			continue
		}

		matched, known := false, false
		_ = item.Value(func(value []byte) error {
			matched, known = adjacencyEntryTypeMatches(value, request.Types)
			return nil
		})
		if len(request.Types) > 0 && known && !matched {
			if decided == nil {
				decided = make(map[EdgeID]struct{})
			}
			decided[edgeID] = struct{}{}
			continue
		}
		var header *Edge
		_ = item.Value(func(value []byte) error {
			header = b.decodeAdjacencyHeader(edgeID, value)
			return nil
		})
		if header == nil {
			continue
		}
		if !request.admits(header) {
			if decided == nil {
				decided = make(map[EdgeID]struct{})
			}
			decided[edgeID] = struct{}{}
			continue
		}
		if headers == nil {
			headers = make(map[EdgeID]*Edge)
		}
		headers[edgeID] = header
	}
	return headers, decided, ctx.Err()
}

// readIndexedEdgeInTxn returns the relationship an adjacency entry names: the
// cached one, else its stored record, which is then cached unless the edge
// cache was written since gen, captured before txn was opened. A missing
// record returns nil; other read or decode errors are returned.
func (b *BadgerEngine) readIndexedEdgeInTxn(txn *badger.Txn, edgeID EdgeID, gen uint64) (*Edge, error) {
	if cached, ok := b.cacheLoadEdgeForRead(edgeID, txn.ReadTs()); ok && b.writeBehind == nil {
		return cached, nil
	}
	item, err := txn.Get(edgeKey(edgeID))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if cached, ok := b.cacheLoadEdgeAtVersion(edgeID, item.Version()); ok {
		return cached, nil
	}
	var edge *Edge
	if err := item.Value(func(val []byte) error {
		var decodeErr error
		edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), val, edgeID)
		return decodeErr
	}); err != nil {
		return nil, err
	}
	b.cacheFillEdgeAtVersion(gen, edge, item.Version(), txn.ReadTs())
	return edge, nil
}

// readAdjacentEdgesBetween answers a between request: the relationships
// directed from the request's node to its Other. One requested type selects the
// between index's typed rows directly; a type set filters the pair's
// relationships afterwards. A stored read (hidden bodies included) reads the
// stored outgoing adjacency, because the between index serves the visible view.
func (b *BadgerEngine) readAdjacentEdgesBetween(ctx context.Context, request AdjacentEdgeRead, v readVisibility) ([]*Edge, error) {
	startID, endID := request.Node, request.Other
	if err := b.pendingReadConflict(readNodePairScope, "", []NodeID{startID, endID}, ctx); err != nil {
		return nil, err
	}

	if startID == "" || endID == "" {
		return nil, ErrInvalidID
	}

	if v != visibleRead {
		outgoing := request
		outgoing.Direction = AdjacentOutgoing
		// The stored adjacency owner lists one side; the original request
		// below applies the pair predicate without re-entering pair routing.
		outgoing.Other = ""
		edges, err := b.readAdjacentEdges(ctx, outgoing, v)
		if err != nil {
			return nil, err
		}
		return filterAdjacentBetween(ctx, request, edges)
	}

	edgeType := ""
	if len(request.Types) == 1 {
		edgeType = request.Types[0]
	}
	var result []*Edge
	if b.writeBehind != nil {
		// A buffered endpoint delete hides all committed between rows; a
		// buffered delete of a between edge hides that row; buffered live
		// edges between the pair are appended (PR #1043 read-overlay
		// parity, MERGE identity reads).
		var live []*Edge
		var suppressed map[EdgeID]struct{}
		var sourceDeleted, targetDeleted bool
		var captureErr error
		view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) {
			pendingBetween, err := b.readBufferedEntities(ctx, w, visibleRead, bufferedEntityRead{kind: bufferedBetween, source: startID, target: endID})
			if err != nil {
				captureErr = err
				return
			}
			live, suppressed, sourceDeleted, targetDeleted = pendingBetween.edges, pendingBetween.suppressed, pendingBetween.sourceDeleted, pendingBetween.targetDeleted
		}, readViewOptions{scope: namespaceForNodeID(startID)})
		if err != nil {
			return nil, err
		}
		if captureErr != nil {
			view.Close()
			return nil, captureErr
		}
		defer view.Close()
		if sourceDeleted || targetDeleted {
			return nil, nil
		}
		committed, err := b.committedEdgesBetween(ctx, startID, endID, edgeType, view.withView)
		if err != nil {
			return nil, err
		}
		var cancel bulkReadCancellation
		for _, edge := range committed {
			if err := cancel.check(ctx); err != nil {
				return nil, err
			}
			if _, dead := suppressed[edge.ID]; dead {
				continue
			}
			if !adjacentTypesAdmit(request.Types, edge.Type) {
				continue
			}
			result = append(result, request.header(edge))
		}
		for _, edge := range live {
			if err := cancel.check(ctx); err != nil {
				return nil, err
			}
			if !adjacentTypesAdmit(request.Types, edge.Type) {
				continue
			}
			// The overlay retains e until replay. Detach its properties as well
			// as its header before a mutable caller can observe the result.
			result = append(result, request.header(copyEdge(edge)))
		}
		return result, nil
	}
	committed, err := b.committedEdgesBetween(ctx, startID, endID, edgeType)
	if err != nil {
		return nil, err
	}
	if len(request.Types) == 0 && !request.Headers {
		return committed, nil
	}
	return filterAdjacentBetween(ctx, request, committed)
}

// filterAdjacentBetween keeps the pair's relationships the request lists, in
// the detail it asks for.
func filterAdjacentBetween(ctx context.Context, request AdjacentEdgeRead, edges []*Edge) ([]*Edge, error) {
	var cancel bulkReadCancellation
	filtered := edges[:0]
	for _, edge := range edges {
		if err := cancel.check(ctx); err != nil {
			return nil, err
		}
		if !request.admits(edge) {
			continue
		}
		filtered = append(filtered, request.header(edge))
	}
	return filtered, nil
}

// committedEdgesBetween is the committed between-index read, set index first
// with the legacy outgoing fallback and self-heal.
func (b *BadgerEngine) committedEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, views ...func(context.Context, func(*badger.Txn) error) error) ([]*Edge, error) {
	result, err := b.edgesBetweenFromSetIndex(ctx, startID, endID, edgeType, views...)
	if err != nil {
		return nil, err
	}
	if len(result) > 0 {
		return result, nil
	}

	result, err = b.edgesBetweenFromLegacyOutgoingIndex(ctx, startID, endID, edgeType, views...)
	if err != nil {
		return nil, err
	}
	if len(result) > 0 {
		_ = b.selfHealEdgeBetweenIndexes(ctx, result)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	return result, nil
}

// GetEdgeBetween returns an edge between two nodes with the given type. A
// missing relationship is (nil, nil); the caller's context owns admission and
// the point read's materialization.
func (b *BadgerEngine) GetEdgeBetween(ctx context.Context, source, target NodeID, edgeType string) (*Edge, error) {
	// The caller's request owns this read: a cancelled or expired request
	// resolves no relationship, whichever index answers it.
	if err := b.pendingReadConflict(readNodePairScope, "", []NodeID{source, target}, ctx); err != nil {
		return nil, err
	}

	if source == "" || target == "" {
		return nil, nil
	}
	if b.writeBehind == nil {
		return b.committedEdgeBetween(ctx, source, target, edgeType)
	}
	// A buffered endpoint delete hides the committed row; a buffered delete
	// of the edge hides it; a buffered live edge of the type wins.
	var live []*Edge
	var suppressed map[EdgeID]struct{}
	var sourceDeleted, targetDeleted bool
	var captureErr error
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) {
		pendingBetween, err := b.readBufferedEntities(ctx, w, visibleRead, bufferedEntityRead{kind: bufferedBetween, source: source, target: target})
		if err != nil {
			captureErr = err
			return
		}
		live, suppressed, sourceDeleted, targetDeleted = pendingBetween.edges, pendingBetween.suppressed, pendingBetween.sourceDeleted, pendingBetween.targetDeleted
	}, readViewOptions{scope: namespaceForNodeID(source)})
	if err != nil {
		return nil, err
	}
	if captureErr != nil {
		view.Close()
		return nil, captureErr
	}
	defer view.Close()
	if sourceDeleted || targetDeleted {
		return nil, nil
	}
	committed, err := b.committedEdgeBetween(ctx, source, target, edgeType, view.withView)
	if err != nil {
		return nil, err
	}
	if committed != nil {
		if _, dead := suppressed[committed.ID]; !dead {
			return committed, nil
		}
	}
	for _, e := range live {
		if edgeType != "" && e.Type != edgeType {
			continue
		}
		return copyEdge(e), nil
	}
	return nil, nil
}

// committedEdgeBetween is the committed between-index read for one edge. The
// fallback scans keep their existing order; a lookup failure is reported only
// when no lookup answers, so a canceled or closed read is never mistaken for a
// missing relationship.
func (b *BadgerEngine) committedEdgeBetween(ctx context.Context, source, target NodeID, edgeType string, views ...func(context.Context, func(*badger.Txn) error) error) (*Edge, error) {
	var firstErr error
	if edgeType != "" {
		edge, err := b.edgeBetweenFromHeadIndex(ctx, source, target, edgeType, views...)
		if err != nil {
			b.log.Warn("edge-between head lookup failed; falling back to set/legacy scan",
				"subsystem", "edge_between_index",
			)
			firstErr = err
		}
		if edge != nil {
			return edge, nil
		}
	}

	indexed, err := b.edgesBetweenFromSetIndex(ctx, source, target, edgeType, views...)
	if err == nil && len(indexed) > 0 {
		_ = b.selfHealEdgeBetweenIndexes(ctx, indexed[:1])
		return indexed[0], nil
	}
	if err != nil && firstErr == nil {
		firstErr = err
	}

	legacy, err := b.edgesBetweenFromLegacyOutgoingIndex(ctx, source, target, edgeType, views...)
	if err == nil && len(legacy) > 0 {
		_ = b.selfHealEdgeBetweenIndexes(ctx, legacy)
		return legacy[0], nil
	}
	if err != nil && firstErr == nil {
		firstErr = err
	}

	return nil, firstErr
}

// edgeBetweenFromHeadIndex loads the typed common-case lookup without scanning.
func (b *BadgerEngine) edgeBetweenFromHeadIndex(ctx context.Context, source, target NodeID, edgeType string, views ...func(context.Context, func(*badger.Txn) error) error) (*Edge, error) {
	sourceNum, sourceOK := b.idDict.lookupNodeNumID(source)
	targetNum, targetOK := b.idDict.lookupNodeNumID(target)
	if !sourceOK || !targetOK {
		return nil, nil // no numID ever allocated — no index entry can exist
	}
	var result *Edge
	read := func(txn *badger.Txn) error {
		headKey := edgeBetweenHeadKey(sourceNum, targetNum, edgeType)
		checkTombstones := b.decayEnabled && !b.revealAll.Load()
		if checkTombstones && hasIndexTombstone(txn, headKey) {
			return nil
		}
		item, err := txn.Get(headKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		var edgeID EdgeID
		if err := item.Value(func(val []byte) error {
			edgeID = EdgeID(append([]byte(nil), val...))
			return nil
		}); err != nil {
			return err
		}
		edgeNum, edgeOK := b.idDict.lookupEdgeNumID(edgeID)
		if edgeOK && checkTombstones && hasIndexTombstone(txn, edgeBetweenIndexKey(sourceNum, targetNum, edgeType, edgeNum)) {
			return nil
		}
		edge, err := b.edgeFromTxn(txn, edgeID)
		if err != nil {
			return fmt.Errorf("load edge-between head edge %q: %w", edgeID, err)
		}
		if b.filterEntityByDecay(visibleRead, edge, DecayScoringTime()) {
			return nil
		}
		if edgeMatchesBetween(edge, source, target, edgeType) {
			result = edge
		}
		return nil
	}
	var err error
	if len(views) > 0 {
		err = views[0](ctx, read)
	} else {
		err = b.withView(read)
	}
	return result, err
}

// edgesBetweenFromSetIndex scans the exact relationship set index.
// Keys use 8-byte numeric IDs so we resolve start/end via the id dict
// before scanning. Each entry's VALUE carries the string edge ID, which
// saves a reverse-dict lookup for the scan payload.
func (b *BadgerEngine) edgesBetweenFromSetIndex(ctx context.Context, startID, endID NodeID, edgeType string, views ...func(context.Context, func(*badger.Txn) error) error) ([]*Edge, error) {
	startNum, sOK := b.idDict.lookupNodeNumID(startID)
	endNum, eOK := b.idDict.lookupNodeNumID(endID)
	if !sOK || !eOK {
		return nil, nil
	}
	var result []*Edge
	read := func(txn *badger.Txn) error {
		prefix := edgeBetweenIndexPrefix(startNum, endNum)
		if edgeType != "" {
			prefix = typedEdgeBetweenIndexPrefix(startNum, endNum, edgeType)
		}
		checkTombstones := b.decayEnabled && !b.revealAll.Load()
		nowNanos := DecayScoringTime()
		opts := badgerIteratorOptions()
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()

		var cancel bulkReadCancellation
		for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			indexKey := it.Item().Key()
			if checkTombstones && hasIndexTombstone(txn, indexKey) {
				continue
			}
			var edgeID EdgeID
			if err := it.Item().Value(func(val []byte) error {
				edgeID = EdgeID(append([]byte(nil), val...))
				return nil
			}); err != nil {
				return err
			}
			if edgeID == "" {
				continue
			}
			edge, err := b.edgeFromTxn(txn, edgeID)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if !edgeMatchesBetween(edge, startID, endID, edgeType) || b.filterEntityByDecay(visibleRead, edge, nowNanos) {
				continue
			}
			result = append(result, edge)
		}
		return nil
	}
	var err error
	if len(views) > 0 {
		err = views[0](ctx, read)
	} else {
		err = b.withView(read)
	}
	return result, err
}

// edgesBetweenFromLegacyOutgoingIndex finds the edges from startID to endID
// through the adjacency indexes, for pairs the edge-between index doesn't list
// (stores that predate it, or a drifted ready marker). Every such edge is in
// both the start node's outgoing and the end node's incoming adjacency, so the
// two are walked in lockstep and the one exhausted first holds every candidate:
// the cost is the smaller endpoint degree, not the start node's. A MERGE of a
// new relationship from a hub with thousands of edges to a fresh node misses
// the between index every time, and walking the hub's outgoing edges made a
// bulk load quadratic in the hub's degree.
func (b *BadgerEngine) edgesBetweenFromLegacyOutgoingIndex(ctx context.Context, startID, endID NodeID, edgeType string, views ...func(context.Context, func(*badger.Txn) error) error) ([]*Edge, error) {
	outPrefix := b.outgoingIndexPrefixString(startID)
	inPrefix := b.incomingIndexPrefixString(endID)
	if outPrefix == nil || inPrefix == nil {
		return nil, nil
	}
	var result []*Edge
	read := func(txn *badger.Txn) error {
		checkTombstones := b.decayEnabled && !b.revealAll.Load()
		nowNanos := DecayScoringTime()
		outIt := txn.NewIterator(badgerPrefixIteratorOptions(outPrefix))
		defer outIt.Close()
		inIt := txn.NewIterator(badgerPrefixIteratorOptions(inPrefix))
		defer inIt.Close()
		var outKeys, inKeys [][]byte
		outIt.Rewind()
		inIt.Rewind()
		var candidates [][]byte
		var walkCancel bulkReadCancellation
		for candidates == nil {
			if err := walkCancel.check(ctx); err != nil {
				return err
			}
			if !outIt.ValidForPrefix(outPrefix) {
				candidates = outKeys
				break
			}
			if !inIt.ValidForPrefix(inPrefix) {
				candidates = inKeys
				break
			}
			outKeys = append(outKeys, outIt.Item().KeyCopy(nil))
			inKeys = append(inKeys, inIt.Item().KeyCopy(nil))
			outIt.Next()
			inIt.Next()
		}
		var cancel bulkReadCancellation
		for _, indexKey := range candidates {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			if checkTombstones && hasIndexTombstone(txn, indexKey) {
				continue
			}
			edgeNum, ok := extractEdgeNumIDFromOutgoingKey(indexKey)
			if !ok {
				continue
			}
			edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum)
			if !ok {
				continue
			}
			edge, err := b.edgeFromTxn(txn, edgeID)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if !edgeMatchesBetween(edge, startID, endID, edgeType) || b.filterEntityByDecay(visibleRead, edge, nowNanos) {
				continue
			}
			result = append(result, edge)
		}
		return nil
	}
	var err error
	if len(views) > 0 {
		err = views[0](ctx, read)
	} else {
		err = b.withView(read)
	}
	return result, err
}

// selfHealEdgeBetweenIndexes repairs lookup indexes discovered through a
// fallback read, preventing ready-marker drift from becoming a correctness bug.
// betweenSelfHealHook lets storage tests interpose between a fallback read
// and the self-heal it starts; production leaves it nil.
var (
	betweenSelfHealHook   func()
	betweenSelfHealHookMu sync.RWMutex
)

func setBetweenSelfHealHook(hook func()) (restore func()) {
	betweenSelfHealHookMu.Lock()
	previous := betweenSelfHealHook
	betweenSelfHealHook = hook
	betweenSelfHealHookMu.Unlock()
	return func() {
		betweenSelfHealHookMu.Lock()
		betweenSelfHealHook = previous
		betweenSelfHealHookMu.Unlock()
	}
}

// Author: storage-format-owners lane (Codex), 1 November 2026.
// The synchronous repair belongs to its discovering read, through write admission.
func (b *BadgerEngine) selfHealEdgeBetweenIndexes(ctx context.Context, edges []*Edge) error {
	if len(edges) > edgeBetweenSelfHealMaxEdges {
		edges = edges[:edgeBetweenSelfHealMaxEdges]
	}
	betweenSelfHealHookMu.RLock()
	hook := betweenSelfHealHook
	betweenSelfHealHookMu.RUnlock()
	if hook != nil {
		hook()
	}
	// The fallback read ran before: a relationship may have been deleted or
	// moved since. The heal is ordered after the relationships' acknowledged
	// write-behind commits and writes only what is stored now, read again in
	// its own transaction.
	var e writtenEntities
	for _, edge := range edges {
		e.edge(edge)
	}
	err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		for _, edge := range edges {
			if edge == nil {
				continue
			}
			current, err := b.edgeFromTxn(txn, edge.ID)
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if err := b.writeEdgeBetweenIndexesInTxn(txn, current); err != nil {
				return err
			}
		}
		return nil
	}, e)
	if errors.Is(err, badger.ErrConflict) {
		b.log.Debug("edge-between index self-heal skipped after badger conflict",
			"subsystem", "edge_between_index",
		)
		return nil
	}
	return err
}

// edgeMatchesBetween rejects stale secondary-index entries before returning an
// edge from either the head, set, or legacy fallback path.
func edgeMatchesBetween(edge *Edge, startID, endID NodeID, edgeType string) bool {
	if edge == nil || edge.StartNode != startID || edge.EndNode != endID {
		return false
	}
	return edgeType == "" || edge.Type == edgeType
}

// edgeFromTxn loads an edge record while callers iterate a secondary index.
// Now a method on BadgerEngine so it can dispatch to the compact-aware
// decoder via b.decodeEdgeBody.
func (b *BadgerEngine) edgeFromTxn(txn *badger.Txn, edgeID EdgeID) (*Edge, error) {
	item, err := txn.Get(edgeKey(edgeID))
	if err != nil {
		return nil, err
	}
	var edge *Edge
	if err := item.Value(func(val []byte) error {
		var decodeErr error
		edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), val, edgeID)
		return decodeErr
	}); err != nil {
		return nil, err
	}
	return edge, nil
}

// ============================================================================
