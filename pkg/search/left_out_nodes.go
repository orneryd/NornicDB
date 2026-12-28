package search

import "maps"

// leftOutNodes knows of which stored nodes the index does not have what is stored,
// although a search that scores by what is stored would find it. It is the one answer to
// that: a charge is an amount and missing after a start from saved files, and a node
// without a vector in the index may never have been refused one.
//
// It is about the content of the index, so it changes only where the content does. What
// is known of a node ends with what happens to that node, and all of it with what happens
// to the whole index: emptied, it is the zero value (emptyIndexesLocked), and a complete
// build leaves its own result and nothing older (completedLocked). So no note outlasts the
// next complete build, also when nobody tells the index that a node is gone. A build that
// begins, or fails, ends nothing: the nodes that it did not reach are as they were.
//
// It is not saved. A start takes saved files as they are only if a build made them that
// refused nothing, could read every node and applied no write (populationRecord); any other
// start with an index memory limit builds anew. Service.indexMu guards it.
type leftOutNodes struct {
	reasons map[string]leftOutReason
	// unread are the nodes that the last complete build could not read, and those that a
	// failed one after it could not.
	unread map[string]struct{}
	// offeredAll is set once a build has gone over every stored node since the index was
	// empty. Until then only the nodes that the index took count, and taken are those of
	// them of which it has no vector.
	offeredAll bool
	taken      map[string]struct{}
}

// leftOutReason is why the index does not have a node that it was offered.
type leftOutReason uint8

const (
	leftOutRefused leftOutReason = iota + 1 // an index memory limit refused its vectors
	leftOutDropped                          // the caller of RemoveNode took it out; it can be stored still
)

// noteLocked notes why the index does not have node id.
func (l *leftOutNodes) noteLocked(id string, reason leftOutReason) {
	if l.reasons == nil {
		l.reasons = make(map[string]leftOutReason)
	}
	l.reasons[id] = reason
	delete(l.unread, id)
	delete(l.taken, id)
}

// forgetLocked ends what is known of a node that the index takes, or that is gone. That
// old entries of a node go is not enough: a start that compares takes out those of a node
// that it could not read, and a refresh those of a node that it cannot read now.
func (l *leftOutNodes) forgetLocked(id string) {
	delete(l.reasons, id)
	delete(l.unread, id)
	delete(l.taken, id)
}

// scannedLocked notes the nodes that a build could not read, before it is known whether
// the build ends.
func (l *leftOutNodes) scannedLocked(unread map[string]struct{}) {
	if l.unread == nil && len(unread) > 0 {
		l.unread = make(map[string]struct{}, len(unread))
	}
	maps.Copy(l.unread, unread)
}

// completedLocked notes that a build has gone over every stored node and could not read
// unread. That is all there is to know then: whoever was left out before was taken by it,
// is one of unread, or is not stored any more.
func (l *leftOutNodes) completedLocked(unread map[string]struct{}) {
	*l = leftOutNodes{offeredAll: true, unread: unread}
}

// none reports whether the index has everything that is stored, as far as it was told.
func (l *leftOutNodes) none() bool { return l.offeredAll && len(l.reasons)+len(l.unread) == 0 }

// noteWithoutVectorLocked notes a node that the index has taken and has no vector of: it
// is taken without one, or the last one goes with the index of its property. In an index
// that was offered every node there is nothing to note. Caller holds indexMu.
func (s *Service) noteWithoutVectorLocked(id string) {
	if s.leftOut.offeredAll || s.holdsNodeVectorsLocked(id) {
		return
	}
	if s.leftOut.taken == nil {
		s.leftOut.taken = make(map[string]struct{})
	}
	s.leftOut.taken[id] = struct{}{}
}

// vectorsCountLocked reports whether a stored vector of node id is a hit for a search
// that scores by what is stored. Caller holds indexMu.
func (s *Service) vectorsCountLocked(id string) bool {
	if _, leftOut := s.leftOut.reasons[id]; leftOut {
		return false
	}
	if _, unread := s.leftOut.unread[id]; unread {
		return false
	}
	_, taken := s.leftOut.taken[id]
	return s.leftOut.offeredAll || taken || s.holdsNodeVectorsLocked(id)
}

// buildSkipped reports whether a build could not read node id and went on without it.
func (s *Service) buildSkipped(id string) bool {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	_, unread := s.leftOut.unread[id]
	return unread
}
