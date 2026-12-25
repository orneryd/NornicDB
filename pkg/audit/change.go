package audit

// Change is what a statement has changed or a request may change. It decides
// whether the line of the event is on the disk before the client has its answer,
// see Logger.answerWaits, and it is not part of the line.
//
// What a statement has changed is observed while it runs, by one owner in
// pkg/cypher (StatementRecord). What an HTTP request may change is declared where
// its route and permission are registered. Bolt, HTTP and every other caller hand
// the value on and decide nothing.
type Change uint8

const (
	// Unclassified is the zero value: nobody has said what the event may change.
	// It waits.
	Unclassified Change = iota
	// NoChange has changed nothing, or cannot.
	NoChange
	// StatementsLogged is a request whose changes are all made by statements,
	// each of which has a line of its own.
	StatementsLogged
	// DataChange changes nodes, relationships, what is derived from them, indexes,
	// constraints or types.
	DataChange
	// AdministrationChange changes users, roles, rights, databases, settings,
	// retention, or may change any of them.
	AdministrationChange
)

// answerWaits is the one place that decides which events are on the disk before
// Log returns, and so before the client has its answer. An event that changes
// nothing is only handed over; the owner flushes it at most flushInterval later.
// A change of data or schema is handed over as well, unless SyncChanges says
// that the store has it on the disk before the answer. Everything else waits for
// the flush it shares with all other callers: sign-ins, refusals, changes of
// users, roles, rights and databases, erasure, consent, and whatever is not
// classified.
func (l *Logger) answerWaits(event *Event) bool {
	if l.raisesAlert(event.Type) {
		return true
	}
	switch event.Change {
	case NoChange, StatementsLogged:
		return false
	case DataChange:
		return l.config.SyncChanges
	}
	return true
}
