package storage

// capturePublicationOperations snapshots listener payloads before the physical
// commit reserves their position. Derived-state publication uses its own images.
func capturePublicationOperations(n *commitNotification, ops []Operation) {
	if n == nil {
		return
	}
	n.ops = appendPublicationOperations(make([]committedEvent, 0, len(ops)), ops, n.privateImages)
}

func appendPublicationOperations(events []committedEvent, ops []Operation, private bool) []committedEvent {
	for i := range ops {
		events = append(events, captureCommittedEvent(&ops[i], private))
	}
	return events
}
