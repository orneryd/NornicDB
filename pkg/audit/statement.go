package audit

import (
	"crypto/sha256"
	"encoding/hex"
)

// LogStatement records a statement attempt without placing its text, literals
// or parameters in the audit trail. Success means execution completed; an
// enclosing explicit transaction can still be rolled back later.
func (l *Logger) LogStatement(userID, username, database, statement, protocol string, write, success bool, reason string) error {
	if l == nil {
		return nil
	}
	eventType, action := EventDataRead, "statement_read"
	if write {
		eventType, action = EventDataUpdate, "statement_write"
	}
	hash := sha256.Sum256([]byte(statement))
	return l.Log(Event{
		Type:       eventType,
		UserID:     userID,
		Username:   username,
		Resource:   "database",
		ResourceID: database,
		Action:     action,
		Success:    success,
		Reason:     reason,
		Metadata: map[string]string{
			"protocol":       protocol,
			"statement_hash": hex.EncodeToString(hash[:]),
		},
	})
}
