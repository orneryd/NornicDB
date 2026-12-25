// Package audit provides compliance audit logging for NornicDB.
//
// This package implements append-only audit trails for major regulatory frameworks:
//   - GDPR Art.30: Records of processing activities
//   - GDPR Art.15: Right of access (audit trail for data subject requests)
//   - HIPAA §164.312(b): Audit controls and audit logs
//   - HIPAA §164.308(a)(1)(ii)(D): Information system activity review
//   - FISMA AU-2: Audit Events, AU-3: Content of Audit Records
//   - SOC2 CC7.2: System monitoring controls
//   - SOX §404: Internal controls over financial reporting
//
// Features:
//   - Append-only entries: the logger never changes a line, and removes only whole
//     files that are older than the retention. Anyone who may write the files can;
//     protect them, and forward them for tamper detection
//   - Structured JSON format for machine processing
//   - Real-time security alerting
//   - Compliance reporting (GDPR, HIPAA, SOC2)
//   - User activity tracking
//   - Data access logging
//   - Retention management (7 years default for SOC2)
//
// Example Usage:
//
//	// Initialize audit logger
//	config := audit.DefaultConfig()
//	config.LogPath = "/var/log/nornicdb/audit.log"
//	config.RetentionDays = 2555 // 7 years for SOC2
//
//	logger, err := audit.NewLogger(config)
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer logger.Close()
//
//	// Set up security alerting
//	logger.SetAlertCallback(func(event audit.Event) {
//		if event.Type == audit.EventBreach {
//			sendSecurityAlert(event)
//		}
//	})
//
//	// Log authentication events
//	logger.LogAuth(audit.EventLogin, "user-123", "alice",
//		"192.168.1.100", "Mozilla/5.0", true, "")
//
//	// Log data access (GDPR compliance)
//	logger.LogDataAccess("user-123", "alice", "node", "patient-456",
//		"READ", true, "PHI")
//
//	// Log GDPR erasure request
//	logger.LogErasure("user-123", "alice", "patient-789", false,
//		"Erasure request initiated")
//
//	// Generate compliance reports
//	reader := audit.NewReader(config.LogPath)
//	report, _ := reader.GenerateComplianceReport(
//		time.Now().AddDate(0, -1, 0), // Last month
//		time.Now(),
//		"Monthly Compliance Report",
//	)
//
//	fmt.Printf("Total events: %d\n", report.TotalEvents)
//	fmt.Printf("Failed logins: %d\n", report.FailedLogins)
//	fmt.Printf("GDPR erasures: %d\n", report.ErasureRequests)
//
// Event Types:
//
// Authentication:
//   - LOGIN, LOGOUT, LOGIN_FAILED, PASSWORD_CHANGE
//
// Authorization:
//   - ACCESS_DENIED, ROLE_CHANGE
//
// Data Operations (GDPR Art.15):
//   - DATA_READ, DATA_CREATE, DATA_UPDATE, DATA_DELETE, DATA_EXPORT
//
// GDPR Rights:
//   - ERASURE_REQUEST, ERASURE_COMPLETE, CONSENT_GIVEN, CONSENT_REVOKED
//
// System Events:
//   - CONFIG_CHANGE, BACKUP, RESTORE, SCHEMA_CHANGE
//
// Security:
//   - SECURITY_ALERT, BREACH_DETECTED
//
// Compliance Requirements:
//
// GDPR Art.30 (Records of Processing):
//   - Who: UserID, Username (data controller/processor)
//   - What: Resource, Action (categories of data)
//   - When: Timestamp (retention periods)
//   - Where: IPAddress (location of processing)
//   - Why: Reason (legal basis)
//
// HIPAA §164.312(b) (Audit Controls):
//   - User identification (UserID)
//   - Type of action performed (EventType, Action)
//   - Date and time (Timestamp)
//   - Source of action (IPAddress, UserAgent)
//   - Success or failure (Success, Reason)
//
// SOC2 CC7.2 (System Monitoring):
//   - Logging of security events
//   - Review of logs for anomalies
//   - Retention of logs
//   - Protection of log integrity
//
// ELI12 (Explain Like I'm 12):
//
// Think of audit logging like a security camera system for your data:
//
//  1. **Every action is recorded**: Like how security cameras record everything
//     that happens, we record every time someone reads, changes, or deletes data.
//
//  2. **Only added to**: The camera never rewrites old footage. Lock the room it
//     is stored in, and keep a copy elsewhere: whoever may write the files could
//     change or delete them.
//
//  3. **Shows who did what when**: If something goes wrong, we can look back and
//     see exactly who did what and when, like reviewing security footage.
//
//  4. **Alerts for bad stuff**: If someone tries to break in or do something
//     suspicious, the system sends an alert immediately, like a burglar alarm.
//
//  5. **Required by law**: Just like buildings need fire exits, companies that
//     handle personal data need audit logs to prove they're being careful.
//
// The audit system helps keep everyone's data safe and proves we're following the rules!
package audit

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"sync"
	"time"
)

// EventType categorizes audit events for compliance reporting.
type EventType string

const (
	// Authentication events
	EventLogin          EventType = "LOGIN"
	EventLogout         EventType = "LOGOUT"
	EventLoginFailed    EventType = "LOGIN_FAILED"
	EventPasswordChange EventType = "PASSWORD_CHANGE"

	// Authorization events
	EventAccessDenied EventType = "ACCESS_DENIED"
	EventRoleChange   EventType = "ROLE_CHANGE"

	// Data access events (GDPR Art.15 - right of access)
	EventDataRead   EventType = "DATA_READ"
	EventDataCreate EventType = "DATA_CREATE"
	EventDataUpdate EventType = "DATA_UPDATE"
	EventDataDelete EventType = "DATA_DELETE"
	EventDataExport EventType = "DATA_EXPORT"

	// Data subject rights (GDPR)
	EventErasureRequest  EventType = "ERASURE_REQUEST"
	EventErasureComplete EventType = "ERASURE_COMPLETE"
	EventConsentGiven    EventType = "CONSENT_GIVEN"
	EventConsentRevoked  EventType = "CONSENT_REVOKED"

	// System events
	EventConfigChange EventType = "CONFIG_CHANGE"
	EventBackup       EventType = "BACKUP"
	EventRestore      EventType = "RESTORE"
	EventSchemaChange EventType = "SCHEMA_CHANGE"

	// Security events
	EventSecurityAlert   EventType = "SECURITY_ALERT"
	EventBreach          EventType = "BREACH_DETECTED"
	EventSnapshotExpired EventType = "SNAPSHOT_EXPIRED"
)

// Event represents an audit log entry for compliance tracking.
//
// Events follow a structured format designed to meet regulatory requirements:
//   - GDPR Art.30: Records of processing activities
//   - HIPAA §164.312(b): Audit controls
//   - SOC2 CC7.2: System monitoring
//
// All fields are optional except Type and Timestamp, but including more
// information improves compliance posture and forensic capabilities.
//
// Example:
//
//	// Authentication event
//	event := audit.Event{
//		Type:      audit.EventLogin,
//		UserID:    "user-123",
//		Username:  "alice",
//		IPAddress: "192.168.1.100",
//		UserAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
//		Success:   true,
//		Metadata: map[string]string{
//			"login_method": "password",
//			"session_id":   "sess-abc123",
//		},
//	}
//
//	// Data access event (GDPR)
//	event = audit.Event{
//		Type:               audit.EventDataRead,
//		UserID:             "user-123",
//		Username:           "alice",
//		Resource:           "patient_record",
//		ResourceID:         "patient-456",
//		Action:             "READ",
//		Success:            true,
//		DataClassification: "PHI",
//		RequestPath:        "/api/patients/456",
//	}
//
// The logger only appends events. A file alone is neither immutable nor tamper
// evident: whoever may write it can change it.
type Event struct {
	// Unique event identifier
	ID string `json:"id"`

	// Timestamp in RFC3339 format (ISO 8601)
	Timestamp time.Time `json:"timestamp"`

	// Event classification
	Type EventType `json:"type"`

	// Actor information
	UserID    string `json:"user_id,omitempty"`
	Username  string `json:"username,omitempty"`
	IPAddress string `json:"ip_address,omitempty"`
	UserAgent string `json:"user_agent,omitempty"`

	// Resource information
	Resource   string `json:"resource,omitempty"` // e.g., "node", "edge", "user"
	ResourceID string `json:"resource_id,omitempty"`
	Action     string `json:"action,omitempty"` // e.g., "create", "read", "update", "delete"

	// Outcome
	Success bool   `json:"success"`
	Reason  string `json:"reason,omitempty"` // Failure reason or additional context

	// Data classification (for HIPAA PHI tracking)
	DataClassification string `json:"data_classification,omitempty"` // e.g., "PHI", "PII", "PUBLIC"

	// Request context
	RequestID   string `json:"request_id,omitempty"`
	SessionID   string `json:"session_id,omitempty"`
	RequestPath string `json:"request_path,omitempty"`

	// Additional metadata
	Metadata map[string]string `json:"metadata,omitempty"`

	// Change is what the event may change. It decides whether Log waits for the
	// disk and is not part of the line.
	Change Change `json:"-"`
}

// File is what the logger needs of its open file.
type File interface {
	io.Writer
	Stat() (os.FileInfo, error)
	Sync() error
	Close() error
}

// Logger handles audit log writing with compliance guarantees.
//
// The Logger provides:
//   - Thread-safe concurrent logging
//   - Append-only log format
//   - Automatic event ID generation
//   - Real-time security alerting
//   - Rotation by size and age, retention by age
//   - One flush for the lines of many callers
//
// Example:
//
//	config := audit.DefaultConfig()
//	config.LogPath = "/secure/audit.log"
//	config.SyncWrites = true // Force fsync for durability
//
//	logger, err := audit.NewLogger(config)
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer logger.Close()
//
//	// Set up alerting
//	logger.SetAlertCallback(func(event audit.Event) {
//		slack.SendAlert(fmt.Sprintf("Security event: %s", event.Type))
//	})
//
//	// Log events
//	logger.Log(audit.Event{
//		Type:    audit.EventSecurityAlert,
//		Reason:  "Multiple failed login attempts",
//		Success: false,
//	})
//
// Thread Safety:
//
//	All methods are thread-safe and can be called concurrently from
//	multiple goroutines.
type Logger struct {
	config Config
	out    sink // used by drain only, and by Close once drain has ended

	mu       sync.Mutex // guards the fields down to lostCounter
	sequence uint64
	closed   bool
	next     *batch        // lines handed over and not yet taken by drain
	pending  int           // bytes of lines in memory, see maxPendingBytes
	draining bool          // a drain is running
	progress *sync.Cond    // a batch has left memory, or drain has ended
	limit    int           // maxPendingBytes, less in tests
	gather   time.Duration // gatherTime, another in tests
	lost     int           // events that are not in the file
	lostErr  error         // why, the last time

	// Callback for real-time alerting (breach detection)
	alertCallback func(Event)
	lostCounter   func(int)

	wake chan struct{} // tells a waiting drain of lines that are urgent, and of Close

	// Of drain only: how the failing log was reported.
	failing     bool
	failedAt    time.Time
	reportAfter time.Time
}

// Config holds audit logger configuration.
type Config struct {
	// Enabled controls whether audit logging is active
	Enabled bool

	// LogPath is the path to the audit log file
	LogPath string

	// RetentionDays removes a closed file of this log once its last line is
	// older. It never touches the current file or files of another name. The
	// check runs with the first event and then with the first of each day.
	// 0 keeps every file.
	RetentionDays int

	// RotationSize closes the current file before a line would make it larger,
	// and renames it to LogPath, a dot and the UTC time of its last line. The
	// next file gets its access rights. A single line that is larger still gets
	// a file. 0 sets no limit.
	RotationSize int64

	// RotationInterval closes the current file with the first event that comes
	// this long after the file's first line. 0 sets no limit.
	RotationInterval time.Duration

	// SyncWrites flushes the file to the disk (fsync). Log returns after the
	// flush, which it shares with all callers that wait at that moment. The
	// exceptions are events whose Change says that they change nothing, or only
	// data or schema: they do not wait. They are written together after 5 ms and
	// flushed after 100 ms. A crash of the process loses those of them that were
	// not yet written, a power cut those that were not yet flushed.
	//
	// Without SyncWrites nothing is flushed. An event that would wait for the
	// flush then waits until its line is written, and Log returns the error if
	// that fails. The others do not wait, and a failure is counted and reported.
	SyncWrites bool

	// SyncChanges makes changes of data and schema wait for the flush as well.
	// Set it when the store has a change on the disk before the client has its
	// answer, so that no such change outlives its line. It needs SyncWrites.
	SyncChanges bool

	// OpenFile opens the current file for appending and creates it if it does
	// not exist. nil uses the file system.
	OpenFile func(path string) (File, error)

	// Logger receives the report of a log that cannot be written, rotated or
	// expired. nil uses slog.Default.
	Logger *slog.Logger

	// IncludeStackTrace adds stack traces to error events
	IncludeStackTrace bool

	// AlertOnEvents triggers alerts for specific event types
	AlertOnEvents []EventType
}

// DefaultConfig returns sensible defaults for audit logging.
func DefaultConfig() Config {
	return Config{
		Enabled:          true,
		LogPath:          "./logs/audit.log",
		RetentionDays:    2555,              // 7 years for SOC2
		RotationSize:     100 * 1024 * 1024, // 100 MiB
		RotationInterval: 24 * time.Hour,
		SyncWrites:       true,
		AlertOnEvents:    []EventType{EventBreach, EventSecurityAlert, EventAccessDenied},
	}
}

// NewLogger creates a new audit logger with the given configuration.
//
// The logger creates the log directory if it doesn't exist and opens the
// log file in append mode. If logging is disabled in config, returns a
// no-op logger that discards all events.
//
// Parameters:
//   - config: Logger configuration (use DefaultConfig() for defaults)
//
// Returns:
//   - Logger instance ready for use
//   - Error if failed to create directory or open log file
//
// Example:
//
//	// Standard configuration
//	config := audit.DefaultConfig()
//	logger, err := audit.NewLogger(config)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Custom configuration
//	config = audit.Config{
//		Enabled:       true,
//		LogPath:       "/var/log/nornicdb/audit.log",
//		RetentionDays: 2555, // 7 years
//		SyncWrites:    true, // Force fsync
//		AlertOnEvents: []audit.EventType{
//			audit.EventBreach,
//			audit.EventSecurityAlert,
//		},
//	}
//	logger, err = audit.NewLogger(config)
//
// NewLogger creates a new audit logger with the specified configuration.
//
// The logger creates an append-only audit trail meeting compliance requirements
// for GDPR, HIPAA, FISMA, SOC2, and SOX. All events are timestamped, assigned
// unique IDs, and written in structured JSON format.
//
// Parameters:
//   - config: Configuration for audit logging (use DefaultConfig() for defaults)
//
// Returns:
//   - *Logger ready to record audit events
//   - Error if log file/directory cannot be created
//
// Example 1 - Basic GDPR Compliance Logging:
//
//	config := audit.DefaultConfig()
//	config.LogPath = "/var/log/nornicdb/audit.log"
//	config.RetentionDays = 2555 // 7 years for SOC2
//
//	logger, err := audit.NewLogger(config)
//	if err != nil {
//		log.Fatal("Failed to initialize audit logging:", err)
//	}
//	defer logger.Close()
//
//	// Log every data access (GDPR Art.30 requirement)
//	logger.LogDataAccess("user-123", "alice", "patient_record",
//		"patient-456", "READ", true, "PHI")
//
// Example 2 - HIPAA Audit Controls (§164.312(b)):
//
//	config := audit.DefaultConfig()
//	config.SyncWrites = true // Force fsync for durability
//	config.LogPath = "/secure/logs/hipaa-audit.log"
//
//	logger, err := audit.NewLogger(config)
//	if err != nil {
//		return fmt.Errorf("HIPAA audit init failed: %w", err)
//	}
//
//	// Set up real-time breach detection
//	logger.SetAlertCallback(func(event audit.Event) {
//		if event.Type == audit.EventBreach {
//			notifySecurityTeam(event)
//			escalateToCompliance(event)
//		}
//		if event.Type == audit.EventLoginFailed && event.Metadata["attempts"] == "5" {
//			blockIP(event.IPAddress)
//		}
//	})
//
//	// Log all authentication attempts
//	logger.LogAuth(audit.EventLogin, userID, username, ipAddr, userAgent, true, "")
//
// Example 3 - Multi-Tenant SaaS with Compliance:
//
//	// Create separate audit logs per tenant for data isolation
//	func createTenantLogger(tenantID string) (*audit.Logger, error) {
//		config := audit.DefaultConfig()
//		config.LogPath = fmt.Sprintf("/logs/tenants/%s/audit.log", tenantID)
//		config.RetentionDays = 2555 // 7 years
//		config.RotationSize = 100 << 20 // Rotate at 100 MiB
//
//		logger, err := audit.NewLogger(config)
//		if err != nil {
//			return nil, err
//		}
//
//		// Log tenant creation
//		logger.Log(audit.Event{
//			Type:     audit.EventConfigChange,
//			UserID:   "system",
//			Resource: "tenant",
//			ResourceID: tenantID,
//			Action:   "CREATE",
//			Success:  true,
//			Metadata: map[string]string{
//				"database_id": databaseID,
//				"timestamp": time.Now().Format(time.RFC3339),
//			},
//		})
//
//		return logger, nil
//	}
//
// ELI12:
//
// Think of NewLogger like installing a security camera in a store:
//
//   - The camera (logger) records everything that happens
//   - The camera only adds to the recordings (audit log). Protect them from others
//   - If someone steals (data breach), you can review the tape
//   - If someone says "I didn't do that!", you have proof
//
// Why it's important for businesses:
//   - GDPR: European law says "keep records of who accessed what data"
//   - HIPAA: US health law says "log all medical record access"
//   - SOC2: Security certification requires "prove your security works"
//
// The audit log answers questions like:
//   - "Who accessed patient records last Tuesday?"
//   - "Did anyone try to hack our system?"
//   - "Can we prove we deleted user data when requested?"
//   - "Who changed this important configuration?"
//
// Compliance Requirements Met:
//   - GDPR Art.30: Records of processing activities ✓
//   - GDPR Art.15: Audit trail for data subject requests ✓
//   - HIPAA §164.312(b): Audit controls ✓
//   - HIPAA §164.308(a)(1)(ii)(D): System activity review ✓
//   - FISMA AU-2/AU-3: Audit events and content ✓
//   - SOC2 CC7.2: System monitoring ✓
//   - SOX §404: Internal controls ✓
//
// File Permissions:
//   - Log files: 0640 (owner read/write, group read, no world access)
//   - Log directories: 0750 (owner full, group read+exec, no world access)
//   - This prevents unauthorized access to sensitive audit data
//
// Performance:
//   - One goroutine writes the file, and only while there is something to write
//   - All callers that wait at a moment share one flush
//   - Statements that administer nothing do not wait for the disk, see SyncWrites
//   - At most 8 MiB of lines are in memory; a caller whose line does not fit
//     waits for the disk, and no line is dropped
//
// Failures:
//
//	A line that cannot be written is lost, and one that cannot be flushed may
//	be. A caller that waits gets the error. Every such line is counted
//	(SetLostCounter) and reported to Config.Logger, and Close returns an error
//	that names the total. The log goes on with the next line, so it recovers
//	when the disk has room again. Opening the file does not prove that it takes
//	a line: a full disk shows with the first event.
//
// Thread Safety:
//
//	Safe for concurrent logging from multiple goroutines.
func NewLogger(config Config) (*Logger, error) {
	if !config.Enabled {
		return &Logger{config: config}, nil
	}

	l := newLogger(config)
	file, err := newFileSink(config, func(message string, err error) {
		l.slog().Warn(message, "path", config.LogPath, "error", err)
	})
	if err != nil {
		return nil, err
	}
	l.out = file
	return l, nil
}

// Path returns the file the log is written to, without links. It is empty for a
// logger that is disabled or has a writer of its own.
func (l *Logger) Path() string {
	if file, ok := l.out.(*fileSink); ok {
		return file.files.path
	}
	return ""
}

// NewLoggerWithWriter creates a logger with a custom writer (for testing). Every
// call returns once its line is written, and nothing is flushed.
func NewLoggerWithWriter(writer io.Writer, config Config) *Logger {
	l := newLogger(config)
	l.out = writerSink{writer}
	return l
}

func newLogger(config Config) *Logger {
	l := &Logger{config: config, limit: maxPendingBytes, gather: gatherTime, wake: make(chan struct{}, 1)}
	l.progress = sync.NewCond(&l.mu)
	return l
}

// SetLostCounter sets a function that is told of every event whose line could not
// be written, or not be flushed, so that nobody knows whether it is on the disk.
// It is called at once with those lost before. Later calls run on the goroutine
// that writes the log: add must return soon and must not call the logger, which
// would wait for itself.
func (l *Logger) SetLostCounter(add func(events int)) {
	l.mu.Lock()
	l.lostCounter = add
	lost := l.lost
	l.mu.Unlock()
	if add != nil && lost > 0 {
		add(lost) // without the lock, as every callback: it may call the logger
	}
}

// SetAlertCallback sets a callback for real-time security alerting. It runs in
// the goroutine that logs the event, after the event is on the disk. Events
// logged at the same time run it at the same time, and it may log events itself.
func (l *Logger) SetAlertCallback(fn func(Event)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.alertCallback = fn
}

// Log records an audit event to the audit trail.
//
// The event is automatically timestamped and assigned a unique ID if not provided.
// With SyncWrites it is on the disk when Log returns, with the exceptions named
// there. The order of the lines in the file is the order of the calls.
//
// Parameters:
//   - event: Event to log (Type is required, other fields optional)
//
// Returns:
//   - nil on success
//   - Error if logging fails or logger is closed
//
// Example:
//
//	// Simple event
//	err := logger.Log(audit.Event{
//		Type:    audit.EventLogin,
//		UserID:  "user-123",
//		Success: true,
//	})
//
//	// Detailed event
//	err = logger.Log(audit.Event{
//		Type:      audit.EventDataRead,
//		UserID:    "user-456",
//		Username:  "bob",
//		IPAddress: "10.0.1.50",
//		UserAgent: "NornicDB-Client/1.0",
//		Resource:  "patient_record",
//		ResourceID: "patient-789",
//		Action:    "READ",
//		Success:   true,
//		DataClassification: "PHI",
//		RequestPath: "/api/patients/789",
//		Metadata: map[string]string{
//			"query_type": "medical_history",
//			"department": "cardiology",
//		},
//	})
//
// Automatic Fields:
//   - Timestamp: Set to current UTC time if zero
//   - ID: Generated if empty (format: audit-{nanoseconds}-{sequence})
//
// Thread Safety:
//
//	This method is thread-safe and can be called concurrently.
func (l *Logger) Log(event Event) error {
	if !l.config.Enabled {
		return nil
	}

	l.mu.Lock()
	var data []byte
	for given := event; ; {
		if l.closed {
			l.mu.Unlock()
			return fmt.Errorf("audit logger is closed")
		}
		// Time and id are those of the moment the line is taken, so that the
		// file stays in the order of the ids when callers had to wait.
		event = given
		if event.Timestamp.IsZero() {
			event.Timestamp = time.Now().UTC()
		}
		if event.ID == "" {
			event.ID = fmt.Sprintf("audit-%d-%d", event.Timestamp.UnixNano(), l.sequence+1)
		}
		var err error
		if data, err = json.Marshal(event); err != nil {
			l.mu.Unlock()
			return fmt.Errorf("marshaling audit event: %w", err)
		}
		if l.pending == 0 || l.pending+len(data)+1 <= l.limit {
			if given.ID == "" {
				l.sequence++
			}
			break
		}
		l.progress.Wait()
	}

	_, own := l.out.(writerSink)
	waits := own || l.answerWaits(&event)
	var alert func(Event)
	if l.raisesAlert(event.Type) {
		alert = l.alertCallback
	}
	b := l.handOver(data, waits)
	start, urgent := !l.draining, b.urgent()
	l.draining = true
	l.mu.Unlock()

	switch {
	case start && own:
		l.drain()
	case start:
		go l.drain()
	case urgent:
		select {
		case l.wake <- struct{}{}:
		default:
		}
	}
	if !waits {
		return nil
	}
	<-b.done
	if b.err != nil {
		return b.err
	}
	if alert != nil {
		alert(event)
	}
	return nil
}

// LogAuth logs an authentication event with standard fields.
//
// This is a convenience method for logging common authentication events
// like login, logout, and password changes.
//
// Parameters:
//   - eventType: Type of auth event (EventLogin, EventLogout, etc.)
//   - userID: Unique user identifier
//   - username: Human-readable username
//   - ip: Client IP address
//   - userAgent: Client User-Agent string
//   - success: Whether the operation succeeded
//   - reason: Failure reason or additional context
//
// Example:
//
//	// Successful login
//	logger.LogAuth(audit.EventLogin, "user-123", "alice",
//		"192.168.1.100", "Mozilla/5.0", true, "")
//
//	// Failed login
//	logger.LogAuth(audit.EventLoginFailed, "", "alice",
//		"192.168.1.100", "Mozilla/5.0", false, "invalid password")
//
//	// Password change
//	logger.LogAuth(audit.EventPasswordChange, "user-123", "alice",
//		"192.168.1.100", "Mozilla/5.0", true, "user initiated")
//
// Compliance:
//
//	Satisfies HIPAA §164.312(b) audit control requirements.
func (l *Logger) LogAuth(eventType EventType, userID, username, ip, userAgent string, success bool, reason string) error {
	return l.Log(Event{
		Type:      eventType,
		UserID:    userID,
		Username:  username,
		IPAddress: ip,
		UserAgent: userAgent,
		Success:   success,
		Reason:    reason,
		Resource:  "session",
	})
}

// LogDataAccess logs a data access event for GDPR Art.15 compliance.
//
// This method records all data access operations to maintain a complete
// audit trail of personal data processing as required by GDPR.
//
// Parameters:
//   - userID: User performing the access
//   - username: Human-readable username
//   - resourceType: Type of resource ("node", "edge", "user", etc.)
//   - resourceID: Unique identifier of the accessed resource
//   - action: Operation performed ("READ", "create", "update", "delete")
//   - success: Whether the operation succeeded
//   - classification: Data classification ("PHI", "PII", "PUBLIC", etc.)
//
// Example:
//
//	// Reading patient data (HIPAA PHI)
//	logger.LogDataAccess("user-123", "dr_smith", "patient_record",
//		"patient-456", "READ", true, "PHI")
//
//	// Creating user profile (PII)
//	logger.LogDataAccess("user-789", "admin", "user_profile",
//		"profile-123", "CREATE", true, "PII")
//
//	// Failed access attempt
//	logger.LogDataAccess("user-456", "alice", "financial_record",
//		"record-789", "READ", false, "FINANCIAL")
//
// GDPR Compliance:
//   - Art.15: Right of access - provides audit trail for data subject requests
//   - Art.30: Records of processing - documents all processing activities
//   - Recital 82: Security measures - demonstrates appropriate safeguards
func (l *Logger) LogDataAccess(userID, username, resourceType, resourceID, action string, success bool, classification string) error {
	return l.Log(Event{
		Type:               EventType("DATA_" + action),
		UserID:             userID,
		Username:           username,
		Resource:           resourceType,
		ResourceID:         resourceID,
		Action:             action,
		Success:            success,
		DataClassification: classification,
	})
}

// LogErasure logs a GDPR Art.17 data erasure event ("right to be forgotten").
//
// This method records erasure requests and completions to demonstrate
// compliance with GDPR data subject rights.
//
// Parameters:
//   - userID: User processing the erasure (admin/DPO)
//   - username: Human-readable username of processor
//   - targetUserID: Data subject whose data is being erased
//   - complete: true if erasure is complete, false if request initiated
//   - details: Additional context or reason
//
// Example:
//
//	// Erasure request initiated
//	logger.LogErasure("admin-123", "dpo_jane", "user-456", false,
//		"GDPR erasure request received via email")
//
//	// Erasure completed
//	logger.LogErasure("admin-123", "dpo_jane", "user-456", true,
//		"All personal data erased from system")
//
//	// Partial erasure (legal hold)
//	logger.LogErasure("admin-123", "dpo_jane", "user-789", false,
//		"Partial erasure - financial records retained per legal hold")
//
// GDPR Requirements:
//   - Art.17(1): Right to erasure
//   - Art.17(3): Exceptions to erasure (legal obligations, etc.)
//   - 30-day response deadline
//   - Documentation of erasure actions
func (l *Logger) LogErasure(userID, username, targetUserID string, complete bool, details string) error {
	eventType := EventErasureRequest
	if complete {
		eventType = EventErasureComplete
	}

	return l.Log(Event{
		Type:       eventType,
		UserID:     userID,
		Username:   username,
		Resource:   "user_data",
		ResourceID: targetUserID,
		Success:    complete,
		Reason:     details,
		Metadata: map[string]string{
			"target_user_id": targetUserID,
		},
	})
}

// LogConsent logs a consent event (GDPR Art.7).
func (l *Logger) LogConsent(userID, username string, granted bool, consentType, version string) error {
	eventType := EventConsentGiven
	if !granted {
		eventType = EventConsentRevoked
	}

	return l.Log(Event{
		Type:     eventType,
		UserID:   userID,
		Username: username,
		Resource: "consent",
		Success:  true,
		Metadata: map[string]string{
			"consent_type":    consentType,
			"consent_version": version,
		},
	})
}

// LogSecurityEvent logs a security-related event.
func (l *Logger) LogSecurityEvent(eventType EventType, userID, ip, details string, metadata map[string]string) error {
	return l.Log(Event{
		Type:      eventType,
		UserID:    userID,
		IPAddress: ip,
		Success:   false, // Security events are typically alerts
		Reason:    details,
		Metadata:  metadata,
	})
}

// Close writes and flushes every line that was handed over and closes the file.
// It returns an error if events were lost since the logger was opened.
func (l *Logger) Close() error {
	if l.out == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	l.progress.Broadcast()
	select {
	case l.wake <- struct{}{}:
	default:
	}
	for l.draining {
		l.progress.Wait()
	}
	_, err := l.out.close()
	if l.lost > 0 {
		err = errors.Join(fmt.Errorf("audit log %s: %d events were lost: %w", l.config.LogPath, l.lost, l.lostErr), err)
	}
	return err
}

// Query allows searching audit logs (for compliance reporting).
type Query struct {
	StartTime  time.Time
	EndTime    time.Time
	EventTypes []EventType
	UserID     string
	ResourceID string
	Success    *bool
	Limit      int
	Offset     int
}

// QueryResult holds audit query results.
type QueryResult struct {
	Events     []Event
	TotalCount int
	HasMore    bool
}

// Reader provides audit log reading capabilities.
type Reader struct {
	path string
}

// NewReader creates an audit log reader.
func NewReader(path string) *Reader {
	return &Reader{path: path}
}

// Query searches the audit log, closed files included, and returns the events
// in the order in which they were logged. A line that is not a whole event, such
// as one torn by a full disk, is skipped.
// Note: For production, this should use an indexed storage backend.
func (r *Reader) Query(q Query) (*QueryResult, error) {
	events, total := []Event{}, 0
	files, err := resolveLog(r.path)
	if errors.Is(err, fs.ErrNotExist) {
		return &QueryResult{Events: []Event{}}, nil // no folder, no log
	}
	if err != nil {
		return nil, fmt.Errorf("opening audit log: %w", err)
	}
	err = files.readLog(files.closed, func(event Event) {
		// Apply filters
		if !q.StartTime.IsZero() && event.Timestamp.Before(q.StartTime) {
			return
		}
		if !q.EndTime.IsZero() && event.Timestamp.After(q.EndTime) {
			return
		}
		if len(q.EventTypes) > 0 && !containsEventType(q.EventTypes, event.Type) {
			return
		}
		if q.UserID != "" && event.UserID != q.UserID {
			return
		}
		if q.ResourceID != "" && event.ResourceID != q.ResourceID {
			return
		}
		if q.Success != nil && event.Success != *q.Success {
			return
		}

		// Every match counts, and only those of the page are kept.
		if total >= q.Offset && (q.Limit <= 0 || len(events) < q.Limit) {
			events = append(events, event)
		}
		total++
	})
	if err != nil {
		return nil, err
	}

	if q.Offset > 0 && q.Offset >= total {
		events = nil
	}

	return &QueryResult{
		Events:     events,
		TotalCount: total,
		HasMore:    q.Offset+len(events) < total,
	}, nil
}

// GetUserActivity retrieves all audit events for a user (GDPR Art.15 - right of access).
func (r *Reader) GetUserActivity(userID string, start, end time.Time) (*QueryResult, error) {
	return r.Query(Query{
		UserID:    userID,
		StartTime: start,
		EndTime:   end,
	})
}

// GetDataAccessReport generates a data access report for compliance.
func (r *Reader) GetDataAccessReport(start, end time.Time) (*QueryResult, error) {
	return r.Query(Query{
		StartTime: start,
		EndTime:   end,
		EventTypes: []EventType{
			EventDataRead,
			EventDataCreate,
			EventDataUpdate,
			EventDataDelete,
			EventDataExport,
		},
	})
}

// GetSecurityReport generates a security events report.
func (r *Reader) GetSecurityReport(start, end time.Time) (*QueryResult, error) {
	return r.Query(Query{
		StartTime: start,
		EndTime:   end,
		EventTypes: []EventType{
			EventLoginFailed,
			EventAccessDenied,
			EventSecurityAlert,
			EventBreach,
		},
	})
}

func containsEventType(types []EventType, t EventType) bool {
	for _, et := range types {
		if et == t {
			return true
		}
	}
	return false
}

// ComplianceReport generates a compliance report for a time period.
type ComplianceReport struct {
	Period          string            `json:"period"`
	StartTime       time.Time         `json:"start_time"`
	EndTime         time.Time         `json:"end_time"`
	TotalEvents     int               `json:"total_events"`
	EventsByType    map[EventType]int `json:"events_by_type"`
	FailedLogins    int               `json:"failed_logins"`
	AccessDenied    int               `json:"access_denied"`
	DataAccesses    int               `json:"data_accesses"`
	ErasureRequests int               `json:"erasure_requests"`
	SecurityAlerts  int               `json:"security_alerts"`
	UniqueUsers     int               `json:"unique_users"`
	GeneratedAt     time.Time         `json:"generated_at"`
}

// GenerateComplianceReport creates a comprehensive compliance report for auditors.
//
// This method analyzes audit logs for a time period and generates statistics
// required for GDPR, HIPAA, and SOC2 compliance reporting.
//
// Parameters:
//   - start: Start of reporting period
//   - end: End of reporting period
//   - periodName: Human-readable period description
//
// Returns:
//   - ComplianceReport with statistics and metrics
//   - Error if log reading fails
//
// Example:
//
//	reader := audit.NewReader("/var/log/nornicdb/audit.log")
//
//	// Monthly report
//	start := time.Now().AddDate(0, -1, 0)
//	end := time.Now()
//	report, err := reader.GenerateComplianceReport(start, end, "November 2025")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Print summary
//	fmt.Printf("=== %s Compliance Report ===\n", report.Period)
//	fmt.Printf("Total Events: %d\n", report.TotalEvents)
//	fmt.Printf("Unique Users: %d\n", report.UniqueUsers)
//	fmt.Printf("Failed Logins: %d\n", report.FailedLogins)
//	fmt.Printf("Access Denied: %d\n", report.AccessDenied)
//	fmt.Printf("Data Accesses: %d\n", report.DataAccesses)
//	fmt.Printf("GDPR Erasures: %d\n", report.ErasureRequests)
//	fmt.Printf("Security Alerts: %d\n", report.SecurityAlerts)
//
//	// Export to JSON for compliance team
//	reportJSON, _ := json.MarshalIndent(report, "", "  ")
//	os.WriteFile("compliance-report-nov-2025.json", reportJSON, 0644)
//
// Report Contents:
//   - Event counts by type
//   - Security metrics (failed logins, access denied)
//   - Data access statistics
//   - GDPR erasure tracking
//   - Unique user activity
//   - Time period coverage
func (r *Reader) GenerateComplianceReport(start, end time.Time, periodName string) (*ComplianceReport, error) {
	result, err := r.Query(Query{
		StartTime: start,
		EndTime:   end,
	})
	if err != nil {
		return nil, err
	}

	report := &ComplianceReport{
		Period:       periodName,
		StartTime:    start,
		EndTime:      end,
		TotalEvents:  result.TotalCount,
		EventsByType: make(map[EventType]int),
		GeneratedAt:  time.Now().UTC(),
	}

	uniqueUsers := make(map[string]bool)

	for _, event := range result.Events {
		report.EventsByType[event.Type]++

		if event.UserID != "" {
			uniqueUsers[event.UserID] = true
		}

		switch event.Type {
		case EventLoginFailed:
			report.FailedLogins++
		case EventAccessDenied:
			report.AccessDenied++
		case EventDataRead, EventDataCreate, EventDataUpdate, EventDataDelete:
			report.DataAccesses++
		case EventErasureRequest, EventErasureComplete:
			report.ErasureRequests++
		case EventSecurityAlert, EventBreach:
			report.SecurityAlerts++
		}
	}

	report.UniqueUsers = len(uniqueUsers)

	return report, nil
}
