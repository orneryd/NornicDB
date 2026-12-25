package bolt

import (
	"io"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (s *Session) helloMetadata() map[string]any {
	id := s.connectionID
	if id == "" {
		id = "nornic-1"
	}
	return map[string]any{"server": s.server.config.serverAnnouncement(), "connection_id": id, "hints": map[string]any{}}
}

// dispatchAuthentication owns the CONNECTED and AUTHENTICATION phases of
// Bolt 5.1. Invalid transitions close the socket, so pipelined work can
// never run with a previous user's credentials after a failed switch.
func (s *Session) dispatchAuthentication(kind byte, data []byte) (bool, error) {
	invalid := func() (bool, error) {
		if err := s.sendFailure("Neo.ClientError.Request.Invalid", "Invalid Bolt authentication message or session state"); err != nil {
			return true, err
		}
		return true, io.EOF
	}
	switch {
	case !s.helloReceived:
		if kind != MsgHello {
			return invalid()
		}
	case !s.authenticated:
		if kind != MsgLogon {
			return invalid()
		}
	case kind == MsgLogoff:
		if len(data) != 0 || s.inTransaction || s.lastResult != nil || s.lastLazy != nil || len(s.resultStreams) > 0 || s.pendingFlush {
			return invalid()
		}
		s.clearSessionIdentity()
		return true, s.sendSuccess(nil)
	case kind == MsgHello || kind == MsgLogon:
		return invalid()
	default:
		return false, nil
	}
	extra, n, err := decodePackStreamMap(data, 0, true)
	if err != nil || n != len(data) {
		s.noteMessageDecodeError(err)
		return invalid()
	}
	if kind == MsgHello {
		for _, key := range []string{"scheme", "principal", "credentials", "realm", "parameters"} {
			if _, present := extra[key]; present {
				return invalid()
			}
		}
		s.userAgent, _ = extra["user_agent"].(string)
		s.helloReceived = true
		s.publishConnectionListing()
		return true, s.sendSuccess(s.helloMetadata())
	}
	for _, key := range []string{"scheme", "principal", "credentials", "db", "database"} {
		if v, ok := extra[key]; ok {
			if _, ok := v.(string); !ok {
				return invalid()
			}
		}
	}
	err = s.authenticateSession(s.helloParameters(extra))
	if err != nil || !s.authenticated {
		s.clearSessionIdentity()
		if err == nil {
			err = io.EOF
		}
		return true, err
	}
	s.publishConnectionListing()
	return true, nil
}

func (s *Session) clearSessionIdentity() {
	s.releaseDatabaseConnection()
	s.clearExplicitTransactionState()
	s.authenticated = false
	s.authResult, s.identity, s.identityAuth = nil, nil, nil
	s.database, s.forwardedAuthHeader, s.implicitBearer = "", "", ""
	s.lastQueryDatabase, s.lastRunMetadata, s.lastTxSequence, s.lastQueryIsWrite = "", nil, 0, false
	s.lastResultFGAC = fineGrainedResultScope{}
	if s.spanCtx != nil {
		trace.SpanFromContext(s.spanCtx).SetAttributes(attribute.String("bolt.user", ""), attribute.String("bolt.database", ""))
	}
	s.publishConnectionListing()
}
