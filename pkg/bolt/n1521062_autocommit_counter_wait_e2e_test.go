// N152-1062 case 1 public Bolt regressions.
//
// An explicit transaction holds an entity's write lock with a direct counter
// update (MATCH x SET x.n = x.n + 1). A single auto-commit statement reads the
// counter into an alias before taking the same entity's write lock
// (MATCH x WITH x, x.n AS v SET x.n = v + 1); the holder commits only after the
// storage layer's entity lock-wait hook reports the wait. The waiting
// auto-commit statement must not silently commit the stale value n=1. It must
// either fail with the retryable conflict (Neo.TransientError.Transaction.Outdated)
// or, if execution refreshes the alias, leave the committed counter at 2.
//
// Every statement travels the real Bolt wire through the session-scoped
// explicit-transaction server (holder explicit transaction) and the
// auto-commit path (single statement from the waiter connection), and the
// storage lock-wait hook - not timing - orders the two sessions.
package bolt

import (
	"fmt"
	"net"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// n152BoltCounterForm is one entity shape and aliasing form the auto-commit
// waiter uses to derive the next value from its snapshot read.
type n152BoltCounterForm struct {
	name   string
	seed   string
	hold   string
	waiter string
	read   string
}

// n152BoltCounterForms covers the node and relationship targets with the
// direct alias and the representative aliasing forms (coalesce, properties,
// collect+UNWIND, sum, FOREACH).
func n152BoltCounterForms() []n152BoltCounterForm {
	shapes := []struct {
		name   string
		seed   string
		match  string
		hold   string
		read   string
		target string
	}{
		{
			name:   "node",
			seed:   "CREATE (:N1521062Counter {id: $k, n: 0})",
			match:  "MATCH (x:N1521062Counter {id: $k})",
			hold:   "MATCH (x:N1521062Counter {id: $k}) SET x.n = x.n + 1",
			read:   "MATCH (x:N1521062Counter {id: $k}) RETURN x.n",
			target: "x",
		},
		{
			name:   "relationship",
			seed:   "CREATE (:N1521062Source {id: $k})-[:N1521062COUNT {n: 0}]->(:N1521062Target)",
			match:  "MATCH (:N1521062Source {id: $k})-[r:N1521062COUNT]->()",
			hold:   "MATCH (:N1521062Source {id: $k})-[r:N1521062COUNT]->() SET r.n = r.n + 1",
			read:   "MATCH (:N1521062Source {id: $k})-[r:N1521062COUNT]->() RETURN r.n",
			target: "r",
		},
	}
	aliases := []struct {
		name     string
		template string
	}{
		{name: "base", template: "%s WITH %s, %s.n AS v SET %s.n = v + 1"},
		{name: "coalesce", template: "%s WITH %s, coalesce(%s.n, 0) AS v SET %s.n = v + 1"},
		{name: "properties", template: "%s WITH %s, properties(%s).n AS v SET %s.n = v + 1"},
		{name: "collect-unwind", template: "%s WITH %s, collect(%s.n) AS vs UNWIND vs AS v SET %s.n = v + 1"},
		{name: "sum", template: "%s WITH %s, sum(%s.n) AS v SET %s.n = v + 1"},
		{name: "foreach", template: "%s WITH %s, %s.n AS v FOREACH (_ IN [1] | SET %s.n = v + 1)"},
	}
	forms := make([]n152BoltCounterForm, 0, len(shapes)*len(aliases))
	for _, shape := range shapes {
		for _, alias := range aliases {
			forms = append(forms, n152BoltCounterForm{
				name:   shape.name + "/" + alias.name,
				seed:   shape.seed,
				hold:   shape.hold,
				waiter: fmt.Sprintf(alias.template, shape.match, shape.target, shape.target, shape.target),
				read:   shape.read,
			})
		}
	}
	return forms
}

// n152BoltAutoCommitOutcome is a single auto-commit statement's public Bolt
// outcome: its records on success, or its FAILURE metadata (code and message).
// It carries transport errors separately so a closed connection during cleanup
// is reported rather than mistaken for a protocol rejection.
type n152BoltAutoCommitOutcome struct {
	rows         [][]any
	success      bool
	code         string
	message      string
	transportErr error
}

func n152BoltFailureMetadata(msgData []byte) (string, string, error) {
	metadata, _, err := decodePackStreamMap(msgData, 0)
	if err != nil {
		return "", "", fmt.Errorf("decode FAILURE metadata: %w", err)
	}
	code, _ := metadata["code"].(string)
	message, _ := metadata["message"].(string)
	return code, message, nil
}

// n152BoltAutoCommit runs query as one auto-commit statement on conn and
// reports the wire outcome. It never touches testing.T so it can run on the
// waiter goroutine.
func n152BoltAutoCommit(conn net.Conn, query string, params map[string]any) n152BoltAutoCommitOutcome {
	if err := SendMessage(conn, BuildRunMessage(query, params, nil)); err != nil {
		return n152BoltAutoCommitOutcome{transportErr: fmt.Errorf("send RUN: %w", err)}
	}
	msgType, msgData, err := ReadMessage(conn)
	if err != nil {
		return n152BoltAutoCommitOutcome{transportErr: fmt.Errorf("read RUN reply: %w", err)}
	}
	if msgType == MsgFailure {
		code, message, err := n152BoltFailureMetadata(msgData)
		if err != nil {
			return n152BoltAutoCommitOutcome{transportErr: err}
		}
		return n152BoltAutoCommitOutcome{code: code, message: message}
	}
	if msgType != MsgSuccess {
		return n152BoltAutoCommitOutcome{transportErr: fmt.Errorf("unexpected RUN reply 0x%02X", msgType)}
	}
	if err := SendMessage(conn, BuildPullMessage(nil)); err != nil {
		return n152BoltAutoCommitOutcome{transportErr: fmt.Errorf("send PULL: %w", err)}
	}
	var rows [][]any
	for {
		msgType, msgData, err = ReadMessage(conn)
		if err != nil {
			return n152BoltAutoCommitOutcome{transportErr: fmt.Errorf("read PULL reply: %w", err)}
		}
		switch msgType {
		case MsgRecord:
			fields, _, err := decodePackStreamList(msgData, 0)
			if err != nil {
				return n152BoltAutoCommitOutcome{transportErr: fmt.Errorf("decode RECORD: %w", err)}
			}
			rows = append(rows, fields)
		case MsgSuccess:
			return n152BoltAutoCommitOutcome{rows: rows, success: true}
		case MsgFailure:
			code, message, err := n152BoltFailureMetadata(msgData)
			if err != nil {
				return n152BoltAutoCommitOutcome{transportErr: err}
			}
			return n152BoltAutoCommitOutcome{rows: rows, code: code, message: message}
		default:
			return n152BoltAutoCommitOutcome{transportErr: fmt.Errorf("unexpected PULL reply 0x%02X", msgType)}
		}
	}
}

func n152AwaitBoltAutoCommit(t *testing.T, conn net.Conn, done <-chan n152BoltAutoCommitOutcome, what string) n152BoltAutoCommitOutcome {
	t.Helper()
	select {
	case outcome := <-done:
		return outcome
	case <-time.After(nor213WireWaitLimit):
		_ = conn.Close()
		select {
		case outcome := <-done:
			return outcome
		case <-time.After(nor213WireWaitLimit):
		}
		t.Fatalf("%s: the auto-commit statement did not end after its connection closed", what)
		return n152BoltAutoCommitOutcome{}
	}
}

// n152RunBoltCounterCase drives one counter-wait schedule over Bolt: seed n=0,
// open the holder's explicit transaction and take the entity's write lock with
// the direct counter update, start the single-statement auto-commit waiter,
// wait for the storage lock-wait hook, commit the holder, then require the
// waiter's outcome and committed counter to be either the retryable conflict
// (preserving the holder's 1) or a refreshed 2 - never a successful 1.
func n152RunBoltCounterCase(t *testing.T, port int, waits <-chan struct{}, form n152BoltCounterForm) {
	t.Helper()
	params := map[string]any{"k": form.name}

	setup := openBoltTestConn(t, port)
	defer func() { _ = setup.Close() }()
	runBoltQueryWithParams(t, setup, form.seed, params)
	require.Equal(t, [][]any{{int64(0)}}, runBoltQueryWithParams(t, setup, form.read, params),
		"%s: seeded counter is n=0", form.name)

	holder := openBoltTestConn(t, port)
	defer func() { _ = holder.Close() }()
	nor213BoltBegin(t, holder)
	runBoltQueryWithParams(t, holder, form.hold, params)
	require.Equal(t, [][]any{{int64(0)}}, runBoltQueryWithParams(t, setup, form.read, params),
		"%s: the holder's direct increment is uncommitted under its explicit transaction", form.name)

	waiter := openBoltTestConn(t, port)
	defer func() { _ = waiter.Close() }()
	nor213DrainEntityWriteWaits(waits)
	done := make(chan n152BoltAutoCommitOutcome, 1)
	settled := make(chan struct{})
	go func() {
		defer close(settled)
		done <- n152BoltAutoCommit(waiter, form.waiter, params)
	}()
	// A failed assertion must not strand the waiting statement or its
	// goroutine: closing both connections ends it, and cleanup waits for the
	// goroutine before the subtest returns.
	t.Cleanup(func() {
		_ = holder.Close()
		_ = waiter.Close()
		select {
		case <-settled:
		case <-time.After(nor213WireWaitLimit):
			t.Errorf("%s: the auto-commit waiter goroutine did not end after its connection closed", form.name)
		}
	})
	releaseWait := func() {
		_ = holder.Close()
		_ = waiter.Close()
	}
	fixtureowner.WaitForBarrier(t, waits, nor213WireWaitLimit, releaseWait,
		form.name+": the auto-commit waiter never waited on the entity write lock")

	nor213BoltCommit(t, holder)
	outcome := n152AwaitBoltAutoCommit(t, waiter, done, form.name)
	require.NoError(t, outcome.transportErr, "%s: auto-commit transport", form.name)

	verify := openBoltTestConn(t, port)
	defer func() { _ = verify.Close() }()
	finalRows := runBoltQueryWithParams(t, verify, form.read, params)
	require.Len(t, finalRows, 1, "%s: final counter row", form.name)
	final, isInt := finalRows[0][0].(int64)
	require.True(t, isInt, "%s: final counter type %T", form.name, finalRows[0][0])

	if !outcome.success {
		require.Equal(t, nornicerrors.TransientOutdated, outcome.code,
			"%s: auto-commit waiter FAILURE code (message: %s)", form.name, outcome.message)
		require.True(t, nornicerrors.IsRetriableStatus(outcome.code),
			"%s: auto-commit conflict is retryable", form.name)
		require.Contains(t, outcome.message, "conflict detected", "%s: conflict message", form.name)
		require.Contains(t, outcome.message, "changed after transaction start", "%s: conflict message", form.name)
		require.Equal(t, int64(1), final,
			"%s: a rejected waiter leaves the holder's committed increment", form.name)
		return
	}
	require.Equal(t, int64(2), final,
		"%s: the auto-commit waiter succeeded with the stale alias and left the counter at %d; N152-1062 requires a retryable conflict or a refreshed 2, never a successful 1",
		form.name, final)
}

// TestN1521062BoltAutoCommitStaleCounterWait exercises the public Bolt
// transport's auto-commit path against an explicit transaction holder, on
// durable and write-behind Badger commits, for both entity kinds and the
// representative alias forms.
func TestN1521062BoltAutoCommitStaleCounterWait(t *testing.T) {
	for _, engineShape := range []struct {
		name        string
		writeBehind bool
	}{
		{name: "durable"},
		{name: "write-behind", writeBehind: true},
	} {
		t.Run(engineShape.name, func(t *testing.T) {
			store := nor213BoltStore(t, engineShape.writeBehind)
			_, port := startBoltIntegrationServer(t, store, boltIntegrationExplicitTx)
			waits := fixtureowner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
			for _, form := range n152BoltCounterForms() {
				t.Run(form.name, func(t *testing.T) {
					n152RunBoltCounterCase(t, port, waits, form)
				})
			}
		})
	}
}
