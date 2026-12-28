package bolt

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/stretchr/testify/require"
)

// Every PULL and DISCARD is activity of the client, however few rows it takes and
// whether the answer is still made or complete. Once the client stops, the timeout ends
// the transaction.
func TestSmallTakesAreNotIdle(t *testing.T) {
	const timeout = time.Second
	port := startIdleEndServer(t, timeout)
	for _, query := range []string{"UNWIND range(1, 2500) AS i RETURN i", "UNWIND range(1, 2500) AS i RETURN i ORDER BY i"} {
		for _, take := range []string{"PULL 20", "DISCARD 20"} {
			t.Run(query+", "+take, func(t *testing.T) {
				t.Parallel()
				taken := "20 SUCCESS more"
				if take == "DISCARD 20" {
					taken = "0 SUCCESS more"
				}
				conn := openBoltTestConn(t, port)
				beginExplicitTransaction(t, conn, nil)
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, query))
				for range 9 {
					require.Equal(t, taken, openAnswerSay(t, conn, take))
					time.Sleep(timeout / 4)
				}
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))

				beginExplicitTransaction(t, conn, nil)
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, query))
				require.Equal(t, taken, openAnswerSay(t, conn, take))
				time.Sleep(2 * timeout)
				require.Contains(t, openAnswerSay(t, conn, "COMMIT"), "TransactionTimedOut")
			})
		}
	}
	// An older answer counts too, while a newer one is still made.
	conn := openBoltTestConn(t, port)
	beginExplicitTransaction(t, conn, nil)
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "UNWIND range(1, 900) AS i RETURN i"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "UNWIND range(1, 2500) AS i RETURN i"))
	for range 9 {
		require.Equal(t, "20 SUCCESS more", openAnswerSay(t, conn, "PULL 20 0"))
		time.Sleep(timeout / 4)
	}
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
}

// The rows that the client has taken do not count when it asks for another answer: what
// is left has to fit, whether the answer was still made or complete.
func TestTakenRowsAreGivenBackForTheNextStatement(t *testing.T) {
	params := map[string]any{"t": strings.Repeat("x", 10_000)}
	for _, tc := range []struct {
		query string
		limit int64
		takes []int
	}{
		{"UNWIND range(1, 900) AS i RETURN toString(i) + $t AS x", 6 * mib, []int{380, 400, 416, 420, 460}},
		{"UNWIND range(1, 900) AS i RETURN toString(i) + $t AS x", 20 * mib, []int{1, 899}},
		{"UNWIND range(1, 900) AS i RETURN toString(i) + $t AS x ORDER BY i", 20 * mib, []int{1, 500, 899}},
	} {
		for _, take := range tc.takes {
			t.Run(fmt.Sprintf("%d of %s", take, tc.query), func(t *testing.T) {
				f := newAnswerFixture(t, tc.limit)
				conn := openBoltTestConn(t, f.port)
				beginExplicitTransaction(t, conn, nil)
				require.NoError(t, SendRun(t, conn, tc.query, params, nil))
				_, _, failure := readBatch(t, conn)
				require.Empty(t, failure)
				require.Equal(t, fmt.Sprintf("%d SUCCESS more", take), openAnswerSay(t, conn, fmt.Sprintf("PULL %d", take)))
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RETURN 1"))
				left := int64(900-take) * 10_080 // the text and its row
				require.InDelta(t, left, f.policy.Reserved(), 100_000)
				require.Equal(t, fmt.Sprintf("%d SUCCESS", 900-take), openAnswerSay(t, conn, "PULL -1 0"))
				require.Equal(t, "1 SUCCESS", openAnswerSay(t, conn, "PULL -1 1"))
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
				f.requireNothingHeld(t)
			})
		}
	}
}

// ROUTE in a transaction leaves an open answer as RUN does, whether it is still made or
// complete.
func TestRouteLeavesAnOpenAnswer(t *testing.T) {
	f := newAnswerFixture(t, 8*mib)
	for _, rows := range []int{100, 3000} {
		conn := openBoltTestConn(t, f.port)
		beginExplicitTransaction(t, conn, nil)
		require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, fmt.Sprintf("UNWIND range(1, %d) AS i RETURN i", rows)))
		require.Equal(t, "10 SUCCESS more", openAnswerSay(t, conn, "PULL 10"))
		require.NoError(t, SendMessage(conn, []byte{0xB3, MsgRoute, 0xA0, 0x90, 0xC0}))
		_, table, failure := readBatch(t, conn)
		require.Empty(t, failure)
		require.Contains(t, table, "rt")
		require.Equal(t, fmt.Sprintf("%d SUCCESS", rows-10), openAnswerSay(t, conn, "PULL -1 0"))
		require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
		require.NoError(t, conn.Close())
		f.requireNothingHeld(t)
	}
}

// useUpRoom takes all that the memory limit has left.
func useUpRoom(policy *memory.Policy) (giveBack func()) {
	var leases []*memory.Lease
	for bytes := int64(64 * mib); bytes > 0; bytes /= 2 {
		for {
			lease, err := policy.Reserve(bytes)
			if err != nil {
				break
			}
			leases = append(leases, lease)
		}
	}
	return func() {
		for _, lease := range leases {
			lease.Release()
		}
	}
}

// A client whose answer was let in takes all of it, or gives it up, also while others have
// used up the room: a message that begins no work asks for none.
func TestAdmittedAnswerIsTakenWithoutRoom(t *testing.T) {
	params := map[string]any{"t": strings.Repeat("x", 2_000)}
	const query = "UNWIND range(1, 1500) AS i RETURN toString(i) + $t AS x ORDER BY i"
	for _, tc := range []struct {
		explicit bool
		says     [][2]string
	}{
		{false, [][2]string{{"PULL -1", "1500 SUCCESS"}}},
		{false, [][2]string{{"PULL 700", "700 SUCCESS more"}, {"PULL 1", "1 SUCCESS more"}, {"PULL 799", "799 SUCCESS"}}},
		{false, [][2]string{{"PULL 700", "700 SUCCESS more"}, {"DISCARD -1", "0 SUCCESS"}}},
		{false, [][2]string{{"PULL 700", "700 SUCCESS more"}, {"RESET", "0 SUCCESS"}}},
		{true, [][2]string{{"PULL 700 0", "700 SUCCESS more"}, {"PULL -1 0", "800 SUCCESS"}, {"COMMIT", "0 SUCCESS"}}},
		{true, [][2]string{{"PULL 700 0", "700 SUCCESS more"}, {"DISCARD 300 0", "0 SUCCESS more"}, {"PULL -1", "500 SUCCESS"}, {"ROLLBACK", "0 SUCCESS"}}},
		{true, [][2]string{{"PULL 700 0", "700 SUCCESS more"}, {"ROLLBACK", "0 SUCCESS"}}},
	} {
		t.Run(fmt.Sprint(tc.explicit, tc.says), func(t *testing.T) {
			f := newAnswerFixture(t, 8*mib)
			conn := openBoltTestConn(t, f.port)
			if tc.explicit {
				beginExplicitTransaction(t, conn, nil)
			}
			require.NoError(t, SendRun(t, conn, query, params, nil))
			_, _, failure := readBatch(t, conn)
			require.Empty(t, failure)
			giveBack := useUpRoom(f.policy)
			for _, say := range tc.says {
				require.Equal(t, say[1], openAnswerSay(t, conn, say[0]), say[0])
			}
			// What the answer held is free again, and new work gets in.
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RETURN 1"))
			require.Equal(t, "1 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
			giveBack()
			f.requireNothingHeld(t)
		})
	}
	t.Run("GOODBYE", func(t *testing.T) {
		f := newAnswerFixture(t, 8*mib)
		conn := openBoltTestConn(t, f.port)
		require.NoError(t, SendRun(t, conn, query, params, nil))
		_, _, failure := readBatch(t, conn)
		require.Empty(t, failure)
		giveBack := useUpRoom(f.policy)
		require.NoError(t, SendMessage(conn, []byte{0xB0, MsgGoodbye}))
		_, _, err := ReadMessage(conn)
		require.ErrorIs(t, err, io.EOF)
		giveBack()
		f.requireNothingHeld(t)
	})
	t.Run("RUN", func(t *testing.T) {
		f := newAnswerFixture(t, 8*mib)
		conn := openBoltTestConn(t, f.port)
		defer useUpRoom(f.policy)()
		require.Equal(t, "0 "+memoryRefused, openAnswerSay(t, conn, "RETURN 1"))
	})
}

// The rows taken of an older, complete answer are free before the rest of the open answer
// is taken into memory for the next statement: that asks for all it has left.
func TestTakenRowsAreGivenBackBeforeTheOpenAnswerIsTaken(t *testing.T) {
	params := map[string]any{"t": strings.Repeat("x", 10_000)}
	f := newAnswerFixture(t, 16*mib)
	for _, next := range []string{"RUN", "ROUTE"} {
		t.Run(next, func(t *testing.T) {
			conn := openBoltTestConn(t, f.port)
			beginExplicitTransaction(t, conn, nil)
			for _, query := range []string{"UNWIND range(1, 900) AS i RETURN toString(i) + $t AS x ORDER BY i", "UNWIND range(1, 1450) AS i RETURN toString(i) + $t AS x"} {
				require.NoError(t, SendRun(t, conn, query, params, nil))
				_, _, failure := readBatch(t, conn)
				require.Empty(t, failure)
			}
			require.Equal(t, "890 SUCCESS more", openAnswerSay(t, conn, "PULL 890 0"))
			if next == "RUN" {
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RETURN 1"))
			} else {
				require.NoError(t, SendMessage(conn, []byte{0xB3, MsgRoute, 0xA0, 0x90, 0xC0}))
				_, table, failure := readBatch(t, conn)
				require.Empty(t, failure)
				require.Contains(t, table, "rt")
			}
			require.Equal(t, "1450 SUCCESS", openAnswerSay(t, conn, "PULL -1 1"))
			require.Equal(t, "10 SUCCESS", openAnswerSay(t, conn, "PULL -1 0"))
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "ROLLBACK"))
			require.NoError(t, conn.Close())
			f.requireNothingHeld(t)
		})
	}
}

// The rows of a complete answer are given back with the PULL or DISCARD that takes them,
// not with the next statement; and those rows are not taken from the cache, which has the
// same list.
func TestTakenRowsAreGivenBackWithTheirPull(t *testing.T) {
	const query, rows = "UNWIND range(1, 900) AS i RETURN i, toString(i) + $t AS x ORDER BY i", 900
	f := newAnswerFixture(t, 20*mib)
	for _, size := range []int{1000, 10_000} { // the first is cached
		params := map[string]any{"t": strings.Repeat("x", size)}
		for range 2 {
			conn := openBoltTestConn(t, f.port)
			beginExplicitTransaction(t, conn, nil)
			require.NoError(t, SendRun(t, conn, query, params, nil))
			_, _, failure := readBatch(t, conn)
			require.Empty(t, failure)
			all, left := f.policy.Reserved(), rows
			next := int64(1)
			for _, take := range []string{"PULL 1", "PULL 499", "DISCARD 100", "PULL 250"} {
				word, number, _ := strings.Cut(take, " ")
				count, err := strconv.Atoi(number)
				require.NoError(t, err)
				options, kind := encodePackStreamMap(map[string]any{"n": int64(count), "qid": int64(0)}), byte(MsgPull)
				if word == "DISCARD" {
					kind = MsgDiscard
				}
				require.NoError(t, SendMessage(conn, append([]byte{0xB1, kind}, options...)))
				records, success, failure := readBatch(t, conn)
				require.Empty(t, failure)
				require.Equal(t, true, success["has_more"])
				for index, record := range records {
					require.Equal(t, next+int64(index), record[0], take)
				}
				next += int64(count)
				left -= count
				require.InDelta(t, float64(all)*float64(left)/rows, f.policy.Reserved(), 70_000, take) // PULL itself reserves nothing
			}
			require.Equal(t, "50 SUCCESS", openAnswerSay(t, conn, "PULL -1 0"))
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
			require.NoError(t, conn.Close())
			f.requireNothingHeld(t)
		}
	}
}
