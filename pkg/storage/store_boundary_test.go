package storage

import (
	"flag"
	"fmt"
	"os"
	"reflect"
	"runtime/debug"
	"sync/atomic"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
)

func TestMain(m *testing.M) {
	flag.Parse()
	if bench := flag.Lookup("test.bench"); bench == nil || bench.Value.String() == "" {
		lockHoldHooks = lockHolds
	}
	writerReadsHook = requireNotedWriterReads
	if os.Getenv("NORNICDB_TEST_RENEW_WRITERS") != "" {
		// Every commit of every test compares its reads itself.
		writerRenewal = writerRenewalRule{}
	}
	code := checkStorageLockHolds(fixtureowner.Run(m, "storage"))
	if missed := unnotedWriterReads.Load(); missed != 0 && code == 0 {
		fmt.Printf("FAIL: %d commits had read something that was not noted\n", missed)
		code = 1
	}
	os.Exit(code)
}

var unnotedWriterReads atomic.Int64

// requireNotedWriterReads fails the tests when a transaction has read something
// through its Badger transaction that it did not note: Badger has recorded another
// number of reads (writerReads). It runs on any goroutine, so it counts and prints,
// and TestMain fails.
func requireNotedWriterReads(tx *BadgerTransaction) {
	if tx.writerReads.incomplete {
		return
	}
	recorded := reflect.ValueOf(tx.badgerTx).Elem().FieldByName("reads").Len()
	if noted := len(tx.writerReads.noted); noted != recorded {
		classes := map[string]int{}
		for _, read := range tx.writerReads.noted {
			classes[fmt.Sprintf("%x", read.key[:1])]++
		}
		unnotedWriterReads.Add(1)
		fmt.Printf("UNNOTED transaction %s noted %d reads %v, Badger recorded %d; %d operations\n%s\n", tx.ID, noted, classes, recorded, len(tx.operations), debug.Stack())
	}
}
