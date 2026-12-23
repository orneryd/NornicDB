package testfixture

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const fixtureRollbackScenarioEnv = "NORNIC_FIXTURE_ROLLBACK_SCENARIO"

// fixtureRollbackTransaction is the transaction the namespace fixture opens:
// the begin result owes only SetNamespace and Rollback. Rollback records the
// call and returns the planted outcome.
type fixtureRollbackTransaction struct {
	namespace string
	rollback  error
	rollbacks int
}

func (tx *fixtureRollbackTransaction) SetNamespace(namespace string) error {
	tx.namespace = namespace
	return nil
}

func (tx *fixtureRollbackTransaction) Rollback() error {
	tx.rollbacks++
	return tx.rollback
}

func beginFixtureRollbackTransaction(tx *fixtureRollbackTransaction) func(context.Context, struct{}) (*fixtureRollbackTransaction, error) {
	return func(context.Context, struct{}) (*fixtureRollbackTransaction, error) { return tx, nil }
}

func TestFixtureReportsRollbackError(t *testing.T) {
	t.Run("rollback error", func(t *testing.T) {
		output, err := fixtureRollbackChild(t, "rollback error")
		if err == nil {
			t.Fatalf("rollback failure passed its testing owner: %s", output)
		}
		for _, want := range []string{"--- FAIL: TestFixtureRollbackChild", "planted rollback failure"} {
			if !strings.Contains(output, want) {
				t.Errorf("missing rollback-failure evidence %q: %s", want, output)
			}
		}
	})

	t.Run("control nil rollback", func(t *testing.T) {
		output, err := fixtureRollbackChild(t, "control nil rollback")
		if err != nil {
			t.Fatalf("clean rollback failed its testing owner: %v: %s", err, output)
		}
	})
}

func TestFixtureRollbackOwner(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(map[bool]string{true: "committed", false: "rolled back"}[commit], func(t *testing.T) {
			engine, err := OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
			if err != nil {
				t.Fatal(err)
			}
			tx := NamespaceTransaction(t, engine.BeginTransaction, storage.OrdinaryBegin, "tenant")
			const id = "tenant:doc"
			if _, err := tx.CreateNode(t.Context(), &storage.Node{ID: id}); err != nil {
				t.Fatal(err)
			}
			if commit {
				err = tx.Commit()
			} else {
				err = tx.Rollback()
			}
			if err != nil {
				t.Fatal(err)
			}
			node, err := engine.GetStoredNode(t.Context(), id)
			if commit {
				if err != nil || node == nil || node.ID != id {
					t.Fatalf("committed node: %v, %v", node, err)
				}
			} else if !errors.Is(err, storage.ErrNotFound) || node != nil {
				t.Fatalf("rolled back node: %v, %v", node, err)
			}
		})
	}
}

func fixtureRollbackChild(t *testing.T, scenario string) (string, error) {
	t.Helper()
	command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestFixtureRollbackChild$", "-test.count=1")
	command.Env = append(os.Environ(), fixtureRollbackScenarioEnv+"="+scenario)
	output, err := command.CombinedOutput()
	return string(output), err
}

func TestFixtureRollbackChild(t *testing.T) {
	scenario := os.Getenv(fixtureRollbackScenarioEnv)
	if scenario == "" {
		t.Skip("executed by the parent subprocess contract")
	}
	tx := &fixtureRollbackTransaction{}
	if scenario == "rollback error" {
		tx.rollback = errors.New("planted rollback failure")
	}
	t.Cleanup(func() {
		if tx.namespace != "tenant" || tx.rollbacks != 1 {
			t.Errorf("fixture cleanup: %+v", tx)
		}
	})
	NamespaceTransaction(t, beginFixtureRollbackTransaction(tx), struct{}{}, "tenant")
}
