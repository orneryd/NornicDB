package observability

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMVCCPressureAlertSelectsOneHotHighBand(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "docs", "operations", "alerts", "nornicdb-alerts-v1.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(data), "\n")
	for i, line := range lines {
		if strings.TrimSpace(line) != "- alert: NornicDBMVCCPressureHigh" {
			continue
		}
		if i+1 >= len(lines) {
			t.Fatal("pressure alert has no expression")
		}
		expr := strings.TrimSpace(lines[i+1])
		if !strings.Contains(expr, `band=~"high|critical"`) || !strings.Contains(expr, "== 1") {
			t.Fatalf("pressure alert cannot select a high or critical one-hot band: %s", expr)
		}
		return
	}
	t.Fatal("MVCC pressure alert is missing")
}

// The journal grows with the store between two recovery snapshots, so a fixed
// size would warn about every healthy large store.
func TestWALLagAlertFollowsTheSizeOfTheStore(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "docs", "operations", "alerts", "nornicdb-alerts-v1.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	_, alert, found := strings.Cut(string(data), "- alert: NornicDBWALLagHigh")
	alert, _, _ = strings.Cut(alert, "- alert:")
	if !found || !strings.Contains(alert, "nornicdb_storage_wal_lag_bytes") || !strings.Contains(alert, "sum by (job, instance) (nornicdb_storage_bytes{") {
		t.Fatalf("the WAL lag alert does not compare the journal with the stored data:%s", alert)
	}
}
