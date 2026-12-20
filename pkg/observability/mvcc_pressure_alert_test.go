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
