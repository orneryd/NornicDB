package audit

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLogStatementKeepsLiteralsOutOfAudit(t *testing.T) {
	var output bytes.Buffer
	logger := NewLoggerWithWriter(&output, Config{Enabled: true})
	require.NoError(t, logger.LogStatement("sub-1", "reader", "nornic", "RETURN 'private-literal' AS value", "http", false, true, ""))
	require.NoError(t, logger.LogStatement("sub-1", "reader", "nornic", "CREATE (:Secret {value: 'private-literal'})", "bolt", true, false, "statement_failed"))
	require.NotContains(t, output.String(), "private-literal")
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte{'\n'})
	require.Len(t, lines, 2)
	var read, write Event
	require.NoError(t, json.Unmarshal(lines[0], &read))
	require.NoError(t, json.Unmarshal(lines[1], &write))
	require.Equal(t, EventDataRead, read.Type)
	require.Equal(t, EventDataUpdate, write.Type)
	require.Equal(t, "reader", read.Username)
	require.NotEmpty(t, read.Metadata["statement_hash"])
	require.False(t, write.Success)
	require.Equal(t, "statement_failed", write.Reason)
}

func TestLogStatementLabelsEveryChangeAsAWrite(t *testing.T) {
	for change, label := range map[Change]string{
		Unclassified: "statement_read", NoChange: "statement_read",
		DataChange: "statement_write", AdministrationChange: "statement_write",
	} {
		var output bytes.Buffer
		logger := NewLoggerWithWriter(&output, Config{Enabled: true})
		require.NoError(t, logger.LogStatementChange("sub-1", "reader", "nornic", "anything", "http", change, true, ""))
		var event Event
		require.NoError(t, json.Unmarshal(output.Bytes(), &event))
		require.Equal(t, label, event.Action, "kind %d", change)
		require.Equal(t, label == "statement_write", event.Type == EventDataUpdate, "kind %d", change)
	}
}
