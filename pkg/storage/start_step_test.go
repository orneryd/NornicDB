package storage

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStartStepTellsWhatALongStepDoes(t *testing.T) {
	run := func(t *testing.T, took time.Duration) []string {
		var text bytes.Buffer
		synctest.Test(t, func(t *testing.T) {
			done := 0
			step := BeginStartStep(slog.New(slog.NewTextHandler(&text, nil)), "reading the journal", func() []any { done++; return []any{"records", done * 100} }, "files", 2)
			time.Sleep(took)
			synctest.Wait()
			step.End()
			step.End()
			time.Sleep(time.Minute) // nothing comes after the end
			synctest.Wait()
		})
		var lines []string
		for line := range strings.Lines(text.String()) {
			_, line, _ = strings.Cut(line, "msg=")
			lines = append(lines, strings.TrimSpace(line))
		}
		return lines
	}
	require.Empty(t, run(t, 900*time.Millisecond), "a short step leaves no line")
	require.Equal(t, []string{
		`"start: reading the journal" files=2`,
		`"start: still reading the journal" for_seconds=11 records=100`,
		`"start: still reading the journal" for_seconds=21 records=200`,
		`"start: ended reading the journal" seconds=25.5`,
	}, run(t, 25500*time.Millisecond))
	BeginStartStep(nil, "without a log", nil).End()
}

// A long opening names the reading of the store and how much there is.
func TestStartStepSizesNameWhatThereIs(t *testing.T) {
	s := newReadingTestStore(t, 3, 50, 10)
	require.NoError(t, s.Close())
	size := storeFileSize(s.dir, ".sst", ".vlog")
	require.Equal(t, []any{"store", s.dir}, size[:2])
	require.Positive(t, size[3])
	require.Equal(t, []any{"store", "nowhere", "files", 0, "megabytes", int64(0)}, storeFileSize("nowhere", ".sst"))
	r := &storeReading{}
	require.Nil(t, r.progress())
}
