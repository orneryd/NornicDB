package storage

import (
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/binary"
	"fmt"
	"runtime"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// nativeRestoreValidationBackup writes a native backup of nodes whose
// properties populate the property-key dictionary.
func nativeRestoreValidationBackup(tb testing.TB, nodes int) []byte {
	tb.Helper()
	source, err := fixtureowner.TrackResult[*BadgerEngine](tb, ErrStorageClosed)(NewBadgerEngine(tb.TempDir()))
	require.NoError(tb, err)
	defer source.Close()
	for i := 0; i < nodes; i++ {
		_, err := source.CreateNode(context.Background(), &Node{
			ID:         NodeID(fmt.Sprintf("validation:n%d", i)),
			Labels:     []string{"Doc"},
			Properties: map[string]interface{}{"name": fmt.Sprintf("doc %d", i), "rank": i, fmt.Sprintf("key%d", i%7): true},
		})
		require.NoError(tb, err)
	}
	var backup bytes.Buffer
	require.NoError(tb, source.BackupTo(context.Background(), &backup))
	return backup.Bytes()
}

// nativeBackupV2Frames wraps already serialized Badger frames in the native
// backup prefix and a valid completion proof.
func nativeBackupV2Frames(frames []byte) []byte {
	digest := sha512.Sum384(frames)
	stream := make([]byte, 0, len(nativeBackupV2Prefix)+len(frames)+nativeBackupV2FooterSize)
	stream = append(stream, nativeBackupV2Prefix...)
	stream = append(stream, frames...)
	stream = append(stream, nativeBackupV2FooterMagic[:]...)
	stream = binary.LittleEndian.AppendUint64(stream, uint64(len(frames)))
	return append(stream, digest[:]...)
}

// BenchmarkNativeRestoreValidationCost compares validating a native backup
// with loading the same stream into a live store.
func BenchmarkNativeRestoreValidationCost(b *testing.B) {
	backup := nativeRestoreValidationBackup(b, 2000)
	b.Run("validate", func(b *testing.B) {
		var allocated uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			stage, err := stageNativeBackup(context.Background(), bytes.NewReader(backup), false)
			runtime.ReadMemStats(&after)
			if err != nil {
				b.Fatal(err)
			}
			stage.close()
			allocated = after.TotalAlloc - before.TotalAlloc
		}
		b.ReportMetric(float64(allocated)/float64(len(backup)), "alloc-x-payload")
	})
	b.Run("restoreFrom", func(b *testing.B) {
		engine, err := fixtureowner.TrackResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngine(b.TempDir()))
		if err != nil {
			b.Fatal(err)
		}
		defer engine.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := engine.RestoreFrom(context.Background(), bytes.NewReader(backup)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// TestNativeRestoreValidationDoesNotLoadSecondStore is the regression for
// N152-649: validation must inspect the staged stream without loading the
// entire backup into a second Badger store, whose writes and compaction cost
// about as much as the live load.
func TestNativeRestoreValidationDoesNotLoadSecondStore(t *testing.T) {
	backup := nativeRestoreValidationBackup(t, 2000)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	stage, err := stageNativeBackup(context.Background(), bytes.NewReader(backup), false)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	stage.close()
	allocated := after.TotalAlloc - before.TotalAlloc
	limit := uint64(16*len(backup) + 4<<20)
	require.Less(t, allocated, limit,
		"validation allocated %d bytes for a %d-byte backup; it must not load a second store", allocated, len(backup))
}

// TestBadgerEngine_RestoreMalformedFrameKeepsLiveData preserves the content
// check Badger's loader performed: a frame with a valid completion proof whose
// payload does not decode as a KVList is rejected before any live mutation.
func TestBadgerEngine_RestoreMalformedFrameKeepsLiveData(t *testing.T) {
	frames := binary.LittleEndian.AppendUint64(nil, 1)
	frames = append(frames, 0xff)
	stream := nativeBackupV2Frames(frames)

	target := newIsolatedBadgerEngine(t)
	_, err := target.CreateNode(context.Background(), &Node{
		ID:         NodeID("validation:live"),
		Labels:     []string{"Live"},
		Properties: map[string]interface{}{"name": "must survive"},
	})
	require.NoError(t, err)

	require.Error(t, target.RestoreFrom(context.Background(), bytes.NewReader(stream)))
	node, err := target.GetNode(context.Background(), NodeID("validation:live"))
	require.NoError(t, err)
	require.Equal(t, "must survive", node.Properties["name"])
}
