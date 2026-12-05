package storage

import (
	"bytes"
	"path/filepath"
	"strconv"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
)

// BenchmarkBadgerEncryptionSuites compares the same small stored-node workload
// with explicit plaintext, AES-256, and XChaCha20-Poly1305 physical stores.
// Run subbenchmarks serially; results cover the storage API, not a full query.
func BenchmarkBadgerEncryptionSuites(b *testing.B) {
	for _, tc := range []struct {
		name, suite string
		key         []byte
	}{
		{name: "plaintext"},
		{name: "aes-256", suite: BadgerEncryptionAES256, key: bytes.Repeat([]byte{0x41}, 32)},
		{name: "xchacha20-poly1305", suite: BadgerEncryptionXChaCha20Poly1305, key: bytes.Repeat([]byte{0x58}, 32)},
	} {
		for _, operation := range []string{"write", "read"} {
			b.Run(tc.name+"/"+operation, func(b *testing.B) {
				root := filepath.Join(b.TempDir(), "store")
				engine, err := fixtureowner.TrackResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: root, LowMemory: true, EncryptionKey: tc.key, EncryptionSuite: tc.suite}))
				if err != nil {
					b.Fatal(err)
				}
				defer engine.Close()
				payload := bytes.Repeat([]byte("data"), 1024)
				if operation == "read" {
					for i := 0; i < 256; i++ {
						if _, err := engine.CreateNode(b.Context(), &Node{ID: NodeID("nornic:bench-" + strconv.Itoa(i)), Labels: []string{"Benchmark"}, Properties: map[string]any{"payload": string(payload)}}); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					id := NodeID("nornic:bench-" + strconv.Itoa(i))
					if operation == "write" {
						if _, err := engine.CreateNode(b.Context(), &Node{ID: id, Labels: []string{"Benchmark"}, Properties: map[string]any{"payload": string(payload)}}); err != nil {
							b.Fatal(err)
						}
					} else {
						if _, err := engine.GetNode(b.Context(), NodeID("nornic:bench-"+strconv.Itoa(i%256))); err != nil {
							b.Fatal(err)
						}
					}
				}
				b.StopTimer()
			})
		}
	}
}
