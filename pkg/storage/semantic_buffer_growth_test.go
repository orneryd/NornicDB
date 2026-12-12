package storage

import (
	"strings"
	"testing"
)

func semanticDocumentBatch() EntityTransactionRequest {
	body := strings.Repeat("abcdefgh", 4096)
	ops := make([]Operation, 128)
	for i := range ops {
		ops[i] = Operation{Type: OpUpdateNode, Node: &Node{
			ID: "test:doc", Properties: map[string]any{"body": body, "revision": int64(i)},
		}}
	}
	return EntityTransactionRequest{Namespace: "test", LogicalID: "doc", Operations: ops, Mode: CommitModeExplicit}
}

func BenchmarkSemanticDocumentBufferGrowth(b *testing.B) {
	request := semanticDocumentBatch()
	b.ReportAllocs()
	b.SetBytes(4 << 20)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			var encoder valueEncoder
			payload, err := encoder.entityTransaction(request)
			if err != nil || len(payload) < 4<<20 {
				b.Errorf("encoded %d bytes: %v", len(payload), err)
				return
			}
		}
	})
}

func TestSemanticColdDocumentBufferRoundTrip(t *testing.T) {
	request := semanticDocumentBatch()
	request.Operations[0].Node.Properties["bytes"] = []byte{0, 255, 32, 10}
	var encoder valueEncoder
	raw, err := encoder.entityTransaction(request)
	if err != nil {
		t.Fatal(err)
	}
	_, operations, err := DecodeEntityTransaction(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != len(request.Operations) {
		t.Fatalf("decoded %d operations, want %d", len(operations), len(request.Operations))
	}
	for i, op := range operations {
		got, want := op.Node.Properties, request.Operations[i].Node.Properties
		if got["body"] != want["body"] || got["revision"] != want["revision"] {
			t.Fatalf("document %d changed during round trip", i)
		}
	}
	got, ok := operations[0].Node.Properties["bytes"].([]byte)
	if !ok || string(got) != string([]byte{0, 255, 32, 10}) {
		t.Fatalf("decoded byte property as %T %v", operations[0].Node.Properties["bytes"], operations[0].Node.Properties["bytes"])
	}
}
