//go:build graphmetal && cgo

package graphrows

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"
)

func TestMetal(t *testing.T) {
	path := os.Getenv("HGRN_IMAGE")
	if path == "" {
		t.Skip("set HGRN_IMAGE for Metal comparison")
	}
	m, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	gpu, err := newMetal(m)
	if err != nil {
		t.Fatal(err)
	}
	defer gpu.close()
	t.Log(gpu.name())
	ids, err := m.encode("The day after Monday is")
	if err != nil {
		t.Fatal(err)
	}
	var s state
	for j, id := range ids {
		v, e := m.step(t.Context(), &s, id)
		if e != nil {
			t.Fatal(e)
		}
		cpu := make([]float32, classes)
		project(v, m.head, cpu, nil)
		scores, e := gpu.run(t.Context(), ids[:j+1], nil)
		if e != nil {
			t.Fatal(e)
		}
		if a, b := slices.Index(scores, slices.Max(scores)), slices.Index(cpu, slices.Max(cpu)); a != b {
			t.Fatalf("token %d got %d, want %d", j, a, b)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := gpu.run(ctx, ids, nil); e == nil {
		t.Fatal("canceled inference")
	}
	for _, bad := range [][]int{nil, {-1}, {classes}, make([]int, 513)} {
		if _, err := gpu.run(t.Context(), bad, nil); err == nil {
			t.Fatal("accepted invalid tokens")
		}
	}
	var want []int
	for r := -1; r < 3; r++ {
		var h state
		if _, err = gpu.run(t.Context(), ids[:len(ids)-1], &h); err != nil {
			t.Fatal(err)
		}
		id := ids[len(ids)-1]
		var tokens []int
		start := time.Now()
		for range 32 {
			logits, e := gpu.run(t.Context(), []int{id}, &h)
			if e != nil {
				t.Fatal(e)
			}
			id = slices.Index(logits, slices.Max(logits))
			tokens = append(tokens, id)
		}
		fmt.Println("DECODE", r, len(tokens), time.Since(start).Microseconds())
		if r < 0 {
			want = tokens
			t.Log(tokens)
		}
		if tokens[0] != 272 || !slices.Equal(want, tokens) {
			t.Fatal(tokens)
		}
	}

	gpu.close()
	if gpu.name() != "" {
		t.Fatal("closed device")
	}
	if _, err := gpu.run(t.Context(), ids, nil); err == nil {
		t.Fatal("used closed device")
	}
}
