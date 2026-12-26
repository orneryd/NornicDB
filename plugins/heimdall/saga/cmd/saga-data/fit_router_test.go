package main

import (
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestFitRouterWritesBoundNativeRouter(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "reason", "v2")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	add := func(task, split, prompt string, x, y []int) {
		b, err := json.Marshal(map[string]any{"task": task, "split": split, "prompt": prompt, "x": x, "y": y})
		if err != nil {
			t.Fatal(err)
		}
		raw = append(append(raw, b...), '\n')
	}
	for i := 0; i < 4; i++ {
		for _, split := range []string{"train", "tune", "validation"} {
			add("logic", split, "logic-"+split+string(rune('a'+i)), []int{1, 10 + i, 20 + i}, []int{3})
			add("gsm", split, "gsm-"+split+string(rune('a'+i)), []int{1, 30 + i, 40 + i}, []int{3})
			add("derivatives", split, "calc-"+split+string(rune('a'+i)), []int{1, 50 + i, 60 + i}, []int{3})
			add("break", split, "break-"+split+string(rune('a'+i)), []int{1, 70 + i, 80 + i}, []int{3})
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "examples.jsonl"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	experts := filepath.Join(root, "reason", "moe")
	if err := os.MkdirAll(experts, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range routerNames {
		if err := os.WriteFile(filepath.Join(experts, name+".bin"), []byte("expert-"+name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(t.TempDir(), "router.bin")
	report := filepath.Join(t.TempDir(), "report.json")
	if err := runFitRouter([]string{"-root", root, "-steps", "20", "-lr", "5", "-out", out, "-report", report}); err != nil {
		t.Fatal(err)
	}
	router, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(router) != routerFeatures*routerClasses+len(routerNames)*32 {
		t.Fatal("router length", len(router))
	}
	pos := routerFeatures * routerClasses
	for _, name := range routerNames {
		data, err := os.ReadFile(filepath.Join(experts, name+".bin"))
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(data)
		if string(router[pos:pos+32]) != string(digest[:]) {
			t.Fatalf("digest %s mismatch", name)
		}
		pos += 32
	}
	var rep map[string]any
	data, err := os.ReadFile(report)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &rep); err != nil {
		t.Fatal(err)
	}
	for _, split := range []string{"train", "tune", "validation"} {
		item := rep[split].(map[string]any)
		if item["correct"] != float64(16) || item["total"] != float64(16) {
			t.Fatalf("%s accuracy %v", split, item)
		}
	}
	// Deterministic rerun must be byte-identical.
	out2 := filepath.Join(t.TempDir(), "router2.bin")
	if err := runFitRouter([]string{"-root", root, "-steps", "20", "-lr", "5", "-out", out2, "-report", "-"}); err != nil {
		t.Fatal(err)
	}
	router2, err := os.ReadFile(out2)
	if err != nil {
		t.Fatal(err)
	}
	if string(router) != string(router2) {
		t.Fatal("router fit not deterministic")
	}
}

func TestLoadRouterExamplesRejectsInvalid(t *testing.T) {
	write := func(s string) string {
		p := filepath.Join(t.TempDir(), "examples.jsonl")
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if _, dropped, err := loadRouterExamples(write(`{"task":"gsm","split":"train","prompt":"p","x":[1,2],"y":[3]}`+"\n"), false); err != nil || dropped != 0 {
		t.Fatal(err, dropped)
	}
	for _, line := range []string{
		`{"task":"unknown","split":"train","prompt":"p","x":[1,2],"y":[3]}`,
		`{"task":"gsm","split":"train","prompt":"p","x":[0,2],"y":[3]}`,
		`{"task":"gsm","split":"train","prompt":"p","x":[1,99999],"y":[3]}`,
		`{"task":"gsm","split":"train","prompt":"p","x":[1,2],"y":[3]} ` + "\n" + `{"task":"gsm","split":"tune","prompt":"p","x":[1,2],"y":[3]}`,
	} {
		if _, _, err := loadRouterExamples(write(line+"\n"), false); err == nil {
			t.Fatalf("accepted invalid router examples %q", line)
		}
	}
	malformed := `{"task":"logic","split":"train","prompt":"Premise: x\nHypothesis: \nDoes this follow?","x":[1,2],"y":[3]}` + "\n"
	if _, _, err := loadRouterExamples(write(malformed), false); err == nil {
		t.Fatal("accepted malformed prompt field")
	}
	rows, dropped, err := loadRouterExamples(write(malformed+`{"task":"gsm","split":"train","prompt":"p","x":[1,2],"y":[3]}`+"\n"), true)
	if err != nil || dropped != 1 || len(rows) != 1 {
		t.Fatal(rows, dropped, err)
	}
}
