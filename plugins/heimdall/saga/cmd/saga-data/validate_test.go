package main

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestScannersAndManifestFailures(t *testing.T) {
	root := t.TempDir()
	good := filepath.Join(root, "good.jsonl")
	if err := os.WriteFile(good, []byte("{\"a\":1}\n\n{\"a\":1}\nnot-json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := newReporter()
	st, err := scanJSONL(good, "good.jsonl", fileStat{Kind: "jsonl"}, r)
	if err != nil || st.Rows != 2 || st.Duplicates != 1 || st.BlankLines != 1 {
		t.Fatal(st, err)
	}
	if len(r.issues) != 1 || r.issues[0].Code != "json-invalid" || r.issues[0].Line != 4 {
		t.Fatal(r.issues)
	}
	tsv := filepath.Join(root, "bad.tsv")
	if err := os.WriteFile(tsv, []byte("a\tb\n1\n2\t3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r = newReporter()
	st, err = scanTSV(tsv, "bad.tsv", fileStat{Kind: "tsv"}, r)
	if err != nil || st.Rows != 3 || st.Columns != 2 || len(r.issues) != 1 || r.issues[0].Code != "tsv-width" {
		t.Fatal(st, err, r.issues)
	}
	// Manifest path escape and content mismatch fail closed with counts.
	target := filepath.Join(root, "file.bin")
	if err := os.WriteFile(target, []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("wrong"))
	manifest := filepath.Join(root, "SHA256SUMS")
	content := hex.EncodeToString(sum[:]) + "  file.bin\n" +
		strings.Repeat("0", 64) + "  ../escape\n" + "short  file.bin\n"
	if err := os.WriteFile(manifest, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	r = newReporter()
	cs := verifyManifest(root, manifest, r)
	if cs.Files != 1 || cs.Mismatch != 1 || len(r.issues) != 3 {
		t.Fatal(cs, r.issues)
	}
	codes := map[string]bool{}
	for _, i := range r.issues {
		codes[i.Code] = true
	}
	for _, want := range []string{"checksum-mismatch", "manifest-path", "manifest-hash"} {
		if !codes[want] {
			t.Fatalf("missing %s in %v", want, r.issues)
		}
	}
}

func TestValidateWorkspaceFlagsEmptyPromptField(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{"reason", "scifact", "access", "clarify"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	ex := `{"task":"logic","split":"train","prompt":"Premise: p\nHypothesis: \nDoes this follow?\nAnswer:","answer":"No","x":[1,2],"y":[3]}` + "\n"
	if err := os.WriteFile(filepath.Join(root, "reason", "logic-train.jsonl"), []byte(`{"id":1,"premise":"p","hypothesis":"","label":"not-entailment"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// validateReasonExamples checks these canonical example files.
	for _, rel := range []string{"reason/examples.jsonl", "reason/v2/examples.jsonl", "reason/v3/examples.jsonl", "reason/moe/examples.jsonl"} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(ex), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rep, err := validateWorkspace(root)
	if err != nil {
		t.Fatal(err)
	}
	foundEmpty, foundRaw := false, false
	for _, i := range rep.Issues {
		if i.Severity == "error" && i.Code == "reason-empty-field" {
			foundEmpty = true
		}
		if i.Severity == "error" && i.Code == "reason-key" {
			foundRaw = true
		}
	}
	if !foundEmpty || !foundRaw {
		t.Fatalf("missing expected validation errors: %+v", rep.Issues)
	}
}
