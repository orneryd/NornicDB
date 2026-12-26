package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const (
	vocabSize   = 32000
	contextSize = 2048
)

var (
	reasonTasks  = map[string]bool{"derivatives": true, "integrals": true, "limits": true, "formal": true, "logic": true, "gsm": true, "break": true}
	reasonSplits = map[string]bool{"train": true, "validation": true, "tune": true}
	roleNames    = map[string]bool{"OBJECTIVE": true, "METHODS": true, "RESULTS": true, "CONCLUSIONS": true, "BACKGROUND": true}
	verdicts     = map[string]bool{"SUPPORT": true, "CONTRADICT": true, "UNKNOWN": true, "NO_EVIDENCE": true, "NEI": true}
)

type issue struct {
	Severity string `json:"severity"`
	File     string `json:"file,omitempty"`
	Line     int    `json:"line,omitempty"`
	Code     string `json:"code"`
	Message  string `json:"message"`
}

type reporter struct {
	issues   []issue
	counts   map[string]int
	suppress map[string]int
}

func newReporter() *reporter {
	return &reporter{counts: map[string]int{}, suppress: map[string]int{}}
}

func (r *reporter) add(severity, file string, line int, code, format string, args ...any) {
	key := severity + "\x00" + code
	r.counts[key]++
	if r.counts[key] > 12 {
		r.suppress[key]++
		return
	}
	r.issues = append(r.issues, issue{Severity: severity, File: file, Line: line, Code: code, Message: fmt.Sprintf(format, args...)})
}

func (r *reporter) errorf(file string, line int, code, format string, args ...any) {
	r.add("error", file, line, code, format, args...)
}
func (r *reporter) warnf(file string, line int, code, format string, args ...any) {
	r.add("warning", file, line, code, format, args...)
}

type fileStat struct {
	Path       string         `json:"path"`
	Kind       string         `json:"kind"`
	Bytes      int64          `json:"bytes"`
	Rows       int            `json:"rows"`
	BlankLines int            `json:"blank_lines,omitempty"`
	Columns    int            `json:"columns,omitempty"`
	Fields     map[string]int `json:"fields,omitempty"`
	Duplicates int            `json:"duplicate_lines,omitempty"`
	Types      map[string]int `json:"types,omitempty"`
}

type checksumStat struct {
	Manifest string `json:"manifest"`
	Files    int    `json:"files"`
	Missing  int    `json:"missing,omitempty"`
	Mismatch int    `json:"mismatch,omitempty"`
}

type validateReport struct {
	Root       string           `json:"root"`
	Files      []fileStat       `json:"files"`
	Checksums  []checksumStat   `json:"checksums"`
	Datasets   []map[string]any `json:"datasets"`
	Issues     []issue          `json:"issues"`
	Summary    map[string]any   `json:"summary"`
	Counts     map[string]int   `json:"issue_counts_by_code"`
	Suppressed map[string]int   `json:"suppressed_issue_counts"`
}

func runValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	root := fs.String("root", ".", "research workspace root containing reason/, scifact/, access/ and clarify/")
	out := fs.String("out", "-", "write JSON report here (or - for stdout)")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	abs, err := filepath.Abs(*root)
	if err != nil {
		return err
	}
	rep, err := validateWorkspace(abs)
	if err != nil {
		return err
	}
	if err := writeJSON(*out, rep); err != nil {
		return err
	}
	errs, warns := 0, 0
	for _, i := range rep.Issues {
		if i.Severity == "error" {
			errs++
		} else {
			warns++
		}
	}
	fmt.Fprintf(os.Stderr, "validated %d files, errors=%d warnings=%d\n", len(rep.Files), errs, warns)
	if errs > 0 || len(rep.Suppressed) > 0 {
		return errors.New("dataset integrity errors found")
	}
	return nil
}

func validateWorkspace(root string) (*validateReport, error) {
	rep := &validateReport{Root: root, Checksums: []checksumStat{}, Datasets: []map[string]any{}, Issues: []issue{}, Summary: map[string]any{}}
	r := newReporter()
	var paths []string
	for _, dir := range []string{"reason", "scifact", "access", "clarify"} {
		base := filepath.Join(root, dir)
		if _, err := os.Stat(base); errors.Is(err, os.ErrNotExist) {
			r.errorf(dir, 0, "missing-root", "expected dataset directory is missing")
			continue
		}
		err := filepath.WalkDir(base, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == ".git" || d.Name() == "__pycache__" {
					return filepath.SkipDir
				}
				return nil
			}
			ext := strings.ToLower(filepath.Ext(path))
			switch ext {
			case ".jsonl", ".tsv", ".parquet":
				paths = append(paths, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(paths)
	for _, path := range paths {
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		st, err := validateFile(path, rel, r)
		if err != nil {
			r.errorf(rel, 0, "file-read", "%v", err)
			continue
		}
		st.Path = rel
		rep.Files = append(rep.Files, st)
	}
	manifests := findManifests(root)
	for _, m := range manifests {
		rep.Checksums = append(rep.Checksums, verifyManifest(root, m, r))
	}
	rep.Datasets = validateDatasets(root, r)
	rep.Issues = r.issues
	rep.Counts = map[string]int{}
	errs, warns := 0, 0
	for k, v := range r.counts {
		rep.Counts[k] = v
		if strings.HasPrefix(k, "error\x00") {
			errs += v
		} else {
			warns += v
		}
	}
	rep.Suppressed = r.suppress
	var totalBytes int64
	totalRows := 0
	kinds := map[string]int{}
	for _, f := range rep.Files {
		totalBytes += f.Bytes
		totalRows += f.Rows
		kinds[f.Kind]++
	}
	rep.Summary = map[string]any{
		"files": len(rep.Files), "kinds": kinds, "bytes": totalBytes, "rows": totalRows,
		"errors": errs, "warnings": warns,
		"manifests":         len(rep.Checksums),
		"checksum_missing":  sumChecksum(rep.Checksums, true),
		"checksum_mismatch": sumChecksum(rep.Checksums, false),
	}
	return rep, nil
}

func sumChecksum(cs []checksumStat, missing bool) int {
	n := 0
	for _, c := range cs {
		if missing {
			n += c.Missing
		} else {
			n += c.Mismatch
		}
	}
	return n
}

func validateFile(path, rel string, r *reporter) (fileStat, error) {
	st := fileStat{Kind: strings.TrimPrefix(strings.ToLower(filepath.Ext(path)), ".")}
	info, err := os.Stat(path)
	if err != nil {
		return st, err
	}
	st.Bytes = info.Size()
	switch st.Kind {
	case "jsonl":
		st, err = scanJSONL(path, rel, st, r)
	case "tsv":
		st, err = scanTSV(path, rel, st, r)
	case "parquet":
		st, err = scanParquet(path, rel, st, r)
	}
	return st, err
}

func scanJSONL(path, rel string, st fileStat, r *reporter) (fileStat, error) {
	f, err := os.Open(path)
	if err != nil {
		return st, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	types := map[string]int{}
	seen := map[string]int{}
	for lineNo := 1; ; lineNo++ {
		line, err := br.ReadString('\n')
		if err != nil && err != io.EOF {
			return st, err
		}
		if len(line) == 0 && err == io.EOF {
			break
		}
		trim := strings.TrimSpace(line)
		if trim == "" {
			if len(line) > 0 {
				st.BlankLines++
			}
			if err == io.EOF {
				break
			}
			continue
		}
		if !json.Valid([]byte(trim)) {
			r.errorf(rel, lineNo, "json-invalid", "line is not valid JSON")
		} else {
			st.Rows++
			switch trim[0] {
			case '{':
				types["object"]++
			case '[':
				types["array"]++
			default:
				types["scalar"]++
			}
			if prev, ok := seen[trim]; ok {
				st.Duplicates++
				_ = prev
			} else {
				seen[trim] = lineNo
			}
		}
		if err == io.EOF {
			break
		}
	}
	st.Types = types
	return st, nil
}

func scanTSV(path, rel string, st fileStat, r *reporter) (fileStat, error) {
	f, err := os.Open(path)
	if err != nil {
		return st, err
	}
	defer f.Close()
	cr := csv.NewReader(bufio.NewReaderSize(f, 1<<20))
	cr.Comma = '\t'
	cr.FieldsPerRecord = -1
	cr.LazyQuotes = true
	cr.ReuseRecord = false
	cols := -1
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			r.errorf(rel, 0, "tsv-invalid", "CSV/TSV parse error: %v", err)
			break
		}
		st.Rows++
		if cols < 0 {
			cols = len(rec)
			st.Columns = cols
		} else if len(rec) != cols {
			r.errorf(rel, st.Rows, "tsv-width", "row has %d columns, expected %d", len(rec), cols)
		}
	}
	if st.Rows == 0 {
		r.errorf(rel, 0, "tsv-empty", "TSV file has no rows")
	}
	return st, nil
}

func scanParquet(path, rel string, st fileStat, r *reporter) (fileStat, error) {
	rdr, err := file.OpenParquetFile(path, false)
	if err != nil {
		r.errorf(rel, 0, "parquet-open", "%v", err)
		return st, nil
	}
	defer rdr.Close()
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.NewGoAllocator())
	if err != nil {
		r.errorf(rel, 0, "parquet-arrow", "%v", err)
		return st, nil
	}
	schema, err := fr.Schema()
	if err != nil {
		r.errorf(rel, 0, "parquet-schema", "%v", err)
		return st, nil
	}
	st.Columns = schema.NumFields()
	if st.Columns == 0 {
		r.errorf(rel, 0, "parquet-empty-schema", "parquet schema has no fields")
	}
	rr, err := fr.GetRecordReader(context.Background(), nil, nil)
	if err != nil {
		r.errorf(rel, 0, "parquet-reader", "%v", err)
		return st, nil
	}
	defer rr.Release()
	for rr.Next() {
		rec := rr.RecordBatch()
		if int(rec.NumCols()) != st.Columns {
			r.errorf(rel, 0, "parquet-cols", "record batch has %d columns, schema has %d", rec.NumCols(), st.Columns)
		}
		st.Rows += int(rec.NumRows())
		rec.Release()
	}
	if err := rr.Err(); err != nil {
		r.errorf(rel, 0, "parquet-decode", "%v", err)
	}
	if st.Rows == 0 {
		r.errorf(rel, 0, "parquet-empty", "parquet file has no rows")
	}
	return st, nil
}

func findManifests(root string) []string {
	var out []string
	for _, dir := range []string{"reason", "scifact", "clarify", "access"} {
		_ = filepath.WalkDir(filepath.Join(root, dir), func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			name := d.Name()
			if name == "SHA256SUMS" || strings.HasSuffix(name, "SHA256SUMS") || name == "SHA256SUMS.txt" || name == "SHA256SUMS" || name == "inputs.sha256" {
				out = append(out, path)
			}
			return nil
		})
	}
	sort.Strings(out)
	return out
}

func verifyManifest(root, manifest string, r *reporter) checksumStat {
	rel, _ := filepath.Rel(root, manifest)
	rel = filepath.ToSlash(rel)
	st := checksumStat{Manifest: rel}
	f, err := os.Open(manifest)
	if err != nil {
		r.errorf(rel, 0, "manifest-open", "%v", err)
		return st
	}
	defer f.Close()
	base := filepath.Dir(manifest)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Fields(text)
		if len(fields) < 2 {
			r.errorf(rel, line, "manifest-line", "malformed checksum line")
			continue
		}
		want := strings.ToLower(fields[0])
		if len(want) != 64 {
			r.errorf(rel, line, "manifest-hash", "checksum is not SHA-256")
			continue
		}
		if _, err := hex.DecodeString(want); err != nil {
			r.errorf(rel, line, "manifest-hash", "checksum is not hex")
			continue
		}
		name := strings.TrimPrefix(strings.Join(fields[1:], " "), "*")
		path := filepath.Clean(filepath.Join(base, name))
		if !strings.HasPrefix(path, root+string(filepath.Separator)) && path != root {
			r.errorf(rel, line, "manifest-path", "checksum path escapes workspace root")
			continue
		}
		st.Files++
		info, err := os.Stat(path)
		if err != nil || info.IsDir() {
			st.Missing++
			r.errorf(rel, line, "manifest-missing", "missing checksum target %s", name)
			continue
		}
		h := sha256.New()
		fh, err := os.Open(path)
		if err != nil {
			st.Missing++
			r.errorf(rel, line, "manifest-missing", "cannot open %s: %v", name, err)
			continue
		}
		_, copyErr := io.Copy(h, fh)
		fh.Close()
		if copyErr != nil {
			r.errorf(rel, line, "manifest-read", "cannot read %s: %v", name, copyErr)
			continue
		}
		if got := hex.EncodeToString(h.Sum(nil)); got != want {
			st.Mismatch++
			r.errorf(rel, line, "checksum-mismatch", "%s: manifest %s, computed %s", name, want, got)
		}
	}
	if err := sc.Err(); err != nil {
		r.errorf(rel, 0, "manifest-read", "%v", err)
	}
	return st
}

// ---- targeted training-dataset validation ----

func cleanText(s string) string { return strings.Join(strings.Fields(strings.ToLower(s)), " ") }

func readJSONLObjects(path, rel string, r *reporter, fn func(line int, raw []byte)) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	n := 0
	for lineNo := 1; ; lineNo++ {
		line, err := br.ReadString('\n')
		if err != nil && err != io.EOF {
			return n, err
		}
		if len(line) == 0 && err == io.EOF {
			break
		}
		trim := strings.TrimSpace(line)
		if trim != "" {
			n++
			if len(trim) > 0 {
				fn(lineNo, []byte(trim))
			}
		}
		if err == io.EOF {
			break
		}
	}
	return n, nil
}

type reasonExample struct {
	Task   string `json:"task"`
	Split  string `json:"split"`
	Prompt string `json:"prompt"`
	Answer string `json:"answer"`
	X      *[]int `json:"x"`
	Y      *[]int `json:"y"`
}

func validateReasonExamples(root string, r *reporter) map[string]any {
	paths := []string{"reason/examples.jsonl", "reason/v2/examples.jsonl", "reason/v3/examples.jsonl", "reason/moe/examples.jsonl"}
	var rows []reasonExample
	summary := map[string]any{}
	for _, rel := range paths {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if _, err := os.Stat(path); err != nil {
			r.errorf(rel, 0, "missing-dataset", "expected validated training examples are missing")
			continue
		}
		rows = rows[:0]
		prompts := map[string]int{}
		normPrompts := map[string]int{}
		splits := map[string]int{}
		tasks := map[string]int{}
		promptSplits := map[string]map[string]bool{}
		maxLen := 0
		bad := 0
		_, err := readJSONLObjects(path, rel, r, func(line int, raw []byte) {
			var e reasonExample
			if err := json.Unmarshal(raw, &e); err != nil {
				r.errorf(rel, line, "reason-example-json", "%v", err)
				bad++
				return
			}
			if !reasonTasks[e.Task] {
				r.errorf(rel, line, "reason-task", "unknown task %q", e.Task)
				bad++
			}
			if !reasonSplits[e.Split] {
				r.errorf(rel, line, "reason-split", "unknown split %q", e.Split)
				bad++
			}
			if strings.TrimSpace(e.Prompt) == "" || strings.TrimSpace(e.Answer) == "" {
				r.errorf(rel, line, "reason-text", "empty prompt or answer")
				bad++
			} else if blankPromptField(e.Prompt) {
				r.errorf(rel, line, "reason-empty-field", "prompt has an empty labeled field")
				bad++
			}
			if e.X == nil || e.Y == nil || len(*e.X) == 0 || len(*e.Y) == 0 {
				r.errorf(rel, line, "reason-tokens", "missing x or y token ids")
				bad++
				return
			}
			x, y := *e.X, *e.Y
			if x[0] != 1 {
				r.errorf(rel, line, "reason-bos", "x does not start with BOS id 1")
				bad++
			}
			for _, id := range append(append([]int{}, x...), y...) {
				if id < 0 || id >= vocabSize {
					r.errorf(rel, line, "reason-token-range", "token id %d outside vocabulary", id)
					bad++
					break
				}
			}
			if len(x)+len(y) > 512 {
				r.errorf(rel, line, "reason-length", "sequence length %d exceeds 512", len(x)+len(y))
				bad++
			}
			maxLen = max(maxLen, len(x)+len(y))
			splits[e.Split]++
			tasks[e.Task]++
			prompts[e.Prompt]++
			np := cleanText(e.Prompt)
			normPrompts[np]++
			if promptSplits[np] == nil {
				promptSplits[np] = map[string]bool{}
			}
			promptSplits[np][e.Split] = true
			rows = append(rows, e)
		})
		if err != nil {
			r.errorf(rel, 0, "reason-read", "%v", err)
			continue
		}
		dupPrompt, dupNorm := 0, 0
		for _, n := range prompts {
			if n > 1 {
				dupPrompt += n - 1
			}
		}
		for _, n := range normPrompts {
			if n > 1 {
				dupNorm += n - 1
			}
		}
		cross := 0
		for _, ss := range promptSplits {
			if len(ss) > 1 {
				cross++
			}
		}
		if dupPrompt > 0 || dupNorm > 0 {
			r.warnf(rel, 0, "reason-duplicate-prompt", "%d exact and %d normalized duplicate prompts", dupPrompt, dupNorm)
		}
		if cross > 0 {
			r.warnf(rel, 0, "reason-split-leakage", "%d normalized prompts occur in more than one split", cross)
		}
		expected := 1848
		if rel == "reason/examples.jsonl" {
			expected = 840
		}
		if len(rows) != expected {
			r.warnf(rel, 0, "reason-count", "found %d rows, expected %d", len(rows), expected)
		}
		if bad > 0 {
			r.warnf(rel, 0, "reason-bad-records", "%d malformed example records", bad)
		}
		summary[rel] = map[string]any{
			"rows": len(rows), "expected_rows": expected, "tasks": tasks, "splits": splits,
			"duplicate_prompts": dupPrompt, "duplicate_normalized_prompts": dupNorm,
			"cross_split_prompts": cross, "max_sequence_tokens": maxLen, "bad_records": bad,
		}
	}
	return summary
}

func blankPromptField(prompt string) bool {
	for _, raw := range strings.Split(prompt, "\n") {
		line := strings.TrimSpace(raw)
		for _, label := range []string{"Premise:", "Premises:", "Hypothesis:", "Conclusion:"} {
			if strings.HasPrefix(line, label) && strings.TrimSpace(strings.TrimPrefix(line, label)) == "" {
				return true
			}
		}
	}
	return false
}

func validateReasonFormalLogic(root string, r *reporter) map[string]any {
	summary := map[string]any{}
	type logical struct {
		Label string `json:"label"`
	}
	validateLabels := func(rel string, allowed map[string]bool, keyFn func([]byte) (string, string, bool), needKey bool) (map[string]any, map[string]string) {
		path := filepath.Join(root, filepath.FromSlash(rel))
		labels := map[string]int{}
		keys := map[string]string{}
		keyCounts := map[string]int{}
		ids := map[string]int{}
		ignoreDup := rel == "reason/logic-train.jsonl" || rel == "reason/logic-validation.jsonl"
		_ = ignoreDup
		_, err := readJSONLObjects(path, rel, r, func(line int, raw []byte) {
			var obj map[string]any
			if err := json.Unmarshal(raw, &obj); err != nil {
				return
			}
			label, _ := obj["label"].(string)
			labels[label]++
			if !allowed[label] {
				r.errorf(rel, line, "reason-label", "unexpected label %q", label)
			}
			if needKey {
				key, id, ok := keyFn(raw)
				if !ok {
					r.errorf(rel, line, "reason-key", "missing required text fields")
					return
				}
				if _, exists := keys[key]; exists {
					keyCounts[key]++
				} else {
					keys[key] = label
				}
				if id != "" {
					ids[id]++
				}
			}
		})
		if err != nil {
			r.errorf(rel, 0, "reason-read", "%v", err)
			return nil, nil
		}
		dups := 0
		for _, n := range keyCounts {
			dups += n
		}
		dupIDs := 0
		for _, n := range ids {
			if n > 1 {
				dupIDs += n - 1
			}
		}
		if dups > 0 {
			r.warnf(rel, 0, "reason-duplicate-example", "%d duplicate normalized records", dups)
		}
		if dupIDs > 0 {
			r.warnf(rel, 0, "reason-duplicate-id", "%d rows share an already-used id", dupIDs)
		}
		return map[string]any{"rows": len(keys) + dups, "labels": labels, "duplicate_records": dups, "duplicate_ids": dupIDs}, keys
	}
	formalKey := func(raw []byte) (string, string, bool) {
		var e struct {
			Premises, Conclusion string
			ExampleID            any
		}
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) != nil {
			return "", "", false
		}
		_ = json.Unmarshal(m["premises"], &e.Premises)
		_ = json.Unmarshal(m["conclusion"], &e.Conclusion)
		if e.Premises == "" || e.Conclusion == "" {
			return "", "", false
		}
		id := string(m["example_id"])
		return cleanText(e.Premises) + "\n" + cleanText(e.Conclusion), id, true
	}
	logicKey := func(raw []byte) (string, string, bool) {
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) != nil {
			return "", "", false
		}
		var p, hyp, id any
		_ = json.Unmarshal(m["premise"], &p)
		_ = json.Unmarshal(m["hypothesis"], &hyp)
		ps, _ := p.(string)
		hs, _ := hyp.(string)
		if ps == "" || hs == "" {
			return "", "", false
		}
		if idraw, ok := m["id"]; ok {
			id = string(idraw)
		}
		ids, _ := id.(string)
		return cleanText(ps) + "\n" + cleanText(hs), ids, true
	}
	formalAllowed := map[string]bool{"True": true, "False": true, "Uncertain": true}
	logicAllowed := map[string]bool{"entailment": true, "not-entailment": true}
	for _, split := range []string{"train", "validation"} {
		rel := "reason/formal-" + split + ".jsonl"
		st, keys := validateLabels(rel, formalAllowed, formalKey, true)
		if st != nil {
			summary[rel] = st
			if split == "validation" {
				// checked after train below
				_ = keys
			}
		}
	}
	// Explicit train/validation overlap check for formal.
	if tr, va := loadReasonKeys(filepath.Join(root, "reason/formal-train.jsonl"), formalKey); tr != nil {
		ov, same := overlapLabels(tr, va)
		if ov > 0 {
			r.warnf("reason/formal-validation.jsonl", 0, "reason-split-leakage", "%d normalized records also occur in formal-train.jsonl (%d with the same label)", ov, same)
		}
	}
	for _, split := range []string{"train", "validation"} {
		rel := "reason/logic-" + split + ".jsonl"
		st, keys := validateLabels(rel, logicAllowed, logicKey, true)
		if st != nil {
			summary[rel] = st
			_ = keys
		}
	}
	if tr, va := loadReasonKeys(filepath.Join(root, "reason/logic-train.jsonl"), logicKey); tr != nil {
		ov, same := overlapLabels(tr, va)
		if ov > 0 {
			r.warnf("reason/logic-validation.jsonl", 0, "reason-split-leakage", "%d normalized records also occur in logic-train.jsonl (%d with the same label)", ov, same)
		}
	}
	return summary
}

func loadReasonKeys(path string, keyFn func([]byte) (string, string, bool)) (map[string]string, map[string]string) {
	out := map[string]string{}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	for {
		line, err := br.ReadString('\n')
		if len(strings.TrimSpace(line)) > 0 {
			var m map[string]json.RawMessage
			if json.Unmarshal([]byte(strings.TrimSpace(line)), &m) == nil {
				if key, _, ok := keyFn([]byte(strings.TrimSpace(line))); ok {
					var label string
					_ = json.Unmarshal(m["label"], &label)
					if _, exists := out[key]; !exists {
						out[key] = label
					}
				}
			}
		}
		if err == io.EOF {
			break
		}
	}
	return out, nil
}

func overlapLabels(train, validation map[string]string) (int, int) {
	if train == nil || validation == nil {
		return 0, 0
	}
	n, same := 0, 0
	for k, vl := range validation {
		if tl, ok := train[k]; ok {
			n++
			if tl == vl {
				same++
			}
		}
	}
	return n, same
}

func validateAccessClarify(root string, r *reporter) map[string]any {
	summary := map[string]any{}
	// Access training/eval records.
	for _, spec := range []struct {
		rel     string
		kind    string
		needKey string
	}{
		{"access/train.jsonl", "access-train", "turns"},
		{"access/eval.jsonl", "access-eval", "turns"},
		{"access/output-train.jsonl", "access-output", "question"},
		{"access/user-train.jsonl", "access-user", "text"},
	} {
		path := filepath.Join(root, filepath.FromSlash(spec.rel))
		if _, err := os.Stat(path); err != nil {
			r.errorf(spec.rel, 0, "missing-dataset", "expected access dataset is missing")
			continue
		}
		rows, bad := 0, 0
		keys := map[string]int{}
		_, err := readJSONLObjects(path, spec.rel, r, func(line int, raw []byte) {
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				r.errorf(spec.rel, line, "access-json", "%v", err)
				bad++
				return
			}
			rows++
			if _, ok := m[spec.needKey]; !ok {
				r.errorf(spec.rel, line, "access-field", "missing %q", spec.needKey)
				bad++
			}
			switch spec.kind {
			case "access-train", "access-eval":
				if s, _ := m["kind"].(string); s == "" {
					r.errorf(spec.rel, line, "access-field", "empty kind")
				}
				if s, _ := m["answer"].(string); strings.TrimSpace(s) == "" {
					r.errorf(spec.rel, line, "access-field", "empty answer")
				}
				turns, _ := m["turns"].([]any)
				if len(turns) == 0 {
					r.errorf(spec.rel, line, "access-turns", "empty turns")
				}
			case "access-output":
				if s, _ := m["operation"].(string); s == "" {
					r.errorf(spec.rel, line, "access-field", "empty operation")
				}
			case "access-user":
				if s, _ := m["action"].(string); s == "" {
					r.errorf(spec.rel, line, "access-field", "empty action")
				}
				if s, _ := m["text"].(string); strings.TrimSpace(s) == "" {
					r.errorf(spec.rel, line, "access-field", "empty text")
				}
			}
			keyRaw, _ := json.Marshal(m)
			keys[string(keyRaw)]++
		})
		if err != nil {
			r.errorf(spec.rel, 0, "access-read", "%v", err)
			continue
		}
		dup := 0
		for _, n := range keys {
			if n > 1 {
				dup += n - 1
			}
		}
		if dup > 0 {
			r.warnf(spec.rel, 0, "access-duplicate", "%d exact duplicate records", dup)
		}
		summary[spec.rel] = map[string]any{"rows": rows, "bad_records": bad, "duplicate_records": dup}
	}
	// Clarify JSONL and TSV records.
	textsPath := filepath.Join(root, "clarify/texts.json")
	var texts []string
	if b, err := os.ReadFile(textsPath); err != nil {
		r.errorf("clarify/texts.json", 0, "clarify-texts", "%v", err)
	} else if err := json.Unmarshal(b, &texts); err != nil {
		r.errorf("clarify/texts.json", 0, "clarify-texts-json", "%v", err)
	}
	topicSplits := map[string]map[string]bool{}
	type clarifyRow struct {
		Topic   string `json:"topic"`
		Reply   *int   `json:"reply"`
		Options []int  `json:"options"`
		Correct *int   `json:"correct"`
	}
	for _, split := range []string{"train", "dev", "test"} {
		rel := "clarify/" + split + ".jsonl"
		path := filepath.Join(root, filepath.FromSlash(rel))
		rows, bad := 0, 0
		replyKeys := map[string]map[int]bool{}
		replyReasons := map[string]int{}
		seenRows := map[string]int{}
		dupExact := 0
		optsByTopic := map[string]map[int]bool{}
		_, err := readJSONLObjects(path, rel, r, func(line int, raw []byte) {
			var c clarifyRow
			if err := json.Unmarshal(raw, &c); err != nil {
				r.errorf(rel, line, "clarify-json", "%v", err)
				bad++
				return
			}
			rows++
			ok := true
			if c.Topic == "" || c.Reply == nil || c.Correct == nil || len(c.Options) < 2 {
				r.errorf(rel, line, "clarify-fields", "missing topic/reply/correct or fewer than two options")
				ok = false
			}
			if c.Reply != nil && (*c.Reply < 0 || (len(texts) > 0 && *c.Reply >= len(texts))) {
				r.errorf(rel, line, "clarify-reply", "reply id %d outside texts.json", *c.Reply)
				ok = false
			}
			if c.Correct != nil && len(c.Options) > 0 && (*c.Correct < 0 || *c.Correct >= len(c.Options)) {
				r.errorf(rel, line, "clarify-correct", "correct index %d outside %d options", *c.Correct, len(c.Options))
				ok = false
			}
			seenOpt := map[int]bool{}
			for _, o := range c.Options {
				if seenOpt[o] {
					r.errorf(rel, line, "clarify-option-duplicate", "duplicate option id %d", o)
					ok = false
				}
				seenOpt[o] = true
				if len(texts) > 0 && (o < 0 || o >= len(texts)) {
					r.errorf(rel, line, "clarify-option", "option id %d outside texts.json", o)
					ok = false
				}
			}
			if !ok {
				bad++
				return
			}
			if topicSplits[c.Topic] == nil {
				topicSplits[c.Topic] = map[string]bool{}
			}
			topicSplits[c.Topic][split] = true
			key := c.Topic + "\x00" + strconv.Itoa(*c.Reply)
			if replyKeys[key] == nil {
				replyKeys[key] = map[int]bool{}
			}
			replyKeys[key][*c.Correct] = true
			replyReasons[key]++
			optsByTopic[c.Topic] = seenOpt
			sig := key + "\x00" + strconv.Itoa(*c.Correct)
			seenRows[sig]++
			if seenRows[sig] > 1 {
				dupExact++
			}
		})
		if err != nil {
			r.errorf(rel, 0, "clarify-read", "%v", err)
			continue
		}
		conflicts, dupKeyRows := 0, 0
		for key, corrects := range replyKeys {
			if len(corrects) > 1 {
				conflicts++
			}
			if n := replyReasons[key]; n > 1 {
				dupKeyRows += n - 1
			}
		}
		if conflicts > 0 {
			r.warnf(rel, 0, "clarify-conflict", "%d (topic,reply) keys have contradictory correct options; duplicates=%d", conflicts, dupKeyRows)
		} else if dupKeyRows > 0 {
			r.warnf(rel, 0, "clarify-duplicate", "%d repeated (topic,reply) rows", dupKeyRows)
		}
		if dupExact > 0 {
			r.warnf(rel, 0, "clarify-exact-duplicate", "%d exact duplicate rows", dupExact)
		}
		summary[rel] = map[string]any{"rows": rows, "bad_records": bad, "duplicate_keys": dupKeyRows, "conflicting_keys": conflicts, "exact_duplicates": dupExact}
	}
	crossTopics := 0
	for _, ss := range topicSplits {
		if len(ss) > 1 {
			crossTopics++
		}
	}
	if crossTopics > 0 {
		r.warnf("clarify/", 0, "clarify-split-leakage", "%d topics occur in more than one split", crossTopics)
	}
	summary["clarify/topics"] = map[string]any{"topics": len(topicSplits), "cross_split_topics": crossTopics, "texts": len(texts)}
	// Clarify TSV files.
	for _, split := range []string{"train", "dev", "test"} {
		rel := "clarify/" + split + ".tsv"
		path := filepath.Join(root, filepath.FromSlash(rel))
		f, err := os.Open(path)
		if err != nil {
			r.errorf(rel, 0, "clarify-tsv", "%v", err)
			continue
		}
		cr := csv.NewReader(bufio.NewReaderSize(f, 1<<20))
		cr.Comma = '\t'
		cr.FieldsPerRecord = 9
		cr.LazyQuotes = true
		header, err := cr.Read()
		if err != nil || len(header) != 9 || header[0] != "topic_id" || header[8] != "answer" {
			r.errorf(rel, 1, "clarify-tsv-header", "unexpected clarify TSV header")
		}
		rows := 0
		for {
			_, err := cr.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				r.errorf(rel, rows+2, "clarify-tsv-row", "%v", err)
				break
			}
			rows++
		}
		f.Close()
		summary[rel] = map[string]any{"rows": rows}
	}
	return summary
}

func validateSciFact(root string, r *reporter) map[string]any {
	summary := map[string]any{}
	// BEIR SciFact claims/queries/corpus.
	queriesPath := filepath.Join(root, "scifact/scifact/queries.jsonl")
	queryIDs := map[string]bool{}
	if n, err := readJSONLObjects(queriesPath, "scifact/scifact/queries.jsonl", r, func(line int, raw []byte) {
		var o struct {
			ID   string `json:"_id"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(raw, &o); err != nil {
			r.errorf("scifact/scifact/queries.jsonl", line, "scifact-json", "%v", err)
			return
		}
		if o.ID == "" || strings.TrimSpace(o.Text) == "" {
			r.errorf("scifact/scifact/queries.jsonl", line, "scifact-query", "empty query id or text")
		}
		if queryIDs[o.ID] {
			r.warnf("scifact/scifact/queries.jsonl", line, "scifact-duplicate-id", "duplicate query id %q", o.ID)
		}
		queryIDs[o.ID] = true
	}); err != nil {
		r.errorf("scifact/scifact/queries.jsonl", 0, "scifact-read", "%v", err)
	} else {
		summary["scifact/scifact/queries.jsonl"] = map[string]any{"rows": n}
	}
	corpusPath := filepath.Join(root, "scifact/scifact/corpus.jsonl")
	corpusIDs := map[string]bool{}
	if n, err := readJSONLObjects(corpusPath, "scifact/scifact/corpus.jsonl", r, func(line int, raw []byte) {
		var o struct {
			ID    string `json:"_id"`
			Title string `json:"title"`
			Text  string `json:"text"`
		}
		if err := json.Unmarshal(raw, &o); err != nil {
			r.errorf("scifact/scifact/corpus.jsonl", line, "scifact-json", "%v", err)
			return
		}
		if o.ID == "" || (strings.TrimSpace(o.Title) == "" && strings.TrimSpace(o.Text) == "") {
			r.errorf("scifact/scifact/corpus.jsonl", line, "scifact-corpus", "empty document id or text")
		}
		if corpusIDs[o.ID] {
			r.warnf("scifact/scifact/corpus.jsonl", line, "scifact-duplicate-id", "duplicate corpus id %q", o.ID)
		}
		corpusIDs[o.ID] = true
	}); err != nil {
		r.errorf("scifact/scifact/corpus.jsonl", 0, "scifact-read", "%v", err)
	} else {
		summary["scifact/scifact/corpus.jsonl"] = map[string]any{"rows": n}
	}
	for _, split := range []string{"train", "test"} {
		rel := "scifact/scifact/qrels/" + split + ".tsv"
		path := filepath.Join(root, filepath.FromSlash(rel))
		f, err := os.Open(path)
		if err != nil {
			r.errorf(rel, 0, "scifact-qrels", "%v", err)
			continue
		}
		cr := csv.NewReader(bufio.NewReaderSize(f, 1<<20))
		cr.Comma = '\t'
		cr.FieldsPerRecord = 3
		_, err = cr.Read()
		if err != nil {
			r.errorf(rel, 1, "scifact-qrels-header", "%v", err)
		}
		rows, bad := 0, 0
		for {
			rec, err := cr.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				r.errorf(rel, rows+2, "scifact-qrels-row", "%v", err)
				bad++
				break
			}
			rows++
			if len(queryIDs) > 0 && !queryIDs[rec[0]] {
				r.errorf(rel, rows+1, "scifact-qrels-query", "query id %q not in queries.jsonl", rec[0])
			}
			if len(corpusIDs) > 0 && !corpusIDs[rec[1]] {
				r.errorf(rel, rows+1, "scifact-qrels-corpus", "corpus id %q not in corpus.jsonl", rec[1])
			}
			if _, err := strconv.Atoi(rec[2]); err != nil {
				r.errorf(rel, rows+1, "scifact-qrels-score", "non-integer relevance %q", rec[2])
			}
		}
		f.Close()
		summary[rel] = map[string]any{"rows": rows, "bad_rows": bad}
	}
	// Role TSVs have no header: first column is section role.
	for _, split := range []string{"train", "dev", "test"} {
		rel := "scifact/roles/" + split + ".tsv"
		path := filepath.Join(root, filepath.FromSlash(rel))
		f, err := os.Open(path)
		if err != nil {
			r.errorf(rel, 0, "scifact-roles", "%v", err)
			continue
		}
		cr := csv.NewReader(bufio.NewReaderSize(f, 1<<20))
		cr.Comma = '\t'
		cr.FieldsPerRecord = 2
		cr.LazyQuotes = true
		labels := map[string]int{}
		rows := 0
		for {
			rec, err := cr.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				r.errorf(rel, rows+1, "scifact-roles-row", "%v", err)
				break
			}
			rows++
			if !roleNames[rec[0]] {
				r.errorf(rel, rows, "scifact-roles-label", "unexpected role %q", rec[0])
			}
			if strings.TrimSpace(rec[1]) == "" {
				r.errorf(rel, rows, "scifact-roles-text", "empty sentence")
			}
			labels[rec[0]]++
		}
		f.Close()
		summary[rel] = map[string]any{"rows": rows, "labels": labels}
	}
	// Contrast examples (native tokenized training cache).
	rel := "scifact/contrast/examples.jsonl"
	path := filepath.Join(root, filepath.FromSlash(rel))
	type contrastEx struct {
		Prompt string `json:"prompt"`
		X      []int  `json:"x"`
		Y      []int  `json:"y"`
		Foil   *int   `json:"foil"`
		Task   string `json:"task"`
		Split  string `json:"split"`
	}
	var contrastSplits = map[string]int{}
	ct := map[string]int{}
	cp := map[string]map[string]bool{}
	dupPrompts := 0
	seenPrompt := map[string]int{}
	rows, bad := 0, 0
	if _, err := readJSONLObjects(path, rel, r, func(line int, raw []byte) {
		var e contrastEx
		if err := json.Unmarshal(raw, &e); err != nil {
			r.errorf(rel, line, "contrast-json", "%v", err)
			bad++
			return
		}
		rows++
		if e.Task != "contrast" || (e.Split != "train" && e.Split != "tune" && e.Split != "validation") {
			r.errorf(rel, line, "contrast-fields", "unexpected task/split %q/%q", e.Task, e.Split)
			bad++
		}
		if strings.TrimSpace(e.Prompt) == "" || len(e.X) == 0 || len(e.Y) == 0 || e.X[0] != 1 || e.Foil == nil {
			r.errorf(rel, line, "contrast-tokens", "invalid prompt/x/y/foil")
			bad++
			return
		}
		for _, id := range append(append([]int{}, e.X...), e.Y...) {
			if id < 0 || id >= vocabSize {
				r.errorf(rel, line, "contrast-token-range", "token id %d outside vocabulary", id)
				bad++
				break
			}
		}
		contrastSplits[e.Split]++
		ct[e.Split]++
		np := cleanText(e.Prompt)
		if seenPrompt[np] > 0 {
			dupPrompts++
		}
		seenPrompt[np]++
		if cp[np] == nil {
			cp[np] = map[string]bool{}
		}
		cp[np][e.Split] = true
	}); err != nil {
		r.errorf(rel, 0, "contrast-read", "%v", err)
	}
	cross := 0
	for _, ss := range cp {
		if len(ss) > 1 {
			cross++
		}
	}
	if dupPrompts > 0 || cross > 0 {
		r.warnf(rel, 0, "contrast-duplicate", "duplicate prompts=%d cross-split=%d", dupPrompts, cross)
	}
	summary[rel] = map[string]any{"rows": rows, "splits": contrastSplits, "duplicate_prompts": dupPrompts, "cross_split_prompts": cross, "bad_records": bad}
	// SciFact v2/v3/v4 training packets.
	for _, spec := range []struct {
		rel      string
		hasLabel bool
		minID    bool
	}{
		{"scifact/v2/train.jsonl", true, false},
		{"scifact/v3/train.jsonl", true, false},
		{"scifact/v4/train.jsonl", false, false},
	} {
		p := filepath.Join(root, filepath.FromSlash(spec.rel))
		ids := map[string]int{}
		labels := map[string]int{}
		rows, bad := 0, 0
		if _, err := readJSONLObjects(p, spec.rel, r, func(line int, raw []byte) {
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				r.errorf(spec.rel, line, "packet-json", "%v", err)
				bad++
				return
			}
			rows++
			claim, _ := m["claim"].(string)
			packet, _ := m["packet"].([]any)
			if strings.TrimSpace(claim) == "" || len(packet) == 0 {
				r.errorf(spec.rel, line, "packet-fields", "empty claim or packet")
				bad++
			}
			for _, s := range packet {
				if str, ok := s.(string); !ok || strings.TrimSpace(str) == "" {
					r.errorf(spec.rel, line, "packet-text", "non-string or empty packet sentence")
					bad++
					break
				}
			}
			id := fmt.Sprint(m["id"])
			ids[id]++
			if spec.hasLabel {
				switch v := m["label"].(type) {
				case float64:
					if v != 0 && v != 1 && v != 2 {
						r.errorf(spec.rel, line, "packet-label", "unexpected label %v", v)
					}
					labels[strconv.Itoa(int(v))]++
				default:
					r.errorf(spec.rel, line, "packet-label", "missing integer label")
				}
			}
		}); err != nil {
			r.errorf(spec.rel, 0, "packet-read", "%v", err)
		}
		dupIDs := 0
		for _, n := range ids {
			if n > 1 {
				dupIDs += n - 1
			}
		}
		if dupIDs > 0 {
			r.warnf(spec.rel, 0, "packet-duplicate-id", "%d rows share an already-used id", dupIDs)
		}
		summary[spec.rel] = map[string]any{"rows": rows, "bad_records": bad, "duplicate_ids": dupIDs, "labels": labels}
	}
	// Focus / joint feature splits.
	for _, spec := range []struct {
		rel      string
		rowField string
	}{
		{"scifact/focus/train.jsonl", "body"}, {"scifact/gate/relevance.jsonl", "relevant"}, {"scifact/joint/features.jsonl", "features"}, {"scifact/joint/inputs.jsonl", "features"},
	} {
		rel := spec.rel
		p := filepath.Join(root, filepath.FromSlash(rel))
		folds := map[string]int{}
		rows, bad := 0, 0
		if _, err := readJSONLObjects(p, rel, r, func(line int, raw []byte) {
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				r.errorf(rel, line, "focus-json", "%v", err)
				bad++
				return
			}
			rows++
			if f, ok := m["fold"].(float64); ok {
				if f < 0 || f > 4 || f != math.Trunc(f) {
					r.errorf(rel, line, "focus-fold", "fold %v outside 0..4", f)
					bad++
				}
				folds[strconv.Itoa(int(f))]++
			} else if rel == "scifact/joint/inputs.jsonl" || rel == "scifact/joint/features.jsonl" || rel == "scifact/focus/train.jsonl" || rel == "scifact/gate/relevance.jsonl" {
				r.errorf(rel, line, "focus-fold", "missing integer fold")
				bad++
			}
			if strings.HasSuffix(rel, "features.jsonl") || strings.HasSuffix(rel, "inputs.jsonl") {
				feats, _ := m["features"].([]any)
				if len(feats) == 0 {
					r.errorf(rel, line, "features-empty", "missing features")
					bad++
				}
				for _, row := range feats {
					vals, ok := row.([]any)
					if !ok || len(vals) == 0 {
						r.errorf(rel, line, "features-row", "non-array feature row")
						bad++
						break
					}
					for _, v := range vals {
						f, ok := v.(float64)
						if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
							r.errorf(rel, line, "features-value", "nonfinite or non-numeric feature")
							bad++
							break
						}
					}
				}
			}
			_ = spec.rowField
		}); err != nil {
			r.errorf(rel, 0, "focus-read", "%v", err)
		}
		summary[rel] = map[string]any{"rows": rows, "folds": folds, "bad_records": bad}
	}
	// Role/attribution verdict JSONL files (audit and prediction caches).
	for _, rel := range []string{"scifact/roles/scifact.jsonl", "scifact/roles/pubmedqa.jsonl", "scifact/attribution/scifact.jsonl", "scifact/attribution/pubmedqa.jsonl", "scifact/direction/audit.jsonl", "scifact/gate/audit.jsonl", "scifact/selection/scifact-audit.jsonl", "scifact/selection/pubmedqa-audit.jsonl"} {
		p := filepath.Join(root, filepath.FromSlash(rel))
		labels := map[string]int{}
		rows, bad := 0, 0
		if _, err := readJSONLObjects(p, rel, r, func(line int, raw []byte) {
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				r.errorf(rel, line, "verdict-json", "%v", err)
				bad++
				return
			}
			rows++
			found := false
			for _, key := range []string{"roles", "attributed", "logic", "selective", "label"} {
				if v, ok := m[key].(string); ok {
					found = true
					if !verdicts[v] {
						r.errorf(rel, line, "verdict-label", "unexpected %s label %q", key, v)
					}
					labels[key+"="+v]++
				}
			}
			if !found {
				r.errorf(rel, line, "verdict-fields", "no verdict field found")
				bad++
			}
		}); err != nil {
			r.errorf(rel, 0, "verdict-read", "%v", err)
		}
		summary[rel] = map[string]any{"rows": rows, "bad_records": bad, "labels": labels}
	}
	return summary
}

func validateDatasets(root string, r *reporter) []map[string]any {
	var out []map[string]any
	add := func(name string, data map[string]any) {
		for k, v := range data {
			out = append(out, map[string]any{"name": name, "path": k, "summary": v})
		}
	}
	add("reason-examples", validateReasonExamples(root, r))
	add("reason-formal-logic", validateReasonFormalLogic(root, r))
	add("access-clarify", validateAccessClarify(root, r))
	add("scifact", validateSciFact(root, r))
	slices.SortFunc(out, func(a, b map[string]any) int {
		return strings.Compare(fmt.Sprint(a["path"]), fmt.Sprint(b["path"]))
	})
	return out
}

// Keep utf8 imported for future text checks without changing report schema.
var _ = utf8.ValidString
