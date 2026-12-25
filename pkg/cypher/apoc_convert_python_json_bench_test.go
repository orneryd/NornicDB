package cypher

import (
	"context"
	"fmt"
	"testing"
)

// The serializer profiles at the sizes they hash: a three-part name-based
// ID, a summary input (a 20-key record with 500-entry span lists, nested
// python-sorted text in a canonical list) and a 45 KB payload digest.
func benchmarkPythonJSONQuery(b *testing.B, query string, params map[string]interface{}) {
	exec := newPythonJSONExecutor(b)
	ctx := context.Background()
	if _, err := exec.Execute(ctx, query, params); err != nil {
		b.Fatal(err)
	}
	// A new parameter in each run: a pure statement's answer is cached.
	run := map[string]interface{}{}
	for name, value := range params {
		run[name] = value
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run["run"] = int64(i)
		if _, err := exec.Execute(ctx, query, run); err != nil {
			b.Fatal(err)
		}
	}
}

func pythonJSONSummaryInput() map[string]interface{} {
	starts, ends, roles := make([]interface{}, 500), make([]interface{}, 500), make([]interface{}, 500)
	for i := range starts {
		starts[i], ends[i], roles[i] = int64(i*40), int64(i*40+39), "own"
	}
	record := map[string]interface{}{
		"id": "record-0001", "version_id": "version-0001", "source_id": "source-0001",
		"content_hash":   "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
		"section_starts": starts, "section_ends": ends, "section_roles": roles,
		"collections": []interface{}{"c1", "c2", "c3"}, "generation": int64(2),
		"corrections": []interface{}{[]interface{}{"k1", int64(3), "accepted"}, []interface{}{"k2", int64(1), "open"}},
	}
	for i := 0; i < 10; i++ {
		record[fmt.Sprintf("field_%02d", i)] = fmt.Sprintf("value %d with é", i)
	}
	return record
}

func pythonJSONPayload() []interface{} {
	items := make([]interface{}, 200)
	for i := range items {
		items[i] = map[string]interface{}{
			"id": fmt.Sprintf("item-%04d", i), "score": float64(i) / 7, "rank": int64(i),
			"text": "A sentence of ordinary text that stands for a passage, long enough to make the payload realistic é",
			"tags": []interface{}{"alpha", "beta", "gamma"}, "flag": i%2 == 0,
			"span": []interface{}{int64(i * 10), int64(i*10 + 9)},
		}
	}
	return items
}

func BenchmarkPythonJSONStableID(b *testing.B) {
	benchmarkPythonJSONQuery(b,
		"RETURN toString(uuid.v5('6ba7b811-9dad-11d1-80b4-00c04fd430c8', 'example:' + $ns + ':' + apoc.convert.toPythonJson($parts, {profile: 'python-canonical'}))) AS id",
		map[string]interface{}{"ns": "record", "parts": []interface{}{"source-0001", int64(3), "é"}})
}

func BenchmarkPythonJSONSummaryInput(b *testing.B) {
	benchmarkPythonJSONQuery(b, `
WITH apoc.convert.toPythonJson($value, {profile: 'python-sorted'}) AS inner
RETURN toString(uuid.v5('6ba7b811-9dad-11d1-80b4-00c04fd430c8', 'example:summary-input:' + apoc.convert.toPythonJson([inner], {profile: 'python-canonical'}))) AS fingerprint`,
		map[string]interface{}{"value": pythonJSONSummaryInput()})
}

func BenchmarkPythonJSONPayloadHash45KB(b *testing.B) {
	payload := pythonJSONPayload()
	text, err := pythonJSONProfiles["python-canonical"].appendValue(nil, payload, &pythonJSONWalk{progress: apocCopyProgress{workCtx: context.Background()}})
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(text)))
	benchmarkPythonJSONQuery(b,
		"RETURN apoc.util.sha256([apoc.convert.toPythonJson($payload, {profile: 'python-canonical'})]) AS hash",
		map[string]interface{}{"payload": payload})
}

// A map of 10,000 entries, and 100,000 small maps in one statement.
func BenchmarkPythonJSONMap10000Entries(b *testing.B) {
	entries := make(map[string]interface{}, 10000)
	for i := 0; i < 10000; i++ {
		entries[fmt.Sprintf("key-%05d", i)] = []interface{}{int64(i), float64(i) / 7, "value é"}[i%3]
	}
	benchmarkPythonJSONQuery(b, "RETURN size(apoc.convert.toPythonJson($value, {profile: 'python-canonical'})) AS size", map[string]interface{}{"value": entries})
}

func BenchmarkPythonJSON100000SmallMaps(b *testing.B) {
	benchmarkPythonJSONQuery(b, "UNWIND range(1, 100000) AS i RETURN sum(size(apoc.convert.toPythonJson({id: i, score: i / 7.0, name: 'value é'}, {profile: 'python-canonical'}))) AS size", nil)
}

// The same statement without the function: what the rows themselves cost.
func BenchmarkPythonJSON100000SmallMapsBaseline(b *testing.B) {
	benchmarkPythonJSONQuery(b, "UNWIND range(1, 100000) AS i RETURN sum(size(keys({id: i, score: i / 7.0, name: 'value é'}))) AS size", nil)
}
