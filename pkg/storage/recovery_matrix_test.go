package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// The files a store is rebuilt from are copied at every step of a retirement and
// of a format upgrade, and in each copy one file at a time is damaged in one of
// the ways listed below. For each of them three things hold:
//
//   - No acknowledged write that was synced is missing without an error, neither
//     after a start nor after a rebuild, and what is not damaged is never refused.
//   - A refusal names the damaged file.
//   - After a start and one check of the automatic compaction the store can be
//     rebuilt from its files again, or the check returns an error.
//
// What this does not show: a process killed inside a system call, two faults at
// once, relationships, schema and vectors, and encrypted journals. Nodes are
// compared by their id and one number.

// An ordinary run takes the removal of each file and every matrixSample-th of its
// other damages, in each state others. fullMatrixEnv takes all of them: some
// minutes on eight processors.
const (
	matrixSample  = 12
	fullMatrixEnv = "NORNICDB_TEST_FULL_MATRIX"
)

// matrixWrite is one acknowledged write, with the last of its journal records. A
// rev of zero deletes the node.
type matrixWrite struct {
	through uint64
	id      string
	rev     int64
}

type matrixState struct {
	name   string
	root   string
	keep   time.Duration
	writes []matrixWrite // acknowledged when the files were copied
	synced uint64        // the last record that a crash cannot take any more
	store  []byte        // what the store had on the disk for certain: its last cut
}

func matrixContent(writes []matrixWrite) map[string]int64 {
	content := map[string]int64{}
	for _, write := range writes {
		if content[write.id] = write.rev; write.rev == 0 {
			delete(content, write.id)
		}
	}
	return content
}

func matrixRead(ctx context.Context, engine interface {
	AllNodes(context.Context) ([]*Node, error)
}) (map[string]int64, error) {
	nodes, err := engine.AllNodes(ctx)
	content := make(map[string]int64, len(nodes))
	for _, node := range nodes {
		switch rev := node.Properties["rev"].(type) {
		case int64:
			content[strings.TrimPrefix(string(node.ID), "test:")] = rev
		case float64:
			content[strings.TrimPrefix(string(node.ID), "test:")] = int64(rev)
		}
	}
	return content, err
}

// matrixDamage changes the bytes of one file. A nil result removes it.
type matrixDamage struct {
	name  string
	apply func([]byte) []byte
	left  int    // so many writes must be found, no more and no less; -1: all, or an error
	file  string // the name an error has to give
}

func removedFile() matrixDamage {
	return matrixDamage{name: "removed", left: -1, apply: func([]byte) []byte { return nil }}
}

func cutAt(at int) matrixDamage {
	return matrixDamage{name: fmt.Sprintf("cut at %d", at), left: -1, apply: func(raw []byte) []byte { return raw[:at:at] }}
}

func changedAt(at int, to func(byte) byte) matrixDamage {
	return matrixDamage{name: fmt.Sprintf("byte %d changed", at), left: -1, apply: func(raw []byte) []byte { raw[at] = to(raw[at]); return raw }}
}

func oneBit(b byte) byte { return b ^ 1 }

// recordDamages cuts a file at the beginning of each record and in the middle of
// it, changes one bit of each part of it, and with lost it takes out each record
// but the last.
func recordDamages(ends []int, lost bool, parts ...int) []matrixDamage {
	damages, start := []matrixDamage{removedFile()}, 0
	for i, end := range ends {
		if lost && i < len(ends)-1 {
			from := start
			damages = append(damages, matrixDamage{name: fmt.Sprintf("record %d taken out", i), left: -1, apply: func(raw []byte) []byte { return append(raw[:from:from], raw[end:]...) }})
		}
		damages = append(damages, cutAt(start), cutAt((start+end)/2), changedAt((start+end)/2, oneBit), changedAt(end-1, oneBit))
		for _, part := range parts {
			damages = append(damages, changedAt(start+part, oneBit))
		}
		start = end
	}
	return damages
}

func journalRecordEnds(t *testing.T, path string) (entries []WALEntry, ends []int) {
	t.Helper()
	require.NoError(t, scanV4MigrationWAL(path, true, true, func(entry WALEntry, _ *walPropertyEpochFrame, _, end uint64) error {
		entries, ends = append(entries, entry), append(ends, int(end))
		return nil
	}))
	return entries, ends
}

// snapshotDamages follow the frames of a snapshot: a header of 21 bytes, then
// each record with its kind, length, content and checksum.
func snapshotDamages(raw []byte) []matrixDamage {
	const header = 21
	ends := []int{header}
	for at := header; at+9 <= len(raw); {
		at += 9 + int(binary.LittleEndian.Uint32(raw[at+1:]))
		ends = append(ends, min(at, len(raw)))
	}
	damages := recordDamages(ends, false, 0)
	for at := 4; at < 13; at++ { // the version and the sequence
		damages = append(damages, changedAt(at, oneBit))
	}
	return damages
}

var manifestLine = regexp.MustCompile(`"(\w+)": ([^\n]*)`)

// manifestDamages change the end of every number, the beginning of every name,
// and cut the document after each line.
func manifestDamages(raw []byte) []matrixDamage {
	damages := []matrixDamage{removedFile(), cutAt(0), changedAt(0, oneBit)}
	for at, b := range raw {
		if b == '\n' && at+1 < len(raw) {
			damages = append(damages, cutAt(at+1))
		}
	}
	higher := func(b byte) byte { return '0' + (b-'0'+1)%10 }
	lower := func(b byte) byte { return '0' + (b-'0'+9)%10 }
	for _, line := range manifestLine.FindAllSubmatchIndex(raw, -1) {
		damages = append(damages, changedAt(line[2], oneBit))
		numbers := regexp.MustCompile(`\d+`).FindAllIndex(raw[line[4]:line[5]], -1)
		if string(raw[line[2]:line[3]]) == "created_at" {
			numbers = numbers[:1]
		}
		for _, number := range numbers {
			for at := max(number[0], number[1]-2); at < number[1]; at++ {
				damages = append(damages, changedAt(line[4]+at, higher), changedAt(line[4]+at, lower))
				damages[len(damages)-1].name += " down"
			}
		}
	}
	return damages
}

// matrixCases are run in parallel, each distinct one once.
type matrixCases struct {
	mu      sync.Mutex
	seen    map[[sha256.Size]byte]bool
	run     int
	files   int // counted before any case runs
	all     bool
	answers map[string]int
}

var (
	matrixFolder  = regexp.MustCompile(`\S*/\d{3}/`)
	matrixNumbers = regexp.MustCompile(`(stored|computed)=[0-9a-f]+|\d+`)
)

// count keeps one example of each answer, without the numbers in it.
func (c *matrixCases) count(what string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := what + ": ok"
	if err != nil {
		text, _, _ := strings.Cut(err.Error(), "\n")
		key = what + ": " + matrixNumbers.ReplaceAllString(matrixFolder.ReplaceAllString(filepath.ToSlash(text), ""), "#")
	}
	c.answers[key]++
}

func (c *matrixCases) isNew(state matrixState, files map[string][]byte, damage matrixDamage) bool {
	sum := sha256.New()
	fmt.Fprintln(sum, len(state.writes), len(state.store), state.keep, damage.left)
	for _, name := range slices.Sorted(maps.Keys(files)) {
		fmt.Fprintln(sum, name, len(files[name]))
		sum.Write(files[name])
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	key := [sha256.Size]byte(sum.Sum(nil))
	if c.seen[key] {
		return false
	}
	c.seen[key] = true
	c.run++
	return true
}

func newMatrixCases(t *testing.T) *matrixCases {
	cases := &matrixCases{seen: map[[sha256.Size]byte]bool{}, answers: map[string]int{}, all: os.Getenv(fullMatrixEnv) != ""}
	started := time.Now()
	t.Cleanup(func() {
		t.Logf("%d cases in %v", cases.run, time.Since(started).Round(time.Second))
		for _, answer := range slices.Sorted(maps.Keys(cases.answers)) {
			t.Logf("%5d %s", cases.answers[answer], answer)
		}
	})
	return cases
}

func matrixFiles(t *testing.T, root string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(rel)], err = os.ReadFile(path)
		return err
	}))
	return files
}

func writeMatrixFiles(t *testing.T, root string, files map[string][]byte) {
	t.Helper()
	for name, raw := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, raw, 0o600))
	}
}

// each runs verify for the undamaged state and for every damage of every file.
func (c *matrixCases) each(t *testing.T, state matrixState, damages func(name string, raw []byte) []matrixDamage, verify func(t *testing.T, state matrixState, root string, damage matrixDamage)) {
	files, first := matrixFiles(t, state.root), c.files
	c.files += len(files)
	run := func(t *testing.T, files map[string][]byte, damage matrixDamage) {
		if !c.isNew(state, files, damage) {
			return
		}
		t.Run(damage.name, func(t *testing.T) {
			root := t.TempDir()
			writeMatrixFiles(t, root, files)
			verify(t, state, root, damage)
		})
	}
	t.Run(state.name, func(t *testing.T) {
		t.Parallel()
		run(t, files, matrixDamage{name: "undamaged", left: len(state.writes)})
		for f, name := range slices.Sorted(maps.Keys(files)) {
			var list []matrixDamage
			for i, damage := range damages(name, files[name]) {
				if c.all || i == 0 || damage.left >= 0 || (i+first+f)%matrixSample == 0 {
					damage.file = filepath.Base(name)
					list = append(list, damage)
				}
			}
			if len(list) == 0 {
				continue
			}
			t.Run(filepath.Base(name), func(t *testing.T) {
				t.Parallel()
				for _, damage := range list {
					changed := maps.Clone(files)
					if changed[name] = damage.apply(bytes.Clone(files[name])); changed[name] == nil {
						delete(changed, name)
					}
					run(t, changed, damage)
				}
			})
		}
	})
}

// expect checks that content holds the acknowledged writes, or that err refuses
// something damaged and names it.
func (c *matrixCases) expect(t *testing.T, what string, writes []matrixWrite, damage matrixDamage, content map[string]int64, err error) bool {
	t.Helper()
	c.count(what, err)
	if err != nil {
		require.Negative(t, damage.left, "%s refuses what is not damaged: %v", what, err)
		if damage.name != "removed" { // of a file that is gone nobody may know
			require.ErrorContains(t, err, damage.file, what)
		}
		return false
	}
	if damage.left >= 0 {
		writes = writes[:damage.left]
	}
	require.Equal(t, matrixContent(writes), content, "%s: an acknowledged write is missing without an error", what)
	return true
}

// rebuild rebuilds a store from copies of the files, with both also the way a
// large store takes.
func (c *matrixCases) rebuild(t *testing.T, what, root string, writes []matrixWrite, damage matrixDamage, both bool) error {
	t.Helper()
	lost := t.TempDir()
	writeMatrixFiles(t, lost, matrixFiles(t, root))
	source := RecoverySource{SnapshotDir: filepath.Join(lost, "snapshots"), JournalDir: filepath.Join(lost, "wal")}
	point, err := source.RebuildPoint(t.Context())
	if err == nil {
		err = point.Refused
	}
	if err != nil {
		c.expect(t, what, writes, damage, nil, err)
		return err
	}
	read := func(engine *BadgerEngine, result ReplayResult, err error) (map[string]int64, error) {
		if err == nil && result.Failed > 0 {
			err = fmt.Errorf("%d records failed: %v", result.Failed, result.Errors)
		}
		if err != nil {
			return nil, err
		}
		return matrixRead(t.Context(), engine)
	}
	var content map[string]int64
	memory, result, memoryErr := fixtureowner.OwnResult3[*MemoryEngine, ReplayResult](t, ErrStorageClosed)(RecoverFromWALWithResult(t.Context(), source.JournalDir, point.Path))
	if memory != nil {
		content, memoryErr = read(memory.BadgerEngine, result, memoryErr)
	}
	c.expect(t, what, writes, damage, content, memoryErr)
	if !both {
		return memoryErr
	}
	into := newTestEngine(t)
	result, _, intoErr := RecoverIntoEngine(t.Context(), into, source.JournalDir, point.Path)
	content, intoErr = read(into, result, intoErr)
	c.expect(t, what+" into a store", writes, damage, content, intoErr)
	require.Equal(t, memoryErr == nil, intoErr == nil, "the two rebuilds disagree: %v / %v", memoryErr, intoErr)
	return errors.Join(memoryErr, intoErr)
}

// verify starts the store on the damaged files, writes, and lets the automatic
// compaction check once.
func (c *matrixCases) verify(t *testing.T, state matrixState, root string, damage matrixDamage) {
	_ = c.rebuild(t, "rebuild", root, state.writes, damage, true)

	store, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
	require.NoError(t, err)
	if state.store != nil {
		require.NoError(t, store.RestoreFrom(t.Context(), bytes.NewReader(state.store)))
	}
	cfg := DefaultWALConfig()
	cfg.SyncMode, cfg.BatchSyncInterval, cfg.RetentionMaxAge, cfg.SnapshotInterval = "none", 0, state.keep, time.Hour
	wal, err := NewWAL(filepath.Join(root, "wal"), cfg)
	if err != nil {
		require.NoError(t, store.Close())
		c.expect(t, "start", state.writes, damage, nil, err)
		return
	}
	engine := NewWALEngine(store, wal)
	defer func() { require.NoError(t, engine.Close()) }()
	content := map[string]int64{}
	if _, err = RecoverBufferedCommitsAtOpenAfter(store, wal, nil); err == nil {
		content, err = matrixRead(t.Context(), store)
	}
	if !c.expect(t, "start", state.writes, damage, content, err) {
		return
	}
	require.NoError(t, engine.EnableAutoCompaction(filepath.Join(root, "snapshots")))

	_, err = engine.CreateNode(t.Context(), &Node{ID: "test:later", Labels: []string{"Doc"}, Properties: map[string]any{"rev": int64(1000)}})
	require.NoError(t, err)
	writes := []matrixWrite{{id: "later", rev: 1000}}
	for id, rev := range content {
		writes = append(writes, matrixWrite{id: id, rev: rev})
	}
	// The new record is behind everything a snapshot covers, or a rebuild would
	// leave it out.
	require.NoError(t, wal.Sync())
	if err := c.rebuild(t, "rebuild after a write", root, writes, matrixDamage{left: -1}, false); damage.left >= 0 {
		require.NoError(t, err)
	}
	checked := engine.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot)
	c.count("check", checked)
	if damage.left >= 0 {
		require.NoError(t, checked, "a check fails on what is not damaged")
	}
	require.NoError(t, wal.Sync())
	if err := c.rebuild(t, "rebuild after a check", root, writes, matrixDamage{left: -1}, false); checked == nil {
		require.NoError(t, err, "the store cannot be rebuilt from its files, and the check says nothing")
	}
}

// retirementStates copies the files at each step of the second snapshot of a
// store, with writes before and behind its cut in several finished files.
func retirementStates(t *testing.T, keep time.Duration) []matrixState {
	lab := newSnapshotDueLab(t)
	require.NoError(t, lab.Close())
	lab.retention, lab.syncMode = keep, "none" // the disk has only what is synced here
	lab.open()
	var states []matrixState
	var writes []matrixWrite
	var store []byte
	var synced uint64
	sync := func() {
		require.NoError(t, lab.wal.Sync())
		synced = lab.wal.sequence.Load()
	}
	write := func(id string, rev int64) {
		if rev == 0 {
			require.NoError(t, lab.DeleteNode(t.Context(), NodeID("test:"+id)))
		} else {
			lab.set(id, map[string]any{"rev": rev})
		}
		writes = append(writes, matrixWrite{lab.wal.sequence.Load(), id, rev})
	}
	taken := map[string]int{}
	copied := func(step string) string {
		if taken[step]++; taken[step] > 1 {
			step = fmt.Sprintf("%s, %d", step, taken[step])
		}
		root := t.TempDir()
		copyFiles(t, lab.wal.config.Dir, filepath.Join(root, "wal"))
		copyFiles(t, lab.snapshotDir, filepath.Join(root, "snapshots"))
		states = append(states, matrixState{name: step, root: root, keep: keep, writes: slices.Clone(writes), synced: synced, store: store})
		return root
	}
	cut := func() {
		var native bytes.Buffer
		require.NoError(t, lab.engine.(*BadgerEngine).BackupTo(t.Context(), &native))
		store = native.Bytes()
	}
	require.NoError(t, os.MkdirAll(lab.snapshotDir, 0o700))

	write("a", 1)
	sync()
	write("b", 1)
	copied("before the first snapshot")
	cut()
	require.Len(t, lab.check(), 1)
	sync()
	write("a", 2)
	write("c", 1)
	write("d", 1)
	_, err := lab.wal.cutForSnapshot()
	require.NoError(t, err)
	write("b", 0)
	write("a", 3)
	_, err = lab.wal.cutForSnapshot()
	require.NoError(t, err)
	write("d", 2)
	sync()
	write("e", 1)
	copied("two finished files behind the snapshot")

	lab.wal.atStep = func(step walStep) error {
		switch {
		case step == walStepMoved: // a roll-over syncs the file first
			synced = lab.wal.sequence.Load()
		case step == walStepRead && taken[string(step)] == 0:
			write("a", 5)
		}
		copied(string(step))
		return nil
	}
	require.NoError(t, lab.createSnapshotAndCompactAt(t.Context(), func(ctx context.Context, snapshot compactionSnapshot, path string) error {
		cut()
		copied("the journal is sealed")
		write("a", 4)
		write("c", 0)
		if err := saveCompactionSnapshot(ctx, snapshot, path); err != nil {
			return err
		}
		half := filepath.Join(copied("half of the snapshot is written"), "snapshots", filepath.Base(path))
		raw, err := os.ReadFile(half)
		require.NoError(t, err)
		require.NoError(t, os.Remove(half))
		require.NoError(t, os.WriteFile(half+".tmp", raw[:len(raw)/2], 0o600))
		copied("the snapshot is published")
		return nil
	}, lab.snapshotDir, true))
	lab.wal.atStep = nil
	copied("the retirement is done")
	write("f", 1)
	sync()
	write("a", 6)
	copied("later writes")
	_, err = lab.wal.cutForSnapshot()
	require.NoError(t, err)
	sync()
	copied("a finished file behind the snapshot")
	listedByV156(t, filepath.Join(copied(listedBefore), "wal"))
	return states
}

// listedBefore is the last state again after a way back through v1.5.6, which
// writes the manifest without the counts and without the checksum.
const listedBefore = "the same, listed by v1.5.6"

// journalDamages are the damages of each file in a state of the current format.
func journalDamages(t *testing.T, state matrixState) func(name string, raw []byte) []matrixDamage {
	return func(name string, raw []byte) []matrixDamage {
		path := filepath.Join(state.root, filepath.FromSlash(name))
		switch {
		case strings.HasSuffix(name, "manifest.json"):
			if strings.HasSuffix(state.name, listedBefore) {
				return nil // nothing says that a number in it is wrong, until this version writes it again
			}
			return manifestDamages(raw)
		case strings.HasPrefix(name, "wal/segments/"):
			_, ends := journalRecordEnds(t, path)
			manifest, err := os.ReadFile(walManifestPath(filepath.Join(state.root, "wal")))
			require.NoError(t, err)
			listed := bytes.Contains(manifest, []byte(filepath.Base(name)))
			// Without a count nobody notices a record taken out of the middle.
			damages := recordDamages(ends, listed && !strings.HasSuffix(state.name, listedBefore), 0, 5)
			if !listed {
				// A crash between two steps of a roll-over has left this file, and no
				// other names it yet. That it is lost as well is a second fault.
				damages = slices.DeleteFunc(damages, func(damage matrixDamage) bool { return damage.name == "removed" })
			}
			return damages
		case name == "wal/wal.log":
			// Only a crash can cut the active file, and only behind what was synced.
			entries, ends := journalRecordEnds(t, path)
			var cuts []matrixDamage
			for i := range entries {
				if entries[i].Sequence <= state.synced {
					continue
				}
				left := 0
				for left < len(state.writes) && state.writes[left].through < entries[i].Sequence {
					left++
				}
				start := 0
				if i > 0 {
					start = ends[i-1]
				}
				for _, at := range []int{start, (start + ends[i]) / 2} {
					damage := cutAt(at)
					damage.left = left
					cuts = append(cuts, damage)
				}
			}
			return cuts
		case strings.HasSuffix(name, ".tmp"):
			return nil
		case strings.HasPrefix(name, "snapshots/"):
			return snapshotDamages(raw)
		}
		t.Fatalf("a file nobody has thought of: %s", name)
		return nil
	}
}

func TestDamageAtEachStepOfARetirement(t *testing.T) {
	cases := newMatrixCases(t)
	for _, keep := range []time.Duration{0, time.Hour} {
		for _, state := range retirementStates(t, keep) {
			state.name = fmt.Sprintf("retention=%v/%s", keep, state.name)
			cases.each(t, state, journalDamages(t, state), cases.verify)
		}
	}
}

// upgradeStates copies a journal in an older format before its conversion, after
// each file of it, and after the originals have got their later name. An older
// writer could name a last number that it had never written.
func upgradeStates(t *testing.T, version uint8, unwritten uint64) []matrixState {
	dir := filepath.Join(t.TempDir(), "wal")
	require.NoError(t, os.MkdirAll(walSegmentsDir(dir), 0o700))
	var writes []matrixWrite
	manifest, sequence := &WALManifest{}, uint64(0)
	for file := range 3 {
		first := sequence + 1
		var raw []byte
		for range 3 {
			sequence++
			id := fmt.Sprintf("doc-%d", sequence)
			data, err := json.Marshal(WALNodeData{Node: &Node{ID: NodeID("test:" + id), Labels: []string{"Doc"}, Properties: map[string]any{"rev": int64(sequence)}}})
			require.NoError(t, err)
			raw = append(raw, priorWALRecord(t, version, WALEntry{Sequence: sequence, Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Operation: OpCreateNode, Database: "test", Data: data, Checksum: crc32Checksum(data)})...)
			writes = append(writes, matrixWrite{sequence, id, int64(sequence)})
		}
		if file == 2 {
			require.NoError(t, os.WriteFile(walActivePath(dir), raw, 0o600))
			break
		}
		sequence += unwritten
		name := fmt.Sprintf("seg-%020d-%020d.wal", first, sequence)
		require.NoError(t, os.WriteFile(filepath.Join(walSegmentsDir(dir), name), raw, 0o600))
		manifest.Segments = append(manifest.Segments, WALSegment{FirstSeq: first, LastSeq: sequence, SizeBytes: int64(len(raw)), CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Path: name})
	}
	document, err := json.MarshalIndent(manifest, "", "  ") // as those versions wrote it, without a checksum
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(walManifestPath(dir), append(document, '\n'), 0o600))
	var states []matrixState
	copied := func(step string) {
		root := t.TempDir()
		copyFiles(t, filepath.Dir(dir), root)
		states = append(states, matrixState{name: fmt.Sprintf("version %d/%d numbers unwritten/%s", version, unwritten, step), root: root, writes: writes})
	}
	copied("before")
	_, err = UpgradeWALV4(dir, WALV4UpgradeOptions{afterPublish: func(rel string) error {
		copied(filepath.Base(rel) + " converted")
		return nil
	}})
	require.NoError(t, err)
	require.NoError(t, os.Rename(dir+v4WALBackupSuffix, dir+v4WALArchiveSuffix+"a-unique-end"))
	copied("originals renamed")
	return states
}

func TestDamageAtEachStepOfAnUpgrade(t *testing.T) {
	cases := newMatrixCases(t)
	for _, version := range []uint8{1, 2, 3} {
		for _, unwritten := range []uint64{0, 2} {
			for _, state := range upgradeStates(t, version, unwritten) {
				cases.each(t, state, func(name string, raw []byte) []matrixDamage {
					switch {
					case strings.HasSuffix(name, "manifest.json"):
						return manifestDamages(raw)
					case strings.Contains(name, "/segments/"):
						_, ends := journalRecordEnds(t, filepath.Join(state.root, filepath.FromSlash(name)))
						// All files are converted, but a crash came before their counts were
						// listed: two faults at once would be needed.
						uncounted := strings.HasSuffix(state.name, "wal.log converted") && strings.HasPrefix(name, "wal/")
						return recordDamages(ends, !uncounted, 0, 5)
					}
					return nil
				}, func(t *testing.T, state matrixState, root string, damage matrixDamage) {
					dir := filepath.Join(root, "wal")
					if _, err := UpgradeWALV4(dir, WALV4UpgradeOptions{}); err != nil {
						cases.expect(t, "upgrade", state.writes, damage, nil, err)
						return
					}
					err := cases.rebuild(t, "rebuild", root, state.writes, damage, false)
					wal, openErr := NewWAL(dir, DefaultWALConfig())
					if openErr == nil {
						require.NoError(t, wal.Close())
					}
					require.Equal(t, err == nil, openErr == nil, "a start and a rebuild disagree: %v / %v", openErr, err)
				})
			}
		}
	}
}
