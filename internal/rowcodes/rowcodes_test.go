package rowcodes

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

var kind = Kind{
	BlockRows: 4, BlockBytes: 64,
	NewHeader: func() ([]byte, error) { return make([]byte, headerBytes), nil },
	Admit:     func([]byte) (*storage.SearchRecordCipher, error) { return nil, nil },
}

func content(digit string, rows int64) Content {
	return ContentOf(strings.Repeat(digit, 64), rows)
}

func blockOf(letter byte) []byte {
	return bytes.Repeat([]byte{letter}, kind.BlockBytes)[:kind.BlockBytes:kind.BlockBytes]
}

func create(t *testing.T, now Content) (*File, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "vectors.vec")
	f, err := Create(path, kind, now)
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	return f, path
}

func open(t *testing.T, path string, now Content) *File {
	t.Helper()
	f, err := Open(path, kind, now)
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func read(t *testing.T, f *File, number int64) []byte {
	t.Helper()
	codes, err := f.Read(number, make([]byte, kind.StoredBytes()), nil)
	require.NoError(t, err)
	return codes
}

func TestBlocksAreReadWhenTheyAreMade(t *testing.T) {
	f, path := create(t, content("a", 9))
	require.Nil(t, read(t, f, 0))
	number, missing := f.Missing(2)
	require.Zero(t, number)
	require.True(t, missing)
	require.NoError(t, f.Put(1, blockOf('b')))
	require.Nil(t, read(t, f, 0), "the file has zeros there")
	require.Equal(t, blockOf('b'), read(t, f, 1))
	require.NoError(t, f.Put(0, blockOf('a')))
	_, missing = f.Missing(2)
	require.False(t, missing)
	require.NoError(t, f.Close())
	require.Nil(t, read(t, f, 1), "closed")
	require.ErrorIs(t, f.Put(1, blockOf('b')), os.ErrClosed)

	f = open(t, path, content("a", 9))
	require.Equal(t, blockOf('a'), read(t, f, 0))
	require.Equal(t, blockOf('b'), read(t, f, 1))
}

// Only the first damage of a block is an error, every one is counted, and a block that is
// written again can be read again.
func TestABrokenBlockIsToldOnceAndCounted(t *testing.T) {
	f, path := create(t, content("a", 8))
	for round := range 3 {
		require.NoError(t, f.Put(0, blockOf('a')))
		file, err := os.OpenFile(path+Suffix, os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = file.WriteAt([]byte{'x'}, blocksStart+20)
		require.NoError(t, err)
		require.NoError(t, file.Close())
		codes, err := f.Read(0, make([]byte, kind.StoredBytes()), nil)
		require.Nil(t, codes)
		require.Equal(t, round == 0, err != nil)
		_, _, damaged := f.Status()
		require.EqualValues(t, round+1, damaged)
		_, missing := f.Missing(1)
		require.True(t, missing)
	}
}

func TestAFileIsTakenOnlyForAContentThatItNames(t *testing.T) {
	a, b, c := content("a", 4), content("b", 8), content("c", 12)
	f, path := create(t, a)
	require.NoError(t, f.Put(0, blockOf('a')))
	require.NoError(t, f.Put(1, blockOf('b')))
	require.NoError(t, f.Follow(a, b))
	require.NoError(t, f.Close())
	for _, now := range []Content{a, b} { // whichever a crash leaves
		f := open(t, path, now)
		made, _, _ := f.Status()
		require.Equal(t, now.rows/4, made, "no block of rows that are gone")
		require.NoError(t, f.Close())
	}
	for _, other := range []Content{c, {}, content("a", 8), content("b", 4)} {
		_, err := Open(path, kind, other)
		require.ErrorIs(t, err, errOther)
	}
	_, err := Open(filepath.Join(t.TempDir(), "vectors.vec"), kind, a)
	require.ErrorIs(t, err, ErrNone)
}

// A start goes back to the first of two contents, and other rows get the numbers of those that
// are gone. From the first block on that is made for them the file does not name the second
// content any more, also when its maker is cut off right then.
func TestABlockOfOtherRowsNeverStandsUnderTheOldName(t *testing.T) {
	a, b := content("a", 4), content("b", 8)
	f, path := create(t, a)
	require.NoError(t, f.Put(0, blockOf('a')))
	require.NoError(t, f.Put(1, blockOf('b')))
	require.NoError(t, f.Follow(a, b))
	require.NoError(t, f.Close())

	f = open(t, path, a)
	before, err := os.ReadFile(path + Suffix)
	require.NoError(t, err)
	require.NoError(t, open(t, path, b).Close(), "opening alone changes nothing")
	require.NoError(t, f.Put(1, blockOf('c'))) // and nothing after it
	after, err := os.ReadFile(path + Suffix)
	require.NoError(t, err)
	require.NotEqual(t, before, after)
	_, err = Open(path, kind, b)
	require.ErrorIs(t, err, errOther)
	require.Equal(t, blockOf('a'), read(t, open(t, path, a), 0))
}

// Two stores of one content read one file. Whoever wants to write to it while the other has
// it open is refused and begins its own, and neither changes what belongs to the other.
func TestNobodyWritesToAFileThatAnotherOneReads(t *testing.T) {
	a, b, c := content("a", 4), content("b", 8), content("c", 8)
	serving, path := create(t, a)
	require.NoError(t, serving.Put(0, blockOf('a')))
	require.NoError(t, serving.Put(1, blockOf('b')))
	require.NoError(t, serving.Follow(a, b))
	next := open(t, path, a)
	before, err := os.ReadFile(path + Suffix)
	require.NoError(t, err)
	require.Equal(t, blockOf('a'), read(t, next, 0))
	require.NoError(t, next.Follow(a, a), "it has this name")
	require.ErrorIs(t, next.Put(1, blockOf('c')), ErrShared)
	require.ErrorIs(t, next.Follow(a, c), ErrShared)
	after, err := os.ReadFile(path + Suffix)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.Equal(t, blockOf('b'), read(t, serving, 1))

	require.NoError(t, next.Close())
	next, err = Create(path, kind, a)
	require.NoError(t, err)
	t.Cleanup(func() { _ = next.Close() })
	require.NoError(t, next.Put(0, blockOf('a')))
	require.NoError(t, next.Put(1, blockOf('c')))
	require.NoError(t, next.Follow(a, c))
	// The serving one saves, moves and ends: its file has no place any more.
	require.NoError(t, serving.Put(2, blockOf('d')))
	require.NoError(t, serving.Follow(b, content("d", 12)))
	require.Equal(t, blockOf('b'), read(t, serving, 1))
	require.ErrorIs(t, serving.Move(filepath.Join(filepath.Dir(path), "other.vec")), errTaken)
	require.NoError(t, serving.Remove())
	require.Equal(t, blockOf('c'), read(t, next, 1))
	require.NoError(t, next.Close())
	require.Equal(t, blockOf('c'), read(t, open(t, path, c), 1))
}

// Who is left alone with a file may write to it, and who has closed it reads nothing of that.
func TestTheLastOneWithAFileWritesToIt(t *testing.T) {
	a, b := content("a", 4), content("b", 8)
	first, path := create(t, a)
	require.NoError(t, first.Put(0, blockOf('a')))
	require.NoError(t, first.Put(1, blockOf('b')))
	require.NoError(t, first.Follow(a, b))
	second := open(t, path, a)
	require.NoError(t, first.Close())
	require.NoError(t, second.Put(1, blockOf('c')))
	require.Equal(t, blockOf('c'), read(t, second, 1))
	require.Nil(t, read(t, first, 1))
}

// A block that an interrupted copy has left from another file is damaged, although that file
// is of the same kind and the block has the same number.
func TestABlockOfAnotherFileIsDamaged(t *testing.T) {
	now := content("a", 8)
	var paths []string
	for _, letter := range []byte("ab") {
		f, path := create(t, now)
		require.NoError(t, f.Put(0, blockOf(letter)))
		require.NoError(t, f.Put(1, blockOf(letter)))
		require.NoError(t, f.Close())
		paths = append(paths, path+Suffix)
	}
	mixed, err := os.ReadFile(paths[0])
	require.NoError(t, err)
	other, err := os.ReadFile(paths[1])
	require.NoError(t, err)
	at := blocksStart + kind.StoredBytes()
	copy(mixed[at:], other[at:])
	require.NoError(t, os.WriteFile(paths[0], mixed, 0o600))
	f := open(t, strings.TrimSuffix(paths[0], Suffix), now)
	require.Equal(t, blockOf('a'), read(t, f, 0))
	codes, err := f.Read(1, make([]byte, kind.StoredBytes()), nil)
	require.Nil(t, codes)
	require.ErrorIs(t, err, errBlock)
}

func TestANewFileIsAnotherFileAndMovesAlong(t *testing.T) {
	old, path := create(t, content("a", 4))
	require.NoError(t, old.Put(0, blockOf('a')))
	fresh, err := Create(path, kind, content("b", 4))
	require.NoError(t, err)
	require.NoError(t, fresh.Put(0, blockOf('b')))
	require.Equal(t, blockOf('a'), read(t, old, 0), "who has the one before reads it on")
	private := filepath.Join(filepath.Dir(path), "private", "vectors.vec")
	require.NoError(t, os.Mkdir(filepath.Dir(private), 0o755))
	for _, to := range []string{private, path} {
		require.NoError(t, fresh.Move(to))
		require.FileExists(t, to+Suffix)
		require.Equal(t, blockOf('b'), read(t, fresh, 0))
	}
	require.Error(t, fresh.Move(filepath.Join(t.TempDir(), "vectors.vec")))
	require.NoError(t, fresh.Remove())
	require.NoFileExists(t, path+Suffix)
}

func TestTheMakerIsInOneState(t *testing.T) {
	var m Maker
	require.True(t, m.Begin())
	require.False(t, m.Begin(), "one at a time")
	m.GiveUp()
	m.End()
	require.False(t, m.Begin())
	m.Retry()
	require.True(t, m.Begin())
	m.End()
	require.True(t, m.Begin())
}
