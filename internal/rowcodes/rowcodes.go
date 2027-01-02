// Package rowcodes keeps the file with the codes of a vector file (pkg/search), a block of
// them for each block of its rows. What of it is missing, damaged or of another vector file
// counts as not made. A File is the one owner of two states, and nobody outside can set either:
//
//   - Which blocks are made. Read asks, reads and checks in one step; Put writes, then notes.
//   - Which contents of the vector file the codes belong to. Create and Follow name them in
//     the file, and Open takes only a file that names the content it is asked for.
//
// Each file has an identity by chance, which the checksum of every block holds: a block of
// another file counts as damaged. Several Files can have one file open. Who has opened it
// makes it its own before the first write, and cannot while another has it open (ErrShared):
// it begins a new one. Who has it as its own writes on when another opens it: it only adds
// blocks behind those that the other takes, or writes one of the same rows again. And a File
// moves or removes only what is still its own file.
//
// Locks, in the order in which they are taken:
//
//  1. the turn of the maker of codes (pkg/search, rowCodeTurn)
//  2. VectorFileStore.checkpointMu: save, move, compaction, close, and beginning a File
//  3. VectorFileStore.appendMu
//  4. VectorFileStore.mu
//  5. files: a file is opened, closed, moved or removed, or becomes a File's own to write to
//  6. File.mu, which is never held while the disk is read or written
package rowcodes

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Suffix is what the name of the file has behind that of the vector file.
const Suffix = ".codes"

// The parts of the file: the header of a vector file with the name of this form, the
// identity of the file with the names of two contents, and the blocks, which begin on a
// page. Names and blocks have a checksum behind them and are sealed in an encrypted store.
// Change formName whenever something of this changes.
const (
	formName    = "codes 3"
	nameStart   = 9
	headerBytes = 64
	blocksStart = 4096
	sumBytes    = 4
	namesBytes  = len(identity{}) + 2*(32+8) + sumBytes
)

type identity [16]byte

// files are the open Files of this process, each with its file as the system knows it.
var files = struct {
	sync.Mutex
	open map[*File]os.FileInfo
}{open: map[*File]os.FileInfo{}}

// Content is a content of the vector file, as .meta describes it.
type Content struct {
	digest string // of a SHA-256, in hexadecimal; the zero Content is that of no save
	rows   int64
}

// ContentOf is a content as a whole: nobody outside sets a part of one.
func ContentOf(digest string, rows int64) Content { return Content{digest, rows} }

// Kind is what the caller knows of a block and of the header, which has the key of a store.
type Kind struct {
	BlockRows, BlockBytes int
	Overhead              int // what sealing adds to a block
	NewHeader             func() ([]byte, error)
	Admit                 func(header []byte) (*storage.SearchRecordCipher, error) // nil in the clear
}

// StoredBytes and OpenedBytes are the lengths of the two buffers that Read needs. The second
// is for an encrypted store only.
func (k Kind) StoredBytes() int { return k.OpenedBytes() + k.Overhead }
func (k Kind) OpenedBytes() int { return k.BlockBytes + sumBytes }

// ErrShared is the answer to a write to a file that another File has open too: nothing was
// written. Who wants to write gives its File up and begins a new one.
var ErrShared = errors.New("search: another store reads the file with the vector codes")

// Why a file is not taken, or not moved.
var (
	ErrNone    = errors.New("there are none")
	errDamaged = errors.New("their file is damaged, of another version or of another key")
	errOther   = errors.New("they belong to another state of the vector file")
	errCut     = errors.New("their file is cut off, or none of the vectors it is of was saved")
	errTaken   = errors.New("another file has taken their place")
	errBlock   = errors.New("search: a block of vector codes is damaged")
)

// File is the open file. A nil File has no codes.
type File struct {
	file *security.RootedFile
	kind Kind
	seal *storage.SearchRecordCipher
	id   identity
	now  Content // that it was opened for

	path   string // files
	own    bool   // files: it may be written to (settle)
	closed atomic.Bool
	mu     sync.Mutex
	blocks []block
}

// block is the state of one. Writing gives it another turn: who has read the bytes before
// cannot call the new ones broken.
type block struct {
	made    bool
	turn    uint32
	damaged int
}

// Create begins a new file for the vector file at vecPath, which has this content now. One that
// lies there is replaced and not written to.
func Create(vecPath string, kind Kind, now Content) (*File, error) {
	header, err := kind.NewHeader()
	if err != nil {
		return nil, err
	}
	copy(header[nameStart:], formName)
	f := &File{path: vecPath + Suffix, kind: kind, own: true}
	_, _ = rand.Read(f.id[:]) // it never fails
	if f.seal, err = kind.Admit(header); err != nil {
		return nil, err
	}
	files.Lock()
	defer files.Unlock()
	if err := security.RemoveRootedPath(f.path); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if f.file, err = security.OpenRootedFile(f.path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644); err != nil {
		return nil, err
	}
	if _, err = f.file.WriteAt(header, 0); err == nil {
		err = f.name(now, now)
	}
	if err == nil {
		files.open[f], err = f.file.Stat()
	}
	if err != nil {
		return nil, errors.Join(err, f.close(), security.RemoveRootedPath(f.path))
	}
	return f, nil
}

// Open takes the file beside the vector file with this content, or says why it does not.
// Blocks of rows that were not committed are not taken: these rows are gone, and others will
// have their numbers.
func Open(vecPath string, kind Kind, now Content) (*File, error) {
	files.Lock()
	defer files.Unlock()
	path := vecPath + Suffix
	file, err := security.OpenRootedFile(path, os.O_RDWR, 0o644)
	if os.IsNotExist(err) {
		return nil, ErrNone
	}
	if err != nil {
		return nil, err
	}
	f := &File{path: path, file: file, kind: kind, now: now}
	blocks, err := f.fits(now)
	if err != nil {
		return nil, errors.Join(err, f.close())
	}
	f.blocks = make([]block, blocks)
	for i := range f.blocks {
		f.blocks[i].made = true // reading it tells
	}
	return f, nil
}

// fits returns how many blocks an opened file has for the vector file with this content. The
// caller holds files.
func (f *File) fits(now Content) (blocks int64, err error) {
	begin := make([]byte, headerBytes+namesBytes+f.kind.Overhead)
	if _, err := f.file.ReadAt(begin, 0); err != nil || string(begin[nameStart:][:len(formName)]) != formName {
		return 0, errDamaged
	}
	if f.seal, err = f.kind.Admit(begin[:headerBytes]); err != nil {
		return 0, errDamaged
	}
	stored := begin[headerBytes:]
	if f.seal != nil {
		if stored, err = f.seal.Open(make([]byte, 0, namesBytes), stored, 0); err != nil {
			return 0, errDamaged
		}
	}
	names, sum := stored[:namesBytes-sumBytes], binary.LittleEndian.Uint32(stored[namesBytes-sumBytes:])
	if sum != crc32.Checksum(names, sums) {
		return 0, errDamaged
	}
	names = names[copy(f.id[:], names):]
	own := appendContent(nil, now)
	if now.rows <= 0 || !slices.Equal(names[:len(own)], own) && !slices.Equal(names[len(own):], own) {
		return 0, errOther
	}
	info, err := f.file.Stat()
	if err != nil {
		return 0, err
	}
	files.open[f] = info
	if blocks = min(now.rows/int64(f.kind.BlockRows), (info.Size()-blocksStart)/int64(f.kind.StoredBytes())); blocks <= 0 {
		return 0, errCut
	}
	return blocks, nil
}

// settle comes before every write. The first one takes off what Open did not take, and the
// name of a content that was not reached; another File could still read these.
func (f *File) settle() error {
	files.Lock()
	defer files.Unlock()
	if f.own {
		return nil
	}
	for other, file := range files.open {
		if other != f && os.SameFile(file, files.open[f]) {
			return ErrShared
		}
	}
	if err := f.file.Truncate(f.offset(int64(len(f.blocks)))); err != nil {
		return err
	}
	if err := f.name(f.now, f.now); err != nil {
		return err
	}
	f.own = true
	return nil
}

// Follow is called before the vector file gets another content, with the last one and the
// next: the codes belong to both, whichever a crash leaves. The blocks are on the disk before.
// For the content that it was opened for a file needs no write, and can be shared.
func (f *File) Follow(last, next Content) error {
	if err := f.settle(); err != nil {
		if errors.Is(err, ErrShared) && next == f.now {
			return nil
		}
		return err
	}
	if err := f.file.Sync(); err != nil {
		return err
	}
	return f.name(last, next)
}

func (f *File) name(contents ...Content) error {
	stored := append(make([]byte, 0, namesBytes), f.id[:]...)
	for _, content := range contents {
		stored = appendContent(stored, content)
	}
	stored = binary.LittleEndian.AppendUint32(stored, crc32.Checksum(stored, sums))
	if f.seal != nil {
		var err error
		if stored, err = f.seal.Seal(nil, stored, 0); err != nil {
			return err
		}
	}
	if _, err := f.file.WriteAt(stored, headerBytes); err != nil {
		return err
	}
	return f.file.Sync()
}

func appendContent(to []byte, content Content) []byte {
	var digest [32]byte
	_, _ = hex.Decode(digest[:], []byte(content.digest))
	return binary.LittleEndian.AppendUint64(append(to, digest[:]...), uint64(content.rows))
}

var sums = crc32.MakeTable(crc32.Castagnoli)

// sumOf is the checksum of a block. It holds the identity of the file and the number of the
// block, so that one of another file or at another's place does not pass for it.
func (f *File) sumOf(codes []byte, number int64) uint32 {
	place := binary.LittleEndian.AppendUint64(f.id[:len(f.id):len(f.id)], uint64(number))
	return crc32.Update(crc32.Checksum(place, sums), sums, codes)
}

func (f *File) offset(number int64) int64 {
	return blocksStart + number*int64(f.kind.StoredBytes())
}

// Read returns the codes of a block, in one of the two buffers, or nil when there are none. An
// error comes with the first damage of a block: a disk that loses data must show.
func (f *File) Read(number int64, stored, opened []byte) ([]byte, error) {
	if f == nil {
		return nil, nil
	}
	var asked block
	f.mu.Lock()
	if number < int64(len(f.blocks)) {
		asked = f.blocks[number]
	}
	f.mu.Unlock()
	if !asked.made {
		return nil, nil
	}
	codes, err := f.read(number, stored[:f.kind.StoredBytes()], opened)
	if f.closed.Load() { // another File can write to it since
		return nil, nil
	}
	if codes != nil {
		return codes, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	b := &f.blocks[number]
	if b.turn != asked.turn || !b.made {
		return nil, nil // written anew meanwhile, or found by another reader
	}
	if b.made = false; err == nil {
		return nil, nil // it was never written
	}
	if b.damaged++; b.damaged > 1 {
		err = nil
	}
	return nil, err
}

// read returns nil for a block that was never written: the file has nothing but zeros there.
func (f *File) read(number int64, stored, opened []byte) (codes []byte, err error) {
	if _, err := f.file.ReadAt(stored, f.offset(number)); err != nil {
		return nil, err
	}
	if len(bytes.TrimLeft(stored, "\x00")) == 0 {
		return nil, nil
	}
	if f.seal != nil {
		if stored, err = f.seal.Open(opened[:0], stored, number+1); err != nil {
			return nil, errors.Join(errBlock, err)
		}
	}
	last := len(stored) - sumBytes
	if binary.LittleEndian.Uint32(stored[last:]) != f.sumOf(stored[:last], number) {
		return nil, errBlock
	}
	return stored[:last], nil
}

// Put stores the codes of a block, which have room for OpenedBytes, and then it is made. It
// returns os.ErrClosed when the file was given up.
func (f *File) Put(number int64, codes []byte) (err error) {
	if err := f.settle(); err != nil {
		return err
	}
	codes = binary.LittleEndian.AppendUint32(codes[:f.kind.BlockBytes], f.sumOf(codes[:f.kind.BlockBytes], number))
	if f.seal != nil {
		if codes, err = f.seal.Seal(nil, codes, number+1); err != nil {
			return err
		}
	}
	if _, err := f.file.WriteAt(codes, f.offset(number)); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if more := int(number) + 1 - len(f.blocks); more > 0 {
		f.blocks = append(f.blocks, make([]block, more)...)
	}
	f.blocks[number].made = true
	f.blocks[number].turn++
	return nil
}

// Missing returns the first of so many blocks that is not made.
func (f *File) Missing(blocks int64) (number int64, missing bool) {
	if f == nil {
		return 0, blocks > 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for number = range blocks {
		if number >= int64(len(f.blocks)) || !f.blocks[number].made {
			return number, true
		}
	}
	return 0, false
}

// Status tells how many blocks are made, as far as they were read since Open, the size of
// the file, also with blocks that are to be made again, and how often one was found damaged
// since the file was opened.
func (f *File) Status() (made, bytes, damaged int64) {
	if f == nil {
		return 0, 0, 0
	}
	if info, err := f.file.Stat(); err == nil {
		bytes = info.Size()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range f.blocks {
		if b.made {
			made++
		}
		damaged += int64(b.damaged)
	}
	return made, bytes, damaged
}

// Move takes the file to the vector file at vecPath, in a folder that holds the present one
// or lies in it. It stays open: its maker can be writing.
func (f *File) Move(vecPath string) error {
	files.Lock()
	defer files.Unlock()
	if !f.lies() {
		return errTaken
	}
	old, path := f.path, vecPath+Suffix
	for _, outer := range [2]string{filepath.Dir(path), filepath.Dir(old)} {
		from, fromErr := filepath.Rel(outer, old)
		to, toErr := filepath.Rel(outer, path)
		if fromErr != nil || toErr != nil || !filepath.IsLocal(from) || !filepath.IsLocal(to) {
			continue
		}
		root, err := os.OpenRoot(outer)
		if err != nil {
			return err
		}
		if err := errors.Join(root.Rename(from, to), root.Close()); err != nil {
			return err
		}
		f.path = path
		return nil
	}
	return errors.New("neither folder lies in the other")
}

// Close ends the use of the file, also by readers and a maker that still have it. It stays.
func (f *File) Close() error {
	if f == nil {
		return nil
	}
	files.Lock()
	defer files.Unlock()
	return f.close()
}

func (f *File) close() error {
	f.closed.Store(true)
	delete(files.open, f)
	return f.file.Close()
}

// lies reports whether the file at the path is still this one.
func (f *File) lies() bool {
	there, err := security.RootedStat(f.path)
	return err == nil && os.SameFile(files.open[f], there)
}

// Remove is Close, and the file goes too, unless another one has taken its place.
func (f *File) Remove() error {
	if f == nil {
		return nil
	}
	files.Lock()
	defer files.Unlock()
	lies, err := f.lies(), f.close()
	if lies {
		err = errors.Join(err, security.RemoveRootedPath(f.path))
	}
	return err
}

// Maker is what is done about making the codes of a store.
type Maker struct{ state atomic.Int32 }

const (
	idle int32 = iota
	busy
	givenUp
)

func (m *Maker) Begin() bool { return m.state.CompareAndSwap(idle, busy) }
func (m *Maker) End()        { m.state.CompareAndSwap(busy, idle) }

// GiveUp ends the making until Retry, or a restart of the server.
func (m *Maker) GiveUp() { m.state.Store(givenUp) }
func (m *Maker) Retry()  { m.state.CompareAndSwap(givenUp, idle) }
