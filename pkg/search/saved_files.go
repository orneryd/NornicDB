package search

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// savedFileListName names the list of the current sealed files of one saved
// population. Only an encrypted store writes it.
const savedFileListName = "sealed_files"

// errSavedFileRejected reports a sealed file that is not the one this store
// wrote last at its place. The index it holds is built again.
var errSavedFileRejected = errors.New("search: saved file rejected")

// savedFiles writes and reads the saved search files of one service, except the
// vector store's own (VectorFileStore) and the relationship vectors.
//
// In a plaintext store (cipher nil, or a nil *savedFiles) files are written and
// read as they are. In an encrypted store every file is one authenticated
// stream (storage.SearchCheckpointCipher) with a key of its place, so a file
// that was changed, cut, or moved to another place, database or store does not
// open. An older file of the same place would open; it is recognised by the
// list, which holds the identity of the current file of every place and is
// sealed itself. The population record is one of the listed files and names the
// database state it belongs to, so an older list with its older files does not
// fit the record, and an older record does not fit the database.
//
// The list is written just before the file it names is moved into place. A kill
// between the two leaves a file that is not the listed one, which costs a
// build of that index and never a wrong answer.
type savedFiles struct {
	cipher *storage.SearchCheckpointCipher
	logf   func(format string, args ...any)

	mu    sync.Mutex
	lists map[string]map[string]string // directory -> place -> file identity
}

type savedFileList struct {
	Files map[string]string `msgpack:"files"`
}

// savedFilePlace splits a file's path into its population's directory and its
// place there. The files of the two bundles lie one directory deeper.
func savedFilePlace(path string) (dir, place string) {
	dir, place = filepath.Dir(path), filepath.Base(path)
	if bundle := filepath.Base(dir); bundle == ivfHNSWDirName || bundle == ivfpqDirName {
		return filepath.Dir(dir), bundle + "/" + place
	}
	return dir, place
}

func (f *savedFiles) sealed() bool { return f != nil && f.cipher != nil }

// cipherFor returns the cipher of the file at path; nil in a plaintext store.
func (f *savedFiles) cipherFor(path string) *storage.SearchCheckpointCipher {
	if !f.sealed() {
		return nil
	}
	_, place := savedFilePlace(path)
	return f.cipher.For(place)
}

// save writes snapshot to path as MessagePack and makes it the current file.
func (f *savedFiles) save(path string, snapshot any) error {
	return f.write(path, func(dst io.Writer) error { return encodeMsgpackBuffered(dst, snapshot) })
}

// write replaces the file at path with encode's output and makes it current.
func (f *savedFiles) write(path string, encode func(io.Writer) error) error {
	_, err := writeSavedFile(path, encode, f.cipherFor(path), func(id string) (func() error, error) {
		dir, place := savedFilePlace(path)
		return f.record(dir, place, map[string]string{place: id})
	})
	return err
}

// record makes files the current ones of the bundle or single place group in
// dir, replacing what was listed for it. undo restores the previous entries.
func (f *savedFiles) record(dir, group string, files map[string]string) (undo func() error, err error) {
	return f.update(dir, func(list map[string]string) {
		dropSavedFileGroup(list, group)
		maps.Copy(list, files)
	})
}

// adopt makes the files listed in from the current ones of their places in to,
// for a population that is moved there.
func (f *savedFiles) adopt(from, to string) (undo func() error, err error) {
	if !f.sealed() || from == to {
		return func() error { return nil }, nil
	}
	f.mu.Lock()
	staged := maps.Clone(f.listLocked(from))
	delete(f.lists, from)
	f.mu.Unlock()
	return f.update(to, func(list map[string]string) {
		for place := range staged {
			group, _, _ := strings.Cut(place, "/")
			dropSavedFileGroup(list, group)
		}
		maps.Copy(list, staged)
	})
}

func dropSavedFileGroup(list map[string]string, group string) {
	maps.DeleteFunc(list, func(place, _ string) bool {
		return place == group || strings.HasPrefix(place, group+"/")
	})
}

func (f *savedFiles) update(dir string, change func(map[string]string)) (undo func() error, err error) {
	if !f.sealed() {
		return func() error { return nil }, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	previous := f.listLocked(dir)
	next := maps.Clone(previous)
	change(next)
	if err := f.storeLocked(dir, next); err != nil {
		return nil, err
	}
	return func() error {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.storeLocked(dir, previous)
	}, nil
}

func (f *savedFiles) storeLocked(dir string, list map[string]string) error {
	path := filepath.Join(dir, savedFileListName)
	if err := writeSearchCheckpoint(path, &savedFileList{Files: list}, f.cipherFor(path)); err != nil {
		return err
	}
	f.lists[dir] = list
	return nil
}

// listLocked returns dir's list, read once: only this service writes it. A list
// that is missing or does not open names no file, so every file is rejected.
func (f *savedFiles) listLocked(dir string) map[string]string {
	if list, ok := f.lists[dir]; ok {
		return list
	}
	var stored savedFileList
	path := filepath.Join(dir, savedFileListName)
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if err == nil {
		err = errors.Join(decodeSearchCheckpoint(file.File, &stored, f.cipherFor(path)), file.Close())
	}
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			f.log("⚠️ Search: the list of saved search files in %s cannot be used (%v); its indexes are built again", dir, err)
		}
		stored.Files = nil
	}
	if stored.Files == nil {
		stored.Files = make(map[string]string)
	}
	if f.lists == nil {
		f.lists = make(map[string]map[string]string)
	}
	f.lists[dir] = stored.Files
	return stored.Files
}

// drop takes removed files and bundle directories off the list, so that an
// older one put back in their place is not accepted.
func (f *savedFiles) drop(paths ...string) error {
	if !f.sealed() {
		return nil
	}
	for _, path := range paths {
		dir, place := savedFilePlace(path)
		if _, err := security.RootedStat(filepath.Join(dir, savedFileListName)); os.IsNotExist(err) {
			f.mu.Lock()
			delete(f.lists, dir)
			f.mu.Unlock()
			continue
		} else if err != nil {
			return err
		}
		if _, err := f.record(dir, place, nil); err != nil {
			return err
		}
	}
	return nil
}

// forget releases what is remembered of a directory that is removed.
func (f *savedFiles) forget(dir string) {
	if !f.sealed() {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.lists, dir)
}

// open returns the content of the open file saved at path. A sealed file must
// be the listed one; its reader authenticates every chunk it returns, and the
// caller must read to the end (checkpointEnd) before it uses the content.
func (f *savedFiles) open(file *os.File, path string) (io.Reader, error) {
	if !f.sealed() {
		return file, nil
	}
	id, err := storage.SearchCheckpointID(file)
	if err != nil {
		return nil, f.reject(path, err)
	}
	dir, place := savedFilePlace(path)
	f.mu.Lock()
	current := f.listLocked(dir)[place]
	f.mu.Unlock()
	if current != id {
		return nil, f.reject(path, errors.New("it is not the file saved last"))
	}
	src, err := f.cipherFor(path).Open(file)
	if err != nil {
		return nil, f.reject(path, err)
	}
	return src, nil
}

// missing is called when there is no file at path. It is an error when the list
// names one.
func (f *savedFiles) missing(path string) error {
	if !f.sealed() {
		return nil
	}
	dir, place := savedFilePlace(path)
	f.mu.Lock()
	_, listed := f.listLocked(dir)[place]
	f.mu.Unlock()
	if !listed {
		return nil
	}
	return f.reject(path, errors.New("it is missing"))
}

// decode reads the MessagePack value of the open file saved at path.
func (f *savedFiles) decode(file *os.File, path string, dst any) error {
	if !f.sealed() {
		return decodeSearchCheckpoint(file, dst, nil)
	}
	return f.read(file, path, func(reader *bufio.Reader) error { return decodeMsgpackFrom(reader, dst) })
}

// read passes the content of the open file to decode and then requires its
// authenticated end.
func (f *savedFiles) read(file *os.File, path string, decode func(*bufio.Reader) error) error {
	src, err := f.open(file, path)
	if err != nil {
		return err
	}
	reader := bufio.NewReader(src)
	if err = decode(reader); err == nil && f.sealed() {
		err = checkpointEnd(reader)
	}
	if err != nil && f.sealed() {
		return f.reject(path, err)
	}
	return err
}

// readIVFManifest is readIVFHNSWManifest for a service's own files. A sealed
// manifest is MessagePack like the files it names.
func (f *savedFiles) readIVFManifest(ivfDir string) (*ivfHNSWManifest, error) {
	if !f.sealed() {
		return readIVFHNSWManifest(ivfDir)
	}
	path := filepath.Join(ivfDir, ivfHNSWManifestName)
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m := ivfHNSWManifest{dir: ivfDir, files: f}
	if err := errors.Join(f.decode(file.File, path, &m), file.Close()); err != nil {
		return nil, fmt.Errorf("IVF-HNSW manifest: %w", err)
	}
	return &m, nil
}

// writeIVFManifest makes a saved generation current. In an encrypted store it
// lists the generation's cluster files with their identities.
func (f *savedFiles) writeIVFManifest(m *ivfHNSWManifest, clusters map[string]string) error {
	if !f.sealed() {
		return writeIVFHNSWManifest(m)
	}
	path := filepath.Join(m.dir, ivfHNSWManifestName)
	_, err := writeSavedFile(path, func(dst io.Writer) error { return encodeMsgpackBuffered(dst, m) }, f.cipherFor(path), func(id string) (func() error, error) {
		dir, place := savedFilePlace(path)
		clusters[place] = id
		return f.record(dir, ivfHNSWDirName, clusters)
	})
	return err
}

// reject reports a sealed file that is not taken. An error of the disk stays
// one: it says nothing about the file.
func (f *savedFiles) reject(path string, err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return err
	}
	f.log("⚠️ Search: saved search file %s is not used (%v); its index is built again", path, err)
	return fmt.Errorf("%w: %s: %w", errSavedFileRejected, path, err)
}

func (f *savedFiles) log(format string, args ...any) {
	if f.logf != nil {
		f.logf(format, args...)
	}
}
