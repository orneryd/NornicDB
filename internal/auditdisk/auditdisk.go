// Package auditdisk provides the file of an audit log whose disk a test holds or
// fails. It does not import pkg/audit, so that package's own tests can use it.
package auditdisk

import (
	"os"
	"sync"

	"github.com/orneryd/nornicdb/internal/testlatch"
)

// Disk opens files that go through it. It counts the writes and the flushes and
// notices a file that is closed with unflushed bytes.
type Disk struct {
	mu              sync.Mutex
	writes, flushes int
	closedUnflushed bool
	content         []byte // everything written, in order
	durable         int    // bytes of content that a completed flush covers
	held            *testlatch.Latch
	entered         chan struct{}
	failWrite       func(p []byte) (int, error)
	failFlush       error
}

// New returns a disk that neither holds nor fails anything.
func New() *Disk { return &Disk{entered: make(chan struct{}, 4096)} }

// File is an open file on a Disk.
type File struct {
	*os.File
	disk      *Disk
	unflushed bool
}

// Open opens path for appending and creates it if it does not exist.
func (d *Disk) Open(path string) (*File, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0640)
	if err != nil {
		return nil, err
	}
	return &File{File: file, disk: d}, nil
}

// Hold makes every flush from now on wait until the returned latch is released.
func (d *Disk) Hold() *testlatch.Latch {
	latch := testlatch.New()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.held = latch
	return latch
}

// Entered has one signal for each flush that is or was held.
func (d *Disk) Entered() <-chan struct{} { return d.entered }

// Fail makes every write and flush from now on fail; nil ends it. The write
// function gets the bytes and returns how many of them reach the file.
func (d *Disk) Fail(write func(p []byte) (int, error), flush error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.failWrite, d.failFlush = write, flush
}

// Writes returns the number of writes so far.
func (d *Disk) Writes() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.writes
}

// Flushes returns the number of flushes so far.
func (d *Disk) Flushes() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.flushes
}

// Durable returns everything that was on the disk after the last completed flush.
func (d *Disk) Durable() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return string(d.content[:d.durable])
}

// ClosedUnflushed reports whether a file was closed with unflushed bytes.
func (d *Disk) ClosedUnflushed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closedUnflushed
}

func (f *File) Write(p []byte) (int, error) {
	f.disk.mu.Lock()
	f.disk.writes++
	f.unflushed = true
	fail := f.disk.failWrite
	f.disk.mu.Unlock()
	n, failure := len(p), error(nil)
	if fail != nil {
		n, failure = fail(p)
	}
	n, err := f.File.Write(p[:n])
	f.disk.mu.Lock()
	f.disk.content = append(f.disk.content, p[:n]...)
	f.disk.mu.Unlock()
	if failure != nil {
		return n, failure
	}
	return n, err
}

func (f *File) Sync() error {
	f.disk.mu.Lock()
	f.disk.flushes++
	f.unflushed = false
	held, err, written := f.disk.held, f.disk.failFlush, len(f.disk.content)
	f.disk.mu.Unlock()
	if held != nil {
		f.disk.entered <- struct{}{}
		held.Wait()
	}
	if err == nil {
		f.disk.mu.Lock()
		f.disk.durable = max(f.disk.durable, written)
		f.disk.mu.Unlock()
	}
	return err
}

func (f *File) Close() error {
	f.disk.mu.Lock()
	f.disk.closedUnflushed = f.disk.closedUnflushed || f.unflushed
	f.disk.mu.Unlock()
	return f.File.Close()
}
