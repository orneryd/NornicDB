package search

import (
	"math"
	"strings"
	"sync"
)

// A view contains either one string or a single edit against one flat base.
type bm25TextView struct {
	base, change string
	left, right  int
}

func (v bm25TextView) patched() bool { return v.left != 0 || v.right != 0 }

func (v bm25TextView) size() int {
	if !v.patched() {
		return len(v.base)
	}
	return v.left + len(v.change) + v.right
}

func (v bm25TextView) pieces() [3]string {
	if !v.patched() {
		return [3]string{v.base}
	}
	return [3]string{v.base[:v.left], v.change, v.base[len(v.base)-v.right:]}
}

func (v bm25TextView) flat() string {
	if !v.patched() {
		return v.base
	}
	// For a single surviving substring, concatenation can retain the old
	// backing bytes. A promoted edit owns its full text after this read.
	if v.change == "" && v.right == 0 {
		return strings.Clone(v.base[:v.left])
	}
	if v.change == "" && v.left == 0 {
		return strings.Clone(v.base[len(v.base)-v.right:])
	}
	return v.base[:v.left] + v.change + v.base[len(v.base)-v.right:]
}

func (v bm25TextView) matches(offset int, want string) bool {
	if offset < 0 || offset > v.size() || len(want) > v.size()-offset {
		return false
	}
	if !v.patched() {
		return strings.HasPrefix(v.base[offset:], want)
	}
	for _, part := range v.pieces() {
		if offset >= len(part) {
			offset -= len(part)
			continue
		}
		n := min(len(part)-offset, len(want))
		if part[offset:offset+n] != want[:n] {
			return false
		}
		want = want[n:]
		if len(want) == 0 {
			return true
		}
		offset = 0
	}
	return len(want) == 0
}

func (v bm25TextView) ascii() bool {
	for _, p := range v.pieces() {
		if !isASCII(p) {
			return false
		}
	}
	return true
}

func (v bm25TextView) equal(w bm25TextView) bool {
	if v.size() != w.size() {
		return false
	}
	offset := 0
	for _, s := range w.pieces() {
		if !v.matches(offset, s) {
			return false
		}
		offset += len(s)
	}
	return true
}

// The index read lock permits concurrent readers. Promote once per revision
// when a caller requires a contiguous string, releasing the prior backing.
type bm25DocumentEdit struct {
	mu      sync.Mutex
	current bm25TextView
}

func (e *bm25DocumentEdit) view() bm25TextView {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.current
}

func (e *bm25DocumentEdit) flatten() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.current.patched() {
		e.current = bm25TextView{base: e.current.flat()}
	}
	return e.current.base
}

func (f *FulltextIndexV2) documentViewLocked(id string) (bm25TextView, bool) {
	text, ok := f.documents[id]
	if ok && text == "" {
		if edit := f.edits[id]; edit != nil {
			return edit.view(), true
		}
	}
	return bm25TextView{base: text}, ok
}

func (f *FulltextIndexV2) documentTextLocked(id string) (string, bool) {
	text, ok := f.documents[id]
	if ok && text == "" {
		if edit := f.edits[id]; edit != nil {
			return edit.flatten(), true
		}
	}
	return text, ok
}

func (f *FulltextIndexV2) flattenDocumentsLocked() {
	for id, edit := range f.edits {
		f.documents[id] = edit.flatten()
	}
	f.edits = nil
}

// Ordinary snapshots borrow the current maps with the usual read lock. When
// edits need promotion, try the shared lock again after the short write. A
// second writer winning the handoff still permits a finite snapshot.
func (f *FulltextIndexV2) lockBorrowedDocuments() func() {
	for attempt := 0; ; attempt++ {
		f.lockWithCurrentLexicon()
		if len(f.edits) == 0 {
			return f.mu.RUnlock
		}
		f.mu.RUnlock()
		f.mu.Lock()
		f.flattenDocumentsLocked()
		f.rebuildLexiconLocked()
		if attempt != 0 {
			return f.mu.Unlock
		}
		f.mu.Unlock()
	}
}

// composeBM25Text compares the new, space-separated fragments to one immutable
// base. Successive revisions can always use that same base without retaining
// a chain of edits. Store a flat string when the discarded text is too large.
func composeBM25Text(old string, parts []string) bm25TextView {
	total := max(0, len(parts)-1)
	for _, p := range parts {
		if len(p) > math.MaxInt-total {
			return bm25TextView{base: strings.Join(parts, " ")}
		}
		total += len(p)
	}
	if total < 1024 || len(old)-total > total || len(old) < total/2 {
		return bm25TextView{base: strings.Join(parts, " ")}
	}
	fragments := 2*len(parts) - 1
	at := func(i int) string {
		if i%2 == 1 {
			return " "
		}
		return parts[i/2]
	}
	left := 0
	for i := 0; i < fragments; i++ {
		s := at(i)
		if strings.HasPrefix(old[left:], s) {
			left += len(s)
			continue
		}
		limit := min(len(old)-left, len(s))
		for j := 0; j < limit; j++ {
			if old[left] != s[j] {
				break
			}
			left++
		}
		break
	}
	right := 0
	for i := fragments - 1; i >= 0; i-- {
		s := at(i)
		n := min(len(s), len(old)-left-right, total-left-right)
		if n == 0 {
			if len(s) == 0 {
				continue
			}
			break
		}
		a := old[len(old)-right-n : len(old)-right]
		b := s[len(s)-n:]
		if a == b {
			right += n
			if n < len(s) {
				break
			}
			continue
		}
		for j := n - 1; j >= 0 && a[j] == b[j]; j-- {
			right++
		}
		break
	}
	if left+right == len(old) && left+right == total {
		return bm25TextView{base: old}
	}
	if len(old)-left-right > min(4096, total/16) || left+right < total/2 {
		return bm25TextView{base: strings.Join(parts, " ")}
	}
	var change strings.Builder
	change.Grow(total - left - right)
	pos := 0
	for i := 0; i < fragments && pos < total-right; i++ {
		s := at(i)
		start, end := max(0, left-pos), min(len(s), total-right-pos)
		if start < end {
			change.WriteString(s[start:end])
		}
		pos += len(s)
	}
	return bm25TextView{base: old, change: change.String(), left: left, right: right}
}
