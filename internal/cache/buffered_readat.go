package cache

import (
	"fmt"
	"io"
	"sync"
)

// s3CacheReadWindow is the read-ahead window served from memory for
// each non-file cache part. A sequential client download of a multipart
// object served through ConcatReadSeeker issues one ReadAt per
// ServeContent copy buffer (32 KB); against an S3 cache backend every
// ReadAt is a fresh signed Range GET (minio Object.ReadAt), so 32 KB
// granularity reduced a Garage-speed download to ~10-20 Mbps — one
// round-trip per 32 KB. Buffering a window means one Range GET per
// window instead: the download runs at the endpoint's streaming speed.
// Windows are allocated lazily per part, so a sequential download holds
// only one or two at a time; a fully random-access workload trades
// memory (window × touched parts) for round-trips.
const s3CacheReadWindow = int64(16 << 20)

// bufferedReadAt wraps a streaming cache reader (an S3 GET with a
// positionless window refill via Seek) in an io.ReaderAt with
// read-ahead. It preserves the ConcatReadSeeker positionless-ReadAt
// design (issue #41) while removing the per-copy-buffer round-trip.
type bufferedReadAt struct {
	rs     io.ReadSeekCloser
	size   int64
	window int64

	mu      sync.Mutex
	win     []byte // cached bytes covering [winOff, winOff+len(win))
	winOff  int64
	winFill bool // false until the first refill (win may be legitimately empty only at EOF)
}

func newBufferedReadAt(rs io.ReadSeekCloser, size int64) *bufferedReadAt {
	return &bufferedReadAt{rs: rs, size: size, window: s3CacheReadWindow}
}

// refill loads the window starting at off. The caller holds mu.
func (b *bufferedReadAt) refill(off int64) error {
	if off >= b.size {
		b.winOff, b.win, b.winFill = off, nil, true
		return nil
	}
	n := b.window
	if off+n > b.size {
		n = b.size - off
	}
	if int64(cap(b.win)) < n {
		b.win = make([]byte, n)
	}
	b.win = b.win[:n]
	if _, err := b.rs.Seek(off, io.SeekStart); err != nil {
		return err
	}
	// The window is clamped to the part's size, so ReadFull must fill
	// it exactly; a short fill means the cache object shrank underneath
	// us, which is a hard error, not a partial result.
	if _, err := io.ReadFull(b.rs, b.win); err != nil {
		return fmt.Errorf("read window at %d: %w", off, err)
	}
	b.winOff = off
	b.winFill = true
	return nil
}

// ReadAt implements io.ReaderAt with the read-ahead window.
func (b *bufferedReadAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if off >= b.size {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	if !b.winFill || off < b.winOff || off+int64(len(p)) > b.winOff+int64(len(b.win)) {
		if err := b.refill(off); err != nil {
			return 0, err
		}
	}
	n := copy(p, b.win[off-b.winOff:])
	if n < len(p) {
		// Window covers to part end (refill clamps to size), so a short
		// read here is EOF at the part tail.
		if off+int64(n) >= b.size {
			return n, io.EOF
		}
		return n, fmt.Errorf("short read at %d: got %d of %d bytes", off, n, len(p))
	}
	return n, nil
}

// Read/Seek/Closer pass through so the wrapper still satisfies
// io.ReadSeekCloser for callers that use the streaming interface.
func (b *bufferedReadAt) Read(p []byte) (int, error) {
	return b.rs.Read(p)
}
func (b *bufferedReadAt) Seek(offset int64, whence int) (int64, error) {
	return b.rs.Seek(offset, whence)
}
func (b *bufferedReadAt) Close() error {
	return b.rs.Close()
}
