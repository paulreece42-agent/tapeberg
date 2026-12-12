package cache

import (
	"bytes"
	"io"
	"sync"
	"testing"
)

// countingReader is a fake streaming part: it counts Seek calls (one
// Seek+Read = one S3 Range GET on the real backend) and serves
// deterministic bytes.
type countingReader struct {
	data   []byte
	mu     sync.Mutex
	off    int64
	refill int
}

func (c *countingReader) Read(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.off >= int64(len(c.data)) {
		return 0, io.EOF
	}
	n := copy(p, c.data[c.off:])
	c.off += int64(n)
	return n, nil
}

func (c *countingReader) Seek(offset int64, whence int) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refill++
	switch whence {
	case io.SeekStart:
		c.off = offset
	case io.SeekCurrent:
		c.off += offset
	default:
		c.off = int64(len(c.data)) + offset
	}
	return c.off, nil
}
func (c *countingReader) Close() error { return nil }

func newCountingReader(size int64, fill byte) *countingReader {
	return &countingReader{data: bytes.Repeat([]byte{fill}, int(size))}
}

func TestBufferedReadAtSequentialRequestsAmortized(t *testing.T) {
	// 256 KB part, 64 KB window, 8 KB ReadAts (ServeContent's 32 KB
	// buffer, shrunk for the test): 32 reads must refill the window ~4
	// times, not 32 — that ratio is the whole fix.
	const size, window, chunk = 256 << 10, 64 << 10, 8 << 10
	rs := newCountingReader(size, 0xAB)
	b := newBufferedReadAt(rs, size)
	b.window = window
	buf := make([]byte, chunk)
	var off int64
	for off < size {
		n, err := b.ReadAt(buf, off)
		if err != nil && err != io.EOF {
			t.Fatalf("ReadAt(%d): %v", off, err)
		}
		if n != chunk {
			t.Fatalf("ReadAt(%d) = %d bytes, want %d", off, n, chunk)
		}
		for i := range buf {
			if buf[i] != 0xAB {
				t.Fatalf("ReadAt(%d): byte %d = %#x, want 0xAB", off, i, buf[i])
			}
		}
		off += int64(n)
	}
	if rs.refill > int(size/window)+1 {
		t.Fatalf("sequential 8 KB ReadAts caused %d window refills, want <= %d", rs.refill, size/window+1)
	}
	if off != size {
		t.Fatalf("read %d bytes total, want %d", off, size)
	}
}

func TestBufferedReadAtContract(t *testing.T) {
	const size = 100 << 10
	rs := newCountingReader(size, 0xCD)
	b := newBufferedReadAt(rs, size)
	b.window = 32 << 10

	// Exact read at a window boundary.
	p := make([]byte, 10)
	if n, err := b.ReadAt(p, 32<<10); n != 10 || err != nil {
		t.Fatalf("ReadAt at window boundary: n=%d err=%v", n, err)
	}
	// Read past the end: io.ReaderAt requires (0, io.EOF).
	if n, err := b.ReadAt(p, size+1); n != 0 || err != io.EOF {
		t.Fatalf("ReadAt past end: n=%d err=%v, want 0, io.EOF", n, err)
	}
	// Read straddling the part tail: n < len(p) with io.EOF.
	tail := make([]byte, 4096)
	n, err := b.ReadAt(tail, size-1024)
	if n != 1024 || err != io.EOF {
		t.Fatalf("ReadAt tail: n=%d err=%v, want 1024, io.EOF", n, err)
	}
	for i := 0; i < n; i++ {
		if tail[i] != 0xCD {
			t.Fatalf("tail byte %d = %#x", i, tail[i])
		}
	}
	// Backward seek after forward reads (issue #41 shape): positionless.
	if n, err := b.ReadAt(p, 0); n != 10 || err != nil {
		t.Fatalf("backward ReadAt: n=%d err=%v", n, err)
	}
	if got, want := p[0], byte(0xCD); got != want {
		t.Fatalf("backward read byte = %#x, want %#x", got, want)
	}
}

func TestConcatReadSeekerBufferedParts(t *testing.T) {
	// Two S3-flavored parts through the buffered wrapper: a sequential
	// read across the part boundary must return exactly the concat
	// bytes, and refills stay proportional to part size (not to read
	// count).
	const psize = 128 << 10
	r1, r2 := newCountingReader(psize, 0x11), newCountingReader(psize, 0x22)
	b1, b2 := newBufferedReadAt(r1, psize), newBufferedReadAt(r2, psize)
	b1.window, b2.window = 32<<10, 32<<10
	c := &ConcatReadSeeker{
		parts: []readSeekCloserAt{
			readSeekCloserAtImpl{Reader: r1, Seeker: r1, Closer: r1, ReaderAt: b1},
			readSeekCloserAtImpl{Reader: r2, Seeker: r2, Closer: r2, ReaderAt: b2},
		},
		sizes: []int64{psize, psize},
	}
	defer c.Close()

	buf := make([]byte, 16<<10)
	var off int64
	for off < 2*psize {
		n, err := c.Read(buf)
		if err != nil && err != io.EOF {
			t.Fatalf("Read at %d: %v", off, err)
		}
		for i := 0; i < n; i++ {
			want := byte(0x11)
			if off+int64(i) >= psize {
				want = 0x22
			}
			if buf[i] != want {
				t.Fatalf("byte at %d = %#x, want %#x", off+int64(i), buf[i], want)
			}
		}
		off += int64(n)
	}
	if off != 2*psize {
		t.Fatalf("read %d total, want %d", off, 2*psize)
	}
	// The fix's whole point: ~window-sized refills, not per-32KB GETs.
	if r1.refill > int(psize/(32<<10))+1 || r2.refill > int(psize/(32<<10))+1 {
		t.Fatalf("refills r1=%d r2=%d — per-read round-trips are back", r1.refill, r2.refill)
	}
}
