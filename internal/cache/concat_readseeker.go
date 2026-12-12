// ConcatReadSeeker serves a multipart object as one logical byte
// stream: it opens every part through the cache and concatenates them
// in part order behind a single io.ReadSeeker.

package cache

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/paulreece42/tapeberg/internal/logx"
)

type readSeekCloserAt interface {
	io.Reader
	io.Seeker
	io.Closer
	ReadAt(p []byte, off int64) (int, error)
}

type readSeekCloserAtImpl struct {
	io.Reader
	io.Seeker
	io.Closer
	io.ReaderAt
}

// ConcatReadSeeker reads across an ordered list of cache objects as one
// virtual file — the multipart merge, including Range requests via
// http.ServeContent.
type ConcatReadSeeker struct {
	parts []readSeekCloserAt
	sizes []int64
	pos   int64
}

func NewConcatReadSeeker(paths []string) (*ConcatReadSeeker, error) {
	c := &ConcatReadSeeker{}
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			c.Close()
			return nil, err
		}
		fi, err := f.Stat()
		if err != nil {
			f.Close()
			c.Close()
			return nil, err
		}
		c.parts = append(c.parts, f)
		c.sizes = append(c.sizes, fi.Size())
	}
	return c, nil
}

// NewConcatReadSeekerCacheFor opens each locator through the backend
// that owns it. Multipart objects can legitimately have parts in
// different caches after a mixed-backend restore (for example uploaded
// parts still on NVMe and restored parts in S3).
func NewConcatReadSeekerCacheFor(ctx context.Context, cacheFor func(string) Cache, locators []string) (*ConcatReadSeeker, error) {
	out := &ConcatReadSeeker{}
	for _, loc := range locators {
		c := cacheFor(loc)
		info, err := c.Stat(ctx, loc)
		if err != nil {
			out.Close()
			return nil, err
		}
		if !info.Exists {
			out.Close()
			return nil, fmt.Errorf("cache object %s is missing", loc)
		}
		rs, err := c.OpenSeeker(ctx, loc)
		if err != nil {
			out.Close()
			return nil, err
		}
		ra, ok := rs.(io.ReaderAt)
		if !ok {
			rs.Close()
			out.Close()
			return nil, fmt.Errorf("cache backend %s does not support ReaderAt", c.Kind())
		}
		// Non-file backends pay a network round-trip per ReadAt (minio
		// Object.ReadAt issues a fresh Range GET), which turns a
		// sequential download into one request per ServeContent copy
		// buffer (32 KB) — see bufferedReadAt. Local files pread from
		// page cache and don't need it.
		if c.Kind() != "file" {
			ra = newBufferedReadAt(rs, info.Size)
		}
		out.parts = append(out.parts, readSeekCloserAtImpl{Reader: rs, Seeker: rs, Closer: rs, ReaderAt: ra})
		out.sizes = append(out.sizes, info.Size)
	}
	return out, nil
}

func (c *ConcatReadSeeker) Close() {
	for _, f := range c.parts {
		logx.CloseLogged(f, "cache reader")
	}
	c.parts = nil
}

func (c *ConcatReadSeeker) total() int64 {
	var t int64
	for _, s := range c.sizes {
		t += s
	}
	return t
}

func (c *ConcatReadSeeker) Read(p []byte) (int, error) {
	if c.pos >= c.total() {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	// Locate the part containing pos and read at the exact offset.
	// ReadAt keeps every part file positionless: the old per-file cursor
	// went stale after a backward seek (Seek repositioned only the target
	// part), and the next Read then continued a later part from mid-file
	// — bytes skipped, served with 200/206 (issue #41).
	var base int64
	for i, s := range c.sizes {
		if c.pos < base+s {
			n, err := c.parts[i].ReadAt(p, c.pos-base)
			c.pos += int64(n)
			if err != nil && err != io.EOF {
				return n, err
			}
			// ReadAt reports EOF whenever it hit this part's end, but
			// more parts may follow: EOF is only true at the very end.
			if n > 0 && c.pos < c.total() {
				err = nil
			}
			return n, err
		}
		base += s
	}
	return 0, io.EOF
}

func (c *ConcatReadSeeker) Seek(offset int64, whence int) (int64, error) {
	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = c.pos + offset
	case io.SeekEnd:
		target = c.total() + offset
	default:
		return 0, fmt.Errorf("invalid whence %d", whence)
	}
	if target < 0 {
		return 0, fmt.Errorf("negative seek offset %d", target)
	}
	c.pos = target
	return target, nil
}
