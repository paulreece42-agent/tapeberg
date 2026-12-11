// Tape device I/O for Tapeberg.
//
// Rig-verified constraints (see docs/dev-rig.md):
//   - single write() calls larger than ~512KiB fail with EBUSY against the
//     emulated drive, so all data moves in <=256KiB chunks;
//   - the st driver enforces single-open, so control operations (mt) run
//     only while no data fd is open;
//   - a just-loaded drive can briefly refuse work, so positioning retries.
//
// Every data-moving primitive takes the tape's barcode and logs at INFO
// before and after the physical work (issue #125): tape operations take
// real-world minutes, and the operator is left guessing what the drive
// is doing unless the log says so.
package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"crypto/sha256"
	"encoding/hex"
)

const tapeChunk = 256 * 1024

// ErrTapeFull marks a write that hit end-of-media.
var ErrTapeFull = errors.New("tape full (EOM)")

// tapeDurs renders an operation duration for logs: sub-second ops as
// "0.2s", longer ones with minutes spelled out ("1m32.4s").
func tapeDurs(d time.Duration) string {
	return d.Round(100 * time.Millisecond).String()
}

// countingReader counts bytes as they stream through, so the write
// primitives can report how much hit the media.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func mt(dev string, args ...string) error {
	full := append([]string{"-f", dev}, args...)
	out, err := exec.Command("mt", full...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("mt %s %s: %v: %s", dev, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// mtRetry retries a positioning op that can race a just-finished mount.
func mtRetry(dev string, tries int, args ...string) error {
	var err error
	for i := 0; i < tries; i++ {
		if err = mt(dev, args...); err == nil {
			return nil
		}
		time.Sleep(time.Second)
	}
	return err
}

// tapeFileNumber parses "File number=N" from `mt status`. The st driver
// numbers the file the head is positioned IN (0-based); -1 means before
// the first file (blank tape / BOT).
func tapeFileNumber(dev string) (int64, error) {
	out, err := exec.Command("mt", "-f", dev, "status").CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("mt status: %v: %s", err, strings.TrimSpace(string(out)))
	}
	s := string(out)
	i := strings.Index(s, "File number=")
	if i < 0 {
		return 0, fmt.Errorf("mt status: no File number in %q", strings.TrimSpace(s))
	}
	rest := s[i+len("File number="):]
	if j := strings.IndexAny(rest, ",\n"); j >= 0 {
		rest = rest[:j]
	}
	n, err := strconv.ParseInt(strings.TrimSpace(rest), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("mt status: bad File number %q", rest)
	}
	return n, nil
}

// writeTapeFile writes src to the tape at EOD and appends one filemark.
// It returns the 1-based PHYSICAL file position the data landed in (as
// reported by the drive) — the catalog must record this, not assume it
// equals our archive_id, because real media can carry foreign files
// (e.g. a leading empty file at BOT) that shift every position.
// On EOM it returns ErrTapeFull and leaves the catalog untouched; any
// partially written data has no filemark and is overwritten by the next
// write (the tape is marked full by the caller).
//
// This is the single-file write primitive, used only by the EC shard
// path (one shard per drive, written in parallel — the batched paths
// go through tapeWriteSession instead). A per-file call re-positions
// at EOD and re-opens the device, so bulk writers must not use it.
func writeTapeFile(dev, bc, src string) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	start := time.Now()
	logf(slog.LevelInfo, "tape %s: writing file at EOD", bc)
	cr := &countingReader{r: in}
	physical, err := writeTapeFileStreamAt(dev, cr)
	if err != nil {
		return 0, err
	}
	logf(slog.LevelInfo, "tape %s: wrote physical file %d (%d bytes) in %s", bc, physical, cr.n, tapeDurs(time.Since(start)))
	return physical, nil
}

// tapeEODPosition positions the drive at end-of-data and returns the
// physical file number the head sits at (st numbers the file the head
// is IN, 0-based — the next write lands at fn+1). st reports -1 when
// no operation this open established the position (e.g. the drive was
// already at EOD after a previous write): force movement (rewind+eod)
// to re-establish, then re-probe — a wrong guess here poisons the
// catalog. Shared by the single-file write path and tapeWriteSession.
func tapeEODPosition(dev string) (int64, error) {
	if err := mtRetry(dev, 5, "eod"); err != nil {
		return 0, err
	}
	fn, err := tapeFileNumber(dev)
	if err != nil {
		return 0, err
	}
	if fn < 0 {
		if err := mtRetry(dev, 5, "rewind"); err != nil {
			return 0, err
		}
		if err := mtRetry(dev, 5, "eod"); err != nil {
			return 0, err
		}
		if fn, err = tapeFileNumber(dev); err != nil {
			return 0, err
		}
		if fn < 0 {
			return 0, fmt.Errorf("cannot determine tape position after rewind+eod (status reports file -1)")
		}
	}
	return fn, nil
}

// writeTapeFileStreamAt is the unlogged core of writeTapeFile.
func writeTapeFileStreamAt(dev string, r io.Reader) (int64, error) {
	fn, err := tapeEODPosition(dev)
	if err != nil {
		return 0, err
	}
	physical := fn + 1

	out, err := os.OpenFile(dev, os.O_WRONLY, 0)
	if err != nil {
		return 0, err
	}
	werr := copyToTape(out, r)
	if cerr := out.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		if errors.Is(werr, syscall.ENOSPC) {
			return 0, ErrTapeFull
		}
		return 0, werr
	}
	// No explicit filemark: the st driver appends one on the final
	// write-mode close (verified against the rig — an explicit `mt weof`
	// on top of it produces double filemarks, and seeks into the empty
	// inter-filemark gap read zero bytes).
	return physical, nil
}

// readCurrentFile streams the file at the current drive position to
// dst until its filemark, returning the sha256 hex digest.
func readCurrentFile(dev, bc string, target int64, dst string) (string, error) {
	f, err := os.Create(dst)
	if err != nil {
		return "", err
	}
	sha, _, rerr := readCurrentFileTo(dev, bc, target, f)
	if cerr := f.Close(); rerr == nil {
		rerr = cerr
	}
	if rerr != nil {
		return "", rerr
	}
	return sha, nil
}

// readCurrentFileTo streams the file at the current drive position to w
// until its filemark, returning the sha256 hex digest and the byte
// count. Reading stops at the filemark; a short read (drive at EOM)
// yields the bytes read and no error — callers must check n.
func readCurrentFileTo(dev, bc string, target int64, w io.Writer) (string, int64, error) {
	f, err := os.Open(dev)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, tapeChunk)
	var n int64
	var rerr error
	start := time.Now()
read:
	for {
		got, e := f.Read(buf)
		if got > 0 {
			if _, werr := w.Write(buf[:got]); werr != nil {
				rerr = werr
				break read
			}
			n += int64(got)
			h.Write(buf[:got])
		}
		if e != nil {
			if e != io.EOF {
				rerr = e
			}
			break read
		}
	}
	if rerr != nil {
		return "", n, rerr
	}
	logf(slog.LevelInfo, "tape %s: read file %d: %d bytes in %s", bc, target, n, tapeDurs(time.Since(start)))
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// positionTapeAt positions the drive at physical file `target` (1-based,
// counting every file on the tape). `cur` is the file the drive is known
// to sit at the START of (0 = unknown); when cur+1 == target no
// positioning happens — sequential parts stream back-to-back with a
// single seek for the whole run instead of a rewind+space per file
// (which re-shoes the drive for minutes on big objects).
func positionTapeAt(dev, bc string, target, cur int64) error {
	if cur > 0 && cur+1 == target {
		return nil
	}
	start := time.Now()
	logf(slog.LevelInfo, "tape %s: positioning to file %d (rewind%s)", bc, target, func() string {
		if target > 1 {
			return "+fsf"
		}
		return ""
	}())
	if err := mtRetry(dev, 5, "rewind"); err != nil {
		return err
	}
	if target > 1 {
		if err := mt(dev, "fsf", strconv.FormatInt(target-1, 10)); err != nil {
			return err
		}
	}
	logf(slog.LevelInfo, "tape %s: positioned at file %d in %s", bc, target, tapeDurs(time.Since(start)))
	return nil
}

// readTapeFileAt positions the drive at physical file `target` (1-based,
// counting every file on the tape) and streams it to dst. See
// positionTapeAt for the positioning rules. Returns the new cur (==
// target) on success.
func readTapeFileAt(dev, bc string, target, cur int64, dst string) (string, int64, error) {
	if err := positionTapeAt(dev, bc, target, cur); err != nil {
		return "", 0, err
	}
	sha, err := readCurrentFile(dev, bc, target, dst)
	if err != nil {
		return "", 0, err
	}
	return sha, target, nil
}

// readTapeFileTo is readTapeFileAt streaming to an arbitrary writer —
// the repack drain feeds tape bytes straight into the staging buffer
// without a full-size temp copy. Returns the file's sha256 hex digest
// and the new drive position (== target) on success.
func readTapeFileTo(dev, bc string, target, cur int64, w io.Writer) (string, int64, error) {
	if err := positionTapeAt(dev, bc, target, cur); err != nil {
		return "", 0, err
	}
	sha, n, err := readCurrentFileTo(dev, bc, target, w)
	if err != nil {
		return "", 0, err
	}
	if n == 0 {
		return "", 0, fmt.Errorf("file %d read zero bytes (bad position?)", target)
	}
	return sha, target, nil
}

// readTapeFile positions the drive at file archiveID (1-based, counting
// files from the beginning of the tape), streams it to dst, and returns
// the file's sha256 hex digest. Reading stops at the filemark.
func readTapeFile(dev, bc string, archiveID int64, dst string) (string, error) {
	sha, _, err := readTapeFileAt(dev, bc, archiveID, 0, dst)
	return sha, err
}
