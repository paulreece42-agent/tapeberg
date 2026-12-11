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
package tape

import (
	"crypto/sha256"
	"encoding/hex"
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

	"github.com/paulreece42/tapeberg/internal/logx"
)

const Chunk = 256 * 1024

// ErrTapeFull marks a write that hit end-of-media.
var ErrTapeFull = errors.New("tape full (EOM)")

// ErrWriteProtected marks a tape whose physical write-protect tab is set.
var ErrWriteProtected = errors.New("tape is write-protected (WR_PROT)")

var (
	mtStatusOp   = func(dev string) (string, error) {
		out, err := exec.Command("mt", "-f", dev, "status").CombinedOutput()
		return string(out), err
	}
	quickEraseOp = func(dev string) error {
		if err := MtRetry(dev, 5, "rewind"); err != nil {
			return err
		}
		if err := Mt(dev, "erase", "0"); err != nil {
			return err
		}
		return MtRetry(dev, 5, "rewind")
	}
)

// Durs renders an operation duration for logs: sub-second ops as
// "0.2s", longer ones with minutes spelled out ("1m32.4s").
func Durs(d time.Duration) string {
	return d.Round(100 * time.Millisecond).String()
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func Mt(dev string, args ...string) error {
	full := append([]string{"-f", dev}, args...)
	out, err := exec.Command("mt", full...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("mt %s %s: %v: %s", dev, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// MtRetry retries a positioning op that can race a just-finished mount.
func MtRetry(dev string, tries int, args ...string) error {
	var err error
	for i := 0; i < tries; i++ {
		if err = Mt(dev, args...); err == nil {
			return nil
		}
		time.Sleep(time.Second)
	}
	return err
}

// FileNumber parses "File number=N" from `mt status`. The st driver
// numbers the file the head is positioned IN (0-based); -1 means before
// the first file (blank tape / BOT).
func FileNumber(dev string) (int64, error) {
	s, err := mtStatusOp(dev)
	if err != nil {
		return 0, fmt.Errorf("mt status: %v: %s", err, strings.TrimSpace(s))
	}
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

// IsWriteProtected probes `mt status` for the WR_PROT flag. If `mt status`
// fails (e.g., no medium or non-st test path), it returns (false, err)
// rather than guessing.
func IsWriteProtected(dev string) (bool, error) {
	s, err := mtStatusOp(dev)
	if err != nil {
		return false, fmt.Errorf("mt status: %w: %s", err, strings.TrimSpace(s))
	}
	for _, tok := range strings.Fields(s) {
		if strings.Trim(tok, ",()") == "WR_PROT" {
			return true, nil
		}
	}
	return false, nil
}

// CheckWritableTape checks `mt status` when available and returns
// ErrWriteProtected if the loaded tape has WR_PROT set. Errors from
// probing a non-st device are ignored so writes fall back to normal I/O.
func CheckWritableTape(dev, bc string) error {
	wp, err := IsWriteProtected(dev)
	if err == nil && wp {
		return fmt.Errorf("tape %s: %w — flip the write-protect tab off", bc, ErrWriteProtected)
	}
	return nil
}

// QuickErase rewinds and performs a short/quick erase (`mt erase 0`) on
// the loaded cartridge, returning ErrWriteProtected if WR_PROT is set.
func QuickErase(dev, bc string) error {
	if err := CheckWritableTape(dev, bc); err != nil {
		return err
	}
	start := time.Now()
	logx.Logf(slog.LevelInfo, "tape %s: quick-erasing on %s", bc, dev)
	if err := quickEraseOp(dev); err != nil {
		return fmt.Errorf("quick-erase %s: %w", bc, err)
	}
	logx.Logf(slog.LevelInfo, "tape %s: quick-erase complete in %s", bc, Durs(time.Since(start)))
	return nil
}

// WriteFile writes src to the tape at EOD and appends one filemark.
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
// go through WriteSession instead). A per-file call re-positions
// at EOD and re-opens the device, so bulk writers must not use it.
func WriteFile(dev, bc, src string) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	start := time.Now()
	logx.Logf(slog.LevelInfo, "tape %s: writing file at EOD", bc)
	cr := &countingReader{r: in}
	physical, err := writeFileStreamAt(dev, cr)
	if err != nil {
		return 0, err
	}
	logx.Logf(slog.LevelInfo, "tape %s: wrote physical file %d (%d bytes) in %s", bc, physical, cr.n, Durs(time.Since(start)))
	return physical, nil
}

// EODPosition positions the drive at end-of-data and returns the
// physical file number the head sits at (st numbers the file the head
// is IN, 0-based — the next write lands at fn+1). st reports -1 when
// no operation this open established the position (e.g. the drive was
// already at EOD after a previous write): force movement (rewind+eod)
// to re-establish, then re-probe — a wrong guess here poisons the
// catalog. Shared by the single-file write path and WriteSession.
func EODPosition(dev string) (int64, error) {
	if err := MtRetry(dev, 5, "eod"); err != nil {
		return 0, err
	}
	fn, err := FileNumber(dev)
	if err != nil {
		return 0, err
	}
	if fn < 0 {
		if err := MtRetry(dev, 5, "rewind"); err != nil {
			return 0, err
		}
		if err := MtRetry(dev, 5, "eod"); err != nil {
			return 0, err
		}
		if fn, err = FileNumber(dev); err != nil {
			return 0, err
		}
		if fn < 0 {
			return 0, fmt.Errorf("cannot determine tape position after rewind+eod (status reports file -1)")
		}
	}
	return fn, nil
}

func writeFileStreamAt(dev string, r io.Reader) (int64, error) {
	fn, err := EODPosition(dev)
	if err != nil {
		return 0, err
	}
	physical := fn + 1

	out, err := os.OpenFile(dev, os.O_WRONLY, 0)
	if err != nil {
		return 0, err
	}
	werr := CopyToTape(out, r)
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

func readCurrentFileTo(dev, bc string, target int64, w io.Writer) (string, int64, error) {
	f, err := os.Open(dev)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, Chunk)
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
	logx.Logf(slog.LevelInfo, "tape %s: read file %d: %d bytes in %s", bc, target, n, Durs(time.Since(start)))
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// positionAt positions the drive at physical file `target` (1-based,
// counting every file on the tape). `cur` is the file the drive is known
// to sit at the START of (0 = unknown); when cur+1 == target no
// positioning happens — sequential parts stream back-to-back with a
// single seek for the whole run instead of a rewind+space per file
// (which re-shoes the drive for minutes on big objects).
func positionAt(dev, bc string, target, cur int64) error {
	if cur > 0 && cur+1 == target {
		return nil
	}
	start := time.Now()
	suffix := ""
	if target > 1 {
		suffix = "+fsf"
	}
	logx.Logf(slog.LevelInfo, "tape %s: positioning to file %d (rewind%s)", bc, target, suffix)
	if err := MtRetry(dev, 5, "rewind"); err != nil {
		return err
	}
	if target > 1 {
		if err := MtRetry(dev, 5, "fsf", strconv.FormatInt(target-1, 10)); err != nil {
			return err
		}
	}
	logx.Logf(slog.LevelInfo, "tape %s: positioned at file %d in %s", bc, target, Durs(time.Since(start)))
	return nil
}

// ReadFileAt is like ReadFile, skipping the rewind+fsf when cur+1 == target.
func ReadFileAt(dev, bc string, target, cur int64, dst string) (string, int64, error) {
	if err := positionAt(dev, bc, target, cur); err != nil {
		return "", 0, err
	}
	sha, err := readCurrentFile(dev, bc, target, dst)
	if err != nil {
		return "", 0, err
	}
	return sha, target, nil
}

// ReadFileTo streams physical file target (1-based) to w, returning
// the sha256 hex digest and the new cur position.
func ReadFileTo(dev, bc string, target, cur int64, w io.Writer) (string, int64, error) {
	if err := positionAt(dev, bc, target, cur); err != nil {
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

// ReadFile positions the drive at archiveID (1-based) and streams it to dst.
func ReadFile(dev, bc string, archiveID int64, dst string) (string, error) {
	sha, _, err := ReadFileAt(dev, bc, archiveID, 0, dst)
	return sha, err
}

func CopyToTape(out io.Writer, in io.Reader) error {
	buf := make([]byte, Chunk)
	for {
		n, rerr := io.ReadFull(in, buf)
		if n > 0 {
			if _, err := out.Write(buf[:n]); err != nil {
				return err
			}
		}
		if rerr != nil {
			if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
				return nil
			}
			return rerr
		}
	}
}
