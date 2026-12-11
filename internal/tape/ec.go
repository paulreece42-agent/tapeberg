// Reed-Solomon erasure coding for RAIT: splits one object/part into k
// data + m parity shard files, and reconstructs missing data shards on
// restore. Streaming (klauspost/reedsolomon StreamEncoder) so memory is
// O(k+m), not O(file size) — a 5GB part encodes cleanly on a small host.

package tape

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/klauspost/reedsolomon"

	"github.com/paulreece42/tapeberg/internal/logx"
)

type ShardFile struct {
	Path   string
	Size   int64
	SHA256 string
}

// ECEncodeFile produces k data + m parity shard files from src, staged
// under outDir. Sizes are exact; the last data shard is zero-padded to
// the common shard size (Join trims by the known total size, so padding
// never leaks into restores).
func ECEncodeFile(src string, k, m int, outDir, tag string) ([]ShardFile, error) {
	enc, err := reedsolomon.NewStream(k, m)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(src)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}

	paths := make([]string, k+m)
	for i := range paths {
		paths[i] = filepath.Join(outDir, fmt.Sprintf("%s.s%02d", tag, i))
	}

	// 1. Split into k data shard files.
	dataW := make([]io.Writer, k)
	for i := 0; i < k; i++ {
		w, err := os.Create(paths[i])
		if err != nil {
			return nil, err
		}
		dataW[i] = w
		defer w.Close()
	}
	if err := enc.Split(f, dataW, st.Size()); err != nil {
		return nil, fmt.Errorf("ec split: %w", err)
	}
	for _, w := range dataW {
		if err := w.(*os.File).Close(); err != nil {
			return nil, err
		}
	}

	// 2. Parity from the data shards.
	dataR := make([]io.Reader, k)
	for i := 0; i < k; i++ {
		r, err := os.Open(paths[i])
		if err != nil {
			return nil, err
		}
		dataR[i] = r
		defer r.Close()
	}
	parityW := make([]io.Writer, m)
	for i := 0; i < m; i++ {
		w, err := os.Create(paths[k+i])
		if err != nil {
			return nil, err
		}
		parityW[i] = w
		defer w.Close()
	}
	if err := enc.Encode(dataR, parityW); err != nil {
		return nil, fmt.Errorf("ec encode: %w", err)
	}
	for _, r := range dataR {
		logx.CloseLogged(r.(*os.File), "EC data shard")
	}
	for _, w := range parityW {
		if err := w.(*os.File).Close(); err != nil {
			return nil, err
		}
	}

	out := make([]ShardFile, k+m)
	for i, p := range paths {
		fi, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		sha, err := SHA256File(p)
		if err != nil {
			return nil, err
		}
		out[i] = ShardFile{Path: p, Size: fi.Size(), SHA256: sha}
	}
	return out, nil
}

// ECDecodeFile rebuilds the original bytes of exact size n from shard
// files. shardPaths is the full k+m slice; an empty path marks a shard
// as lost. Missing DATA shards are reconstructed from the survivors
// (any k of k+m); more than m losses is an error. Returns the temp
// paths it created (caller removes them with the shard files).
func ECDecodeFile(shardPaths []string, k, m int, n int64, dst string) (temps []string, err error) {
	enc, err := reedsolomon.NewStream(k, m)
	if err != nil {
		return nil, err
	}
	if len(shardPaths) != k+m {
		return nil, fmt.Errorf("ec: expected %d shards, got %d", k+m, len(shardPaths))
	}

	valid := make([]io.Reader, k+m)
	losses := 0
	for i, p := range shardPaths {
		if p == "" {
			losses++
			continue
		}
		r, err := os.Open(p)
		if err != nil {
			return nil, err
		}
		valid[i] = r
	}
	if losses > m {
		return nil, fmt.Errorf("ec: %d shards lost, only %d survivable", losses, m)
	}

	// Reconstruct the missing data shards into temp files. Reconstruct
	// consumes the valid readers, so everything is reopened afterwards.
	needReconstruct := false
	for i := 0; i < k; i++ {
		if shardPaths[i] == "" {
			needReconstruct = true
		}
	}
	if needReconstruct {
		for i := 0; i < k; i++ {
			if shardPaths[i] != "" {
				continue
			}
			tmp := fmt.Sprintf("%s.rec%02d", dst, i)
			w, err := os.Create(tmp)
			if err != nil {
				return temps, err
			}
			fill := make([]io.Writer, k+m)
			fill[i] = w
			for j := range fill {
				if valid[j] == nil && j != i {
					fill[j] = io.Discard
				}
			}
			if err := enc.Reconstruct(valid, fill); err != nil {
				w.Close()
				return temps, fmt.Errorf("ec reconstruct shard %d: %w", i, err)
			}
			w.Close()
			temps = append(temps, tmp)
			shardPaths[i] = tmp
		}
		// Reopen every reader at position 0 (Reconstruct drained them).
		for i := range valid {
			if rc, ok := valid[i].(io.Closer); ok && valid[i] != nil {
				logx.CloseLogged(rc, "EC decoder input")
				valid[i] = nil
			}
			if shardPaths[i] == "" {
				continue
			}
			r, err := os.Open(shardPaths[i])
			if err != nil {
				return temps, err
			}
			valid[i] = r
		}
	}
	defer func() {
		for _, r := range valid {
			if rc, ok := r.(io.Closer); ok {
				logx.CloseLogged(rc, "EC decoder input")
			}
		}
	}()

	out, err := os.Create(dst)
	if err != nil {
		return temps, err
	}
	defer func() { logx.CloseLogged(out, "EC decode output") }()
	if err := enc.Join(out, valid[:k], n); err != nil {
		return temps, fmt.Errorf("ec join: %w", err)
	}
	return temps, nil
}

func SHA256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
