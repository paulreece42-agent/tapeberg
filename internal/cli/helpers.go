package cli

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/tape"
)

func withDB(cfg config.Config, fn func(*sql.DB) error) error {
	db, err := catalog.Open(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	return fn(db)
}

func FlagValue(args []string, name string) (string, bool) {
	for i, a := range args {
		if a == name && i+1 < len(args) {
			return args[i+1], true
		}
		if strings.HasPrefix(a, name+"=") {
			return strings.TrimPrefix(a, name+"="), true
		}
	}
	return "", false
}

func HasFlag(args []string, name string) bool {
	for _, a := range args {
		if a == name || strings.HasPrefix(a, name+"=") {
			return true
		}
	}
	return false
}

// PositionalArgs returns args with "--flag value" / "--flag=value" pairs
// removed. Every CLI flag takes a value.
func PositionalArgs(args []string) []string {
	var out []string
	for i := 0; i < len(args); i++ {
		if strings.HasPrefix(args[i], "--") {
			if !strings.Contains(args[i], "=") {
				i++
			}
			continue
		}
		out = append(out, args[i])
	}
	return out
}

func BucketFlag(args []string) (bucket string, explicit bool) {
	if b, ok := FlagValue(args, "--bucket"); ok && b != "" {
		return b, true
	}
	return catalog.CLIBucket, false
}

func restoreArgs(bucket, key string) string {
	if bucket == catalog.CLIBucket {
		return key
	}
	return key + " --bucket " + bucket
}

func parseCapacity(s string) (int64, error) {
	units := []struct {
		suffix string
		mult   int64
	}{
		{"kib", 1 << 10}, {"mib", 1 << 20}, {"gib", 1 << 30}, {"tib", 1 << 40},
		{"kb", 1e3}, {"mb", 1e6}, {"gb", 1e9}, {"tb", 1e12},
	}
	s = strings.TrimSpace(s)
	lower := strings.ToLower(s)
	for _, u := range units {
		if strings.HasSuffix(lower, u.suffix) {
			num := strings.TrimSpace(s[:len(s)-len(u.suffix)])
			f, err := strconv.ParseFloat(num, 64)
			if err != nil {
				return 0, fmt.Errorf("capacity %q: bad number %q", s, num)
			}
			return int64(f * float64(u.mult)), nil
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("capacity %q: expected a byte count or size like 1500GB", s)
	}
	return n, nil
}

func RunAck(what string) error {
	dir := config.EnvDefault("TAPEBERG_ACK_DIR", "/run/tapeberg")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, tape.AckFile), []byte(what), 0o644); err != nil {
		return err
	}
	fmt.Printf("acknowledged %q — the waiting worker will continue\n", what)
	return nil
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
