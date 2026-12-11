package cli

import (
	"fmt"
	"io"
	"runtime/debug"
	"time"
)

// Version is the release version, optionally injected at build time:
//
//	go build -ldflags "-X github.com/paulreece42/tapeberg/internal/cli.Version=$(git describe --tags --always --dirty)"
//
// Tagged builds print their SemVer/CalVer tag (e.g. 2026.12.11-rc.1).
// When unset, the version is derived from the VCS stamp that plain
// `go build` embeds automatically (a YY.MM.DD date plus -dev suffix).
var Version string

// vcsInfo is the subset of the Go VCS build stamp the version command
// reports. stamped is true only when the binary was built from a VCS
// working tree (vcs.revision present).
type vcsInfo struct {
	rev     string
	when    string // RFC3339, from vcs.time
	dirty   bool
	stamped bool
}

// vcsFromSettings extracts vcsInfo from debug.BuildInfo settings.
func vcsFromSettings(settings []debug.BuildSetting) vcsInfo {
	var v vcsInfo
	for _, s := range settings {
		switch s.Key {
		case "vcs.revision":
			v.rev = s.Value
			v.stamped = true
		case "vcs.time":
			v.when = s.Value
		case "vcs.modified":
			v.dirty = s.Value == "true"
		}
	}
	return v
}

// versionCore returns the bare version token: the injected release
// version when set, otherwise a date-derived dev version from the VCS
// stamp (commit date as YY.MM.DD-dev), otherwise "unknown".
func versionCore(ver string, v vcsInfo) string {
	if ver != "" {
		return ver
	}
	if !v.stamped {
		return "unknown"
	}
	if t, err := time.Parse(time.RFC3339, v.when); err == nil {
		return t.Format("06.01.02") + "-dev"
	}
	return "dev"
}

// shortRev abbreviates a stamped revision to the conventional 7 chars.
func shortRev(rev string) string {
	if len(rev) > 7 {
		return rev[:7]
	}
	return rev
}

// FormatVersion renders the `tapeberg version` line, e.g.
//
//	tapeberg 2026.12.11-rc.1 (commit 0cd91c1, clean)
//	tapeberg 26.12.10-dev (commit d43f9a5, dirty)
func FormatVersion(ver string, v vcsInfo) string {
	line := "tapeberg " + versionCore(ver, v)
	if v.stamped {
		state := "clean"
		if v.dirty {
			state = "dirty"
		}
		line += fmt.Sprintf(" (commit %s, %s)", shortRev(v.rev), state)
	}
	return line
}

// PrintVersion writes the version line to w. It never touches the
// catalog or a drive, so `tapeberg version` works on any host.
func PrintVersion(w io.Writer) error {
	var v vcsInfo
	if info, ok := debug.ReadBuildInfo(); ok {
		v = vcsFromSettings(info.Settings)
	}
	_, err := fmt.Fprintln(w, FormatVersion(Version, v))
	return err
}
