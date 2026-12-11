package cli

import (
	"bytes"
	"runtime/debug"
	"strings"
	"testing"
)

func TestVCSFromSettings(t *testing.T) {
	tests := []struct {
		name     string
		settings []debug.BuildSetting
		want     vcsInfo
	}{
		{
			name: "stamped clean",
			settings: []debug.BuildSetting{
				{Key: "vcs", Value: "git"},
				{Key: "vcs.revision", Value: "0cd91c1deadbeef"},
				{Key: "vcs.time", Value: "2026-12-10T13:27:50Z"},
				{Key: "vcs.modified", Value: "false"},
			},
			want: vcsInfo{rev: "0cd91c1deadbeef", when: "2026-12-10T13:27:50Z", dirty: false, stamped: true},
		},
		{
			name: "stamped dirty",
			settings: []debug.BuildSetting{
				{Key: "vcs.revision", Value: "d43f9a5"},
				{Key: "vcs.time", Value: "2026-12-10T13:27:50Z"},
				{Key: "vcs.modified", Value: "true"},
			},
			want: vcsInfo{rev: "d43f9a5", when: "2026-12-10T13:27:50Z", dirty: true, stamped: true},
		},
		{
			name:     "no stamp (built outside a repo)",
			settings: nil,
			want:     vcsInfo{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := vcsFromSettings(tt.settings)
			if got != tt.want {
				t.Fatalf("vcsFromSettings() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestFormatVersion(t *testing.T) {
	stamped := vcsInfo{rev: "0cd91c1deadbeef", when: "2026-12-10T13:27:50Z", stamped: true}
	dirty := vcsInfo{rev: "d43f9a539d14646cdc44951816c18cf3d907c8ab", when: "2026-12-10T13:27:50Z", dirty: true, stamped: true}
	unstamped := vcsInfo{}

	tests := []struct {
		name     string
		injected string
		v        vcsInfo
		want     string
	}{
		{
			name:     "injected tag wins over the stamp",
			injected: "2026.12.11-rc.1",
			v:        stamped,
			want:     "tapeberg 2026.12.11-rc.1 (commit 0cd91c1, clean)",
		},
		{
			name: "derived dev version from commit date",
			v:    stamped,
			want: "tapeberg 26.12.10-dev (commit 0cd91c1, clean)",
		},
		{
			name: "dirty flag on derived version",
			v:    dirty,
			want: "tapeberg 26.12.10-dev (commit d43f9a5, dirty)",
		},
		{
			name:     "injected version without a stamp",
			injected: "2026.12.11",
			v:        unstamped,
			want:     "tapeberg 2026.12.11",
		},
		{
			name: "no stamp and no injection",
			v:    unstamped,
			want: "tapeberg unknown",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FormatVersion(tt.injected, tt.v); got != tt.want {
				t.Fatalf("FormatVersion(%q, %+v) = %q, want %q", tt.injected, tt.v, got, tt.want)
			}
		})
	}
}

func TestPrintVersion(t *testing.T) {
	var buf bytes.Buffer
	if err := PrintVersion(&buf); err != nil {
		t.Fatalf("PrintVersion: %v", err)
	}
	out := buf.String()
	if !strings.HasPrefix(out, "tapeberg ") || !strings.HasSuffix(out, "\n") {
		t.Fatalf("unexpected version output: %q", out)
	}
}
