package lark_test

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestOfflinePackageAndInspect(t *testing.T) {
	bcnBin := resolveBCNBin(t)
	tmp := t.TempDir()
	zipPath := filepath.Join(tmp, "plugin.zip")
	entries := packagePluginDir(t, "..", zipPath)

	for _, name := range []string{"plugin.toml", "index.lua", "content.lua", "frame.lua", "outbound.lua", "LICENSE"} {
		if !slices.Contains(entries, name) {
			t.Fatalf("packaged plugin.zip missing %q; entries=%v", name, entries)
		}
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry, "tests/") || strings.HasPrefix(entry, ".github/") {
			t.Fatalf("packaged plugin.zip leaked excluded file %q", entry)
		}
	}

	homeDir := filepath.Join(tmp, "home")
	installPluginZip(t, bcnBin, homeDir, zipPath)
	out := runBCN(t, bcnBin, homeDir, nil, "plugin", "list")
	if !strings.Contains(out, "channel-lark") || !strings.Contains(out, "enabled") {
		t.Fatalf("unexpected bcn plugin list output:\n%s", out)
	}
}
