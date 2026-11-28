package lark_test

import (
	"regexp"
	"testing"

	"github.com/open-bazaar/test-bazaar-plugin/fixtures"
	"github.com/open-bazaar/test-bazaar-plugin/pkg/bcnacceptance"
)

var ansiRe = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)

type auditEvent = bcnacceptance.AuditEvent
type reviewConversation = bcnacceptance.ReviewConversation
type runningBCN = bcnacceptance.RunningBCN
type receiptOverrides = bcnacceptance.ReceiptOverrides

func cleanEnv(extra map[string]string) []string {
	return bcnacceptance.CleanEnv(extra)
}

func resolveBCNBin(t *testing.T) string {
	t.Helper()
	p, err := bcnacceptance.ResolveBCNBin("")
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func packagePluginDir(t *testing.T, rootDir, outZip string) []string {
	t.Helper()
	files, err := bcnacceptance.PackagePluginDir(rootDir, outZip)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func packageFixtureHarness(t *testing.T, outZip string) {
	t.Helper()
	if _, err := bcnacceptance.PackageEmbedFS(fixtures.FS, "harness", outZip); err != nil {
		t.Fatal(err)
	}
}

func runBCN(t *testing.T, bcnBin, homeDir string, extraEnv map[string]string, args ...string) string {
	t.Helper()
	out, err := bcnacceptance.RunBCN(bcnBin, homeDir, extraEnv, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func installPluginZip(t *testing.T, bcnBin, homeDir, zipPath string) {
	t.Helper()
	if _, err := bcnacceptance.InstallPluginZip(bcnBin, homeDir, zipPath); err != nil {
		t.Fatal(err)
	}
}

func patchReceiptOverrides(t *testing.T, homeDir, pluginID string, ov receiptOverrides) {
	t.Helper()
	if err := bcnacceptance.PatchReceiptOverrides(homeDir, pluginID, ov); err != nil {
		t.Fatal(err)
	}
}

func startBCNNode(t *testing.T, bcnBin, homeDir string, extraEnv map[string]string, logPath string) *runningBCN {
	t.Helper()
	n, err := bcnacceptance.StartBCNNode(bcnBin, homeDir, extraEnv, logPath)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func artifactDir(t *testing.T, subdir string) string {
	t.Helper()
	dir, err := bcnacceptance.ArtifactDir("", subdir)
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func copyFixtureAttachment(t *testing.T, homeDir, agentID string) []byte {
	t.Helper()
	raw, err := bcnacceptance.CopyFixtureAttachment(fixtures.FS, homeDir, agentID)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func writeLarkConfig(t *testing.T, homeDir, agentID, appID, appSecret, appSecretEnv, domain string) {
	t.Helper()
	opts := map[string]any{"appId": appID}
	if appSecret != "" {
		opts["appSecret"] = appSecret
	}
	if appSecretEnv != "" {
		opts["appSecretEnv"] = appSecretEnv
	}
	if domain != "" {
		opts["domain"] = domain
	}
	if err := bcnacceptance.WriteChannelNodeConfig(homeDir, agentID, "Lark Test", "channel-lark", opts); err != nil {
		t.Fatal(err)
	}
}
