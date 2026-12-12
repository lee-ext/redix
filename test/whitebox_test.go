package test

import (
	"embed"
	"encoding/json/v2"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

//go:embed redix/*_test.go
var _WhiteboxSources embed.FS

var _WhiteboxFlags []string
var _WhiteboxBench = flag.String("whitebox.bench", "", "run matching white-box benchmarks")

// Compile the white-box tests alongside the production package to access its private code.
func TestWhitebox(t *testing.T) {
	testDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Dir(testDir)
	const pkg = "redix"
	entries, err := _WhiteboxSources.ReadDir(pkg)
	if err != nil {
		t.Fatal(err)
	}
	files := make(map[string]string, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		files[filepath.Join(root, name)] = filepath.Join(testDir, pkg, name)
	}
	overlay, err := json.Marshal(map[string]map[string]string{"Replace": files})
	if err != nil {
		t.Fatal(err)
	}
	filename := filepath.Join(t.TempDir(), "overlay.json")
	if err := os.WriteFile(filename, overlay, 0o600); err != nil {
		t.Fatal(err)
	}

	args := append([]string{"test", "-overlay", filename, "-tags=redix_whitebox", "-count=1"}, _WhiteboxFlags...)
	if *_WhiteboxBench != "" {
		args = append(args, "-run=^$", "-bench="+*_WhiteboxBench)
	}
	if testing.Verbose() {
		args = append(args, "-v")
	}
	args = append(args, ".")
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Dir = root
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("white-box go test: %v\n%s", err, output)
	}
	t.Logf("%s", output)
}
