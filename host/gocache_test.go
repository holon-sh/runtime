package host

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestGoCacheSeed(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	seedRoot := t.TempDir()
	depMod := "module example.test/dep\ngo 1.27.0\n"
	zipHash := "h1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	modSum := sha256.Sum256([]byte(depMod))
	modDirSum := sha256.Sum256(fmt.Appendf(nil, "%x  go.mod\n", modSum))
	modHash := "h1:" + base64.StdEncoding.EncodeToString(modDirSum[:])

	seedMod := filepath.Join(seedRoot, "mod")
	seedBuild := filepath.Join(seedRoot, "build")
	writeTestFiles(t, map[string]string{
		filepath.Join(seedMod, "example.test/dep@v1.0.0/go.mod"):                    depMod,
		filepath.Join(seedMod, "example.test/dep@v1.0.0/dep.go"):                    "package dep\nfunc Value() string { return \"seed\" }\n",
		filepath.Join(seedMod, "cache/download/example.test/dep/@v/v1.0.0.info"):    `{"Version":"v1.0.0"}`,
		filepath.Join(seedMod, "cache/download/example.test/dep/@v/v1.0.0.mod"):     depMod,
		filepath.Join(seedMod, "cache/download/example.test/dep/@v/v1.0.0.ziphash"): zipHash + "\n",
	})

	appDir := t.TempDir()
	writeTestFiles(t, map[string]string{
		filepath.Join(appDir, "go.mod"): "module example.test/app\ngo 1.27.0\nrequire example.test/dep v1.0.0\n",
		filepath.Join(appDir, "go.sum"): fmt.Sprintf("example.test/dep v1.0.0 %s\nexample.test/dep v1.0.0/go.mod %s\n", zipHash, modHash),
		filepath.Join(appDir, "app.go"): "package app\nimport \"example.test/dep\"\nfunc Greet() string { return dep.Value() + \"-1\" }\n",
	})

	if err := os.MkdirAll(seedBuild, 0o755); err != nil {
		t.Fatal(err)
	}
	warm := exec.CommandContext(t.Context(), goBin, "build", "-buildvcs=false", "-trimpath", "example.test/dep")
	warm.Dir = appDir
	warm.Env = append(os.Environ(), "CGO_ENABLED=0", "GOPROXY=off", "GOSUMDB=off", "GOMODCACHE="+seedMod, "GOCACHE="+seedBuild, "GOCACHEPROG=")
	if out, err := warm.CombinedOutput(); err != nil {
		t.Fatalf("warm seed cache: %v\n%s", err, out)
	}
	_ = os.Remove(filepath.Join(seedBuild, "trim.txt"))
	_ = os.Remove(filepath.Join(seedBuild, "README"))
	freezeTree(t, seedRoot)

	modCache := filepath.Join(t.TempDir(), "gomodcache")
	buildCache := filepath.Join(t.TempDir(), "gocache")
	t.Setenv(goSeedEnv, seedRoot)
	t.Setenv("GOMODCACHE", modCache)
	t.Setenv("GOCACHE", buildCache)
	t.Setenv("GOCACHEPROG", "")
	run(t, repository(t, map[string][]byte{})("session"))

	runBuild := func(extraEnv []string, extraArgs ...string) string {
		t.Helper()
		args := append([]string{"build", "-v", "-buildvcs=false", "-trimpath"}, extraArgs...)
		cmd := exec.CommandContext(t.Context(), goBin, args...)
		cmd.Dir = appDir
		cmd.Env = append(append(os.Environ(), "CGO_ENABLED=0", "GOPROXY=off", "GOSUMDB=off"), extraEnv...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go %v: %v\n%s", args, err, out)
		}
		return string(out)
	}

	if out := runBuild(nil, "."); strings.Contains(out, "example.test/dep") || !strings.Contains(out, "example.test/app") {
		t.Fatalf("cold build output = %q; want example.test/app only", out)
	}

	if out := runBuild(nil, "."); strings.TrimSpace(out) != "" {
		t.Fatalf("unchanged rebuild compiled packages:\n%s", out)
	}

	writeTestFiles(t, map[string]string{
		filepath.Join(appDir, "app.go"): "package app\nimport \"example.test/dep\"\nfunc Greet() string { return dep.Value() + \"-2\" }\n",
	})
	if out := runBuild(nil, "."); strings.Contains(out, "example.test/dep") || !strings.Contains(out, "example.test/app") {
		t.Fatalf("edit rebuild output = %q; want example.test/app only", out)
	}

	runBuild(nil, "-a", "example.test/dep")
	runBuild([]string{"GODEBUG=gocacheverify=1"}, "example.test/dep")
}

func writeTestFiles(t *testing.T, files map[string]string) {
	t.Helper()
	for path, content := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func freezeTree(t *testing.T, root string) {
	t.Helper()
	epoch := time.Unix(0, 0)
	var dirs []string
	if err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, path)
			return nil
		}
		_ = os.Chtimes(path, epoch, epoch)
		return os.Chmod(path, 0o444)
	}); err != nil {
		t.Fatal(err)
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		_ = os.Chtimes(dirs[i], epoch, epoch)
		if err := os.Chmod(dirs[i], 0o555); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for _, dir := range dirs {
			_ = os.Chmod(dir, 0o755)
		}
	})
}
