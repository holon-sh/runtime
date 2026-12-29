package host

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestGoCacheSeed(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	put := func(files map[string]string) {
		t.Helper()
		for path, content := range files {
			if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o755), os.WriteFile(path, []byte(content), 0o644)); err != nil {
				t.Fatal(err)
			}
		}
	}
	depMod, depGo := "module example.test/dep\ngo 1.27.0\n", "package dep\nfunc Value() string { return \"seed\" }\n"
	dirHash := func(entries ...string) string {
		var buf []byte
		for i := 0; i < len(entries); i += 2 {
			sum := sha256.Sum256([]byte(entries[i+1]))
			buf = fmt.Appendf(buf, "%x  %s\n", sum, entries[i])
		}
		sum := sha256.Sum256(buf)
		return "h1:" + base64.StdEncoding.EncodeToString(sum[:])
	}
	zipHash := dirHash("example.test/dep@v1.0.0/dep.go", depGo, "example.test/dep@v1.0.0/go.mod", depMod)
	modHash := dirHash("go.mod", depMod)

	seedRoot, appDir := t.TempDir(), t.TempDir()
	seedMod, seedBuild := filepath.Join(seedRoot, "mod"), filepath.Join(seedRoot, "build")
	put(map[string]string{
		filepath.Join(seedMod, "example.test/dep@v1.0.0/go.mod"):                    depMod,
		filepath.Join(seedMod, "example.test/dep@v1.0.0/dep.go"):                    depGo,
		filepath.Join(seedMod, "cache/download/example.test/dep/@v/v1.0.0.info"):    `{"Version":"v1.0.0"}`,
		filepath.Join(seedMod, "cache/download/example.test/dep/@v/v1.0.0.mod"):     depMod,
		filepath.Join(seedMod, "cache/download/example.test/dep/@v/v1.0.0.ziphash"): zipHash + "\n",
		filepath.Join(appDir, "go.mod"):                                             "module example.test/app\ngo 1.27.0\nrequire example.test/dep v1.0.0\n",
		filepath.Join(appDir, "go.sum"):                                             fmt.Sprintf("example.test/dep v1.0.0 %s\nexample.test/dep v1.0.0/go.mod %s\n", zipHash, modHash),
		filepath.Join(appDir, "app.go"):                                             "package app\nimport \"example.test/dep\"\nfunc Greet() string { return dep.Value() + \"-1\" }\n",
	})
	runGo := func(extraEnv []string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), goBin, args...)
		cmd.Dir = appDir
		cmd.Env = append(append(os.Environ(), "CGO_ENABLED=0", "GOPROXY=off", "GOSUMDB=off", "GOCACHEPROG="), extraEnv...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	runGo([]string{"GOMODCACHE=" + seedMod, "GOCACHE=" + seedBuild}, "build", "-buildvcs=false", "-trimpath", "example.test/dep")
	_ = errors.Join(os.Remove(filepath.Join(seedBuild, "trim.txt")), os.Remove(filepath.Join(seedBuild, "README")))
	var dirs []string
	if err := filepath.WalkDir(seedRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			dirs = append(dirs, path)
			return err
		}
		return errors.Join(os.Chtimes(path, time.Unix(0, 0), time.Unix(0, 0)), os.Chmod(path, 0o444))
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, dir := range dirs {
			_ = os.Chmod(dir, 0o755)
		}
	})
	for _, dir := range slices.Backward(dirs) {
		if err := errors.Join(os.Chtimes(dir, time.Unix(0, 0), time.Unix(0, 0)), os.Chmod(dir, 0o555)); err != nil {
			t.Fatal(err)
		}
	}

	t.Setenv("GOMODCACHE", filepath.Join(t.TempDir(), "gomodcache"))
	t.Setenv("GOCACHE", filepath.Join(t.TempDir(), "gocache"))
	t.Setenv(goSeedEnv, filepath.Join(t.TempDir(), "missing"))
	run(t, repository(t, map[string][]byte{})("session"))

	t.Setenv(goSeedEnv, seedRoot)
	run(t, repository(t, map[string][]byte{})("session"))
	runGo(nil, "mod", "verify")
	if out := runGo(nil, "build", "-v", "-buildvcs=false", "-trimpath", "."); strings.Contains(out, "example.test/dep") || !strings.Contains(out, "example.test/app") {
		t.Fatalf("cold build = %q; want example.test/app only", out)
	}
	put(map[string]string{filepath.Join(appDir, "app.go"): "package app\nimport \"example.test/dep\"\nfunc Greet() string { return dep.Value() + \"-2\" }\n"})
	if out := runGo(nil, "build", "-v", "-buildvcs=false", "-trimpath", "."); strings.Contains(out, "example.test/dep") || !strings.Contains(out, "example.test/app") {
		t.Fatalf("edit rebuild = %q; want example.test/app only", out)
	}
	runGo([]string{"GODEBUG=gocacheverify=1"}, "build", "-v", "-buildvcs=false", "-trimpath", "-a", "example.test/dep")
}
