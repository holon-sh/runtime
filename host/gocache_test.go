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
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func TestGoCacheSeed(t *testing.T) {
	depMod, depData := "module example.test/dep\ngo 1.27.0\n", "seed"
	depGo := "package dep\nimport _ \"embed\"\n//go:embed data.txt\nvar value string\nfunc Value() string { return value }\n"
	h1 := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return "h1:" + base64.StdEncoding.EncodeToString(sum[:])
	}
	zipHash := h1(fmt.Sprintf("%x  example.test/dep@v1.0.0/data.txt\n%x  example.test/dep@v1.0.0/dep.go\n%x  example.test/dep@v1.0.0/go.mod\n", sha256.Sum256([]byte(depData)), sha256.Sum256([]byte(depGo)), sha256.Sum256([]byte(depMod))))
	modHash := h1(fmt.Sprintf("%x  go.mod\n", sha256.Sum256([]byte(depMod))))
	seedRoot, appDir := t.TempDir(), t.TempDir()
	seedMod, seedBuild := filepath.Join(seedRoot, "mod"), filepath.Join(seedRoot, "build")
	if err := errors.Join(
		os.CopyFS(seedMod, fstest.MapFS{
			"example.test/dep@v1.0.0/data.txt":                  {Data: []byte(depData)},
			"example.test/dep@v1.0.0/go.mod":                    {Data: []byte(depMod)},
			"example.test/dep@v1.0.0/dep.go":                    {Data: []byte(depGo)},
			"cache/download/example.test/dep/@v/v1.0.0.info":    {Data: []byte(`{"Version":"v1.0.0"}`)},
			"cache/download/example.test/dep/@v/v1.0.0.mod":     {Data: []byte(depMod)},
			"cache/download/example.test/dep/@v/v1.0.0.ziphash": {Data: []byte(zipHash + "\n")},
		}),
		os.CopyFS(appDir, fstest.MapFS{
			"go.mod": {Data: []byte("module example.test/app\ngo 1.27.0\nrequire example.test/dep v1.0.0\n")},
			"go.sum": {Data: []byte(fmt.Sprintf("example.test/dep v1.0.0 %s\nexample.test/dep v1.0.0/go.mod %s\n", zipHash, modHash))},
		}),
	); err != nil {
		t.Fatal(err)
	}
	runGo := func(env []string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "go", args...)
		cmd.Dir, cmd.Env = appDir, append(append(os.Environ(), env...), "CGO_ENABLED=0", "GOPROXY=off", "GOSUMDB=off", "GOCACHEPROG=")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	runGo([]string{"GOMODCACHE=" + seedMod, "GOCACHE=" + seedBuild}, "build", "-buildvcs=false", "-trimpath", "example.test/dep")
	_ = errors.Join(os.Remove(filepath.Join(seedBuild, "trim.txt")), os.Remove(filepath.Join(seedBuild, "README")))
	if err := filepath.WalkDir(seedRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		return errors.Join(os.Chtimes(path, time.Unix(0, 0), time.Unix(0, 0)), os.Chmod(path, 0o444))
	}); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOCACHE", filepath.Join(t.TempDir(), "unused"))
	var childEnv []string
	for _, seed := range []string{"relative/seed", filepath.Join(t.TempDir(), "missing"), seedRoot} {
		t.Setenv(goSeedEnv, seed)
		sup, err := NewSupervisor(t.Context(), Config{RootDir: root})
		if err != nil {
			t.Fatal(err)
		}
		childEnv = sup.baseEnv()
		sup.Close()
	}
	runGo(childEnv, "mod", "verify")
	for _, tag := range []string{"-1", "-2"} {
		if err := os.WriteFile(filepath.Join(appDir, "app.go"), fmt.Appendf(nil, "package app\nimport \"example.test/dep\"\nfunc Greet() string { return dep.Value() + %q }\n", tag), 0o644); err != nil {
			t.Fatal(err)
		}
		if out := runGo(childEnv, "build", "-v", "-buildvcs=false", "-trimpath", "."); strings.Contains(out, "example.test/dep") || !strings.Contains(out, "example.test/app") {
			t.Fatalf("build %s = %q; want example.test/app only", tag, out)
		}
	}
	runGo(append(childEnv, "GODEBUG=gocacheverify=1"), "build", "-buildvcs=false", "-trimpath", "-a", "example.test/dep")
}
