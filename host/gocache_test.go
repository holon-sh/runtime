package host

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/fstest"
)

func TestGoCacheSeed(t *testing.T) {
	depMod, depData := "module example.test/dep\ngo 1.27.0\n", "seed"
	depGo := "package dep\nimport _ \"embed\"\n//go:embed data.txt\nvar value string\nfunc Value() string { return value }\n"
	zipSum := sha256.Sum256(fmt.Appendf(nil, "%x  example.test/dep@v1.0.0/data.txt\n%x  example.test/dep@v1.0.0/dep.go\n%x  example.test/dep@v1.0.0/go.mod\n", sha256.Sum256([]byte(depData)), sha256.Sum256([]byte(depGo)), sha256.Sum256([]byte(depMod))))
	seedRoot, badSeed, appDir, root := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	seedMod, seedBuild := filepath.Join(seedRoot, "mod"), filepath.Join(seedRoot, "build")
	if err := errors.Join(
		os.CopyFS(seedMod, fstest.MapFS{
			"example.test/dep@v1.0.0/data.txt":                  {Data: []byte(depData)},
			"example.test/dep@v1.0.0/go.mod":                    {Data: []byte(depMod)},
			"example.test/dep@v1.0.0/dep.go":                    {Data: []byte(depGo)},
			"cache/download/example.test/dep/@v/v1.0.0.info":    {Data: []byte(`{"Version":"v1.0.0"}`)},
			"cache/download/example.test/dep/@v/v1.0.0.mod":     {Data: []byte(depMod)},
			"cache/download/example.test/dep/@v/v1.0.0.ziphash": {Data: []byte("h1:" + base64.StdEncoding.EncodeToString(zipSum[:]) + "\n")},
		}),
		os.CopyFS(appDir, fstest.MapFS{
			"go.mod": {Data: []byte("module example.test/app\ngo 1.27.0\nrequire example.test/dep v1.0.0\n")},
			"app.go": {Data: []byte("package app\nimport \"example.test/dep\"\nfunc Greet() string { return dep.Value() }\n")},
		}),
		os.CopyFS(filepath.Join(badSeed, "mod"), fstest.MapFS{"a.txt": {Data: []byte("x")}}),
		syscall.Mkfifo(filepath.Join(badSeed, "mod", "z.fifo"), 0o644),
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
	runGo([]string{"GOMODCACHE=" + seedMod, "GOCACHE=" + seedBuild}, "build", "-mod=mod", "-buildvcs=false", "-trimpath", "example.test/dep")
	t.Setenv("GOMODCACHE", "")
	t.Setenv("GOCACHE", filepath.Join(t.TempDir(), "unused"))
	start := func(seed string) []string {
		t.Setenv(goSeedEnv, seed)
		sup, err := NewSupervisor(t.Context(), Config{RootDir: root})
		if err != nil {
			t.Fatal(err)
		}
		defer sup.Close()
		return sup.baseEnv()
	}
	for _, seed := range []string{"relative/seed", filepath.Join(t.TempDir(), "missing"), badSeed} {
		start(seed)
	}
	if entries := readDir(filepath.Join(root, "cache")); len(entries) != 0 {
		t.Fatalf("failed seeds left %d cache entries", len(entries))
	}
	childEnv := start(seedRoot)
	runGo(childEnv, "mod", "verify")
	if out := runGo(childEnv, "build", "-v", "-buildvcs=false", "-trimpath", "."); strings.Contains(out, "example.test/dep") || !strings.Contains(out, "example.test/app") {
		t.Fatalf("build = %q; want example.test/app only", out)
	}
	start(seedRoot)
	runGo(append(childEnv, "GODEBUG=gocacheverify=1"), "build", "-buildvcs=false", "-trimpath", "-a", "example.test/dep")
}
