package host

import (
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	if len(os.Args) == 3 && os.Args[1] == "go-cache" {
		if err := ServeGoCache(os.Args[2], os.Getenv("GOCACHE"), os.Stdin, os.Stdout); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestGoCacheProg(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	modDir := t.TempDir()
	depDir := filepath.Join(modDir, "dep")
	appDir := filepath.Join(modDir, "app")
	writeTestFiles(t, map[string]string{
		filepath.Join(depDir, "go.mod"):  "module example.test/dep\ngo 1.27.0\n",
		filepath.Join(depDir, "dep.go"):  "package dep\nfunc Value() string { return \"seed\" }\n",
		filepath.Join(appDir, "go.mod"):  "module example.test/app\ngo 1.27.0\nrequire example.test/dep v0.0.0\nreplace example.test/dep => ../dep\n",
		filepath.Join(appDir, "main.go"): "package main\nimport \"example.test/dep\"\nfunc main() { print(dep.Value() + \"-1\") }\n",
	})

	seedDir := filepath.Join(t.TempDir(), "seed-cache")
	if err := os.MkdirAll(seedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	warm := exec.CommandContext(t.Context(), "go", "build", "-buildvcs=false", "-trimpath", "example.test/dep")
	warm.Dir = appDir
	warm.Env = withEnv(os.Environ(), "CGO_ENABLED=0", "GOCACHE="+seedDir, "GOCACHEPROG=")
	if out, err := warm.CombinedOutput(); err != nil {
		t.Fatalf("warm seed cache: %v\n%s", err, out)
	}
	_ = os.Remove(filepath.Join(seedDir, "trim.txt"))
	freezeTree(t, seedDir)

	writeDir := filepath.Join(t.TempDir(), "rw-cache")
	outBin := filepath.Join(appDir, "server")
	runBuild := func() string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "go", "build", "-v", "-buildvcs=false", "-trimpath", "-o", outBin, ".")
		cmd.Dir = appDir
		cmd.Env = withEnv(os.Environ(), "CGO_ENABLED=0", "GOCACHE="+writeDir, "GOCACHEPROG="+bin+" go-cache "+seedDir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go build: %v\n%s", err, out)
		}
		return string(out)
	}

	if out := runBuild(); strings.Contains(out, "example.test/dep") {
		t.Fatalf("first build recompiled seeded dependency:\n%s", out)
	}
	if out, err := exec.CommandContext(t.Context(), outBin).CombinedOutput(); err != nil || string(out) != "seed-1" {
		t.Fatalf("first binary output = %q, %v; want %q", out, err, "seed-1")
	}

	if out := runBuild(); strings.TrimSpace(out) != "" {
		t.Fatalf("second unchanged build compiled packages:\n%s", out)
	}

	writeTestFiles(t, map[string]string{
		filepath.Join(appDir, "main.go"): "package main\nimport \"example.test/dep\"\nfunc main() { print(dep.Value() + \"-2\") }\n",
	})
	if out := runBuild(); strings.Contains(out, "example.test/dep") {
		t.Fatalf("rebuild after app edit recompiled seeded dependency:\n%s", out)
	}
	if out, err := exec.CommandContext(t.Context(), outBin).CombinedOutput(); err != nil || string(out) != "seed-2" {
		t.Fatalf("updated binary output = %q, %v; want %q", out, err, "seed-2")
	}
}

func TestSeedGoModCache(t *testing.T) {
	seedDir := filepath.Join(t.TempDir(), "mod-seed")
	writeTestFiles(t, map[string]string{
		filepath.Join(seedDir, "example.com/sdk@v1.0.0/sdk.go"):                          "package sdk\n",
		filepath.Join(seedDir, "example.com/nested/v2@v2.0.0/v2.go"):                     "package v2\n",
		filepath.Join(seedDir, "cache/download/example.com/sdk/@v/v1.0.0.info"):          `{"Version":"v1.0.0"}`,
		filepath.Join(seedDir, "cache/download/example.com/sdk/@v/v1.0.0.mod"):           "module example.com/sdk\n",
		filepath.Join(seedDir, "cache/download/example.com/sdk/@v/v1.0.0.ziphash"):       "h1:abc\n",
		filepath.Join(seedDir, "cache/download/example.com/nested/v2/@v/v2.0.0.ziphash"): "h1:def\n",
	})
	freezeTree(t, seedDir)

	modCache := filepath.Join(t.TempDir(), "gomodcache")
	existing := filepath.Join(modCache, "cache/download/example.com/sdk/@v/v1.0.0.info")
	writeTestFiles(t, map[string]string{existing: `{"Version":"existing"}`})

	t.Setenv(goModSeedEnv, seedDir)
	t.Setenv("GOMODCACHE", modCache)
	held := map[string][]byte{}
	run(t, repository(t, held)("session"))

	for _, rel := range []string{"example.com/sdk@v1.0.0", "example.com/nested/v2@v2.0.0"} {
		dst := filepath.Join(modCache, rel)
		info, err := os.Lstat(dst)
		if err != nil || info.Mode()&fs.ModeSymlink == 0 {
			t.Fatalf("%s: expected symlink, got %v, %v", rel, info, err)
		}
		target, err := os.Readlink(dst)
		if err != nil || target != filepath.Join(seedDir, rel) {
			t.Fatalf("%s -> %q, %v; want %q", rel, target, err, filepath.Join(seedDir, rel))
		}
	}

	ziphash := filepath.Join(modCache, "cache/download/example.com/sdk/@v/v1.0.0.ziphash")
	info, err := os.Lstat(ziphash)
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("ziphash: expected writable regular file, got %v, %v", info, err)
	}
	if err := os.WriteFile(ziphash, []byte("h1:updated\n"), 0o644); err != nil {
		t.Fatalf("overwrite seeded ziphash: %v", err)
	}

	sibling := filepath.Join(modCache, "example.com/sdk@v1.1.0")
	if err := os.Mkdir(sibling, 0o755); err != nil {
		t.Fatalf("create sibling module version beside symlink: %v", err)
	}

	if got, err := os.ReadFile(existing); err != nil || string(got) != `{"Version":"existing"}` {
		t.Fatalf("existing metadata overwritten: %q, %v", got, err)
	}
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

func withEnv(base []string, overrides ...string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	keys := map[string]bool{}
	for _, kv := range overrides {
		k, _, _ := strings.Cut(kv, "=")
		keys[k] = true
	}
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if !keys[k] {
			out = append(out, kv)
		}
	}
	return append(out, overrides...)
}
