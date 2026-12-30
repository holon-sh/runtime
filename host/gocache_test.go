package host

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"testing/fstest"
)

func TestGoCacheSeed(t *testing.T) {
	seed, badSeed, appDir, root := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	if err := errors.Join(
		os.CopyFS(filepath.Join(seed, "mod"), fstest.MapFS{
			"example.test/dep@v1.0.0/go.mod":                    {Data: []byte("module example.test/dep\n")},
			"example.test/dep@v1.0.0/dep.go":                    {Data: []byte("package dep\n\nimport _ \"embed\"\n\n//go:embed data.txt\nvar Value string\n")},
			"example.test/dep@v1.0.0/data.txt":                  {Data: []byte("seed")},
			"cache/download/example.test/dep/@v/v1.0.0.mod":     {Data: []byte("module example.test/dep\n")},
			"cache/download/example.test/dep/@v/v1.0.0.ziphash": {Data: []byte("h1:VjhDQprQNAVjDLpmB1U2sxJhq3ZeWfeK/gAb+0feHM4=")},
		}),
		os.CopyFS(appDir, fstest.MapFS{
			"go.mod": {Data: []byte("module example.test/app\ngo 1.27.0\nrequire example.test/dep v1.0.0\n")},
			"app.go": {Data: []byte("package app\nimport _ \"example.test/dep\"\n")},
		}),
		os.CopyFS(badSeed, fstest.MapFS{"mod/a.txt": {}}),
		syscall.Mkfifo(filepath.Join(badSeed, "mod", "z.fifo"), 0o644),
	); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOSUMDB", "off")
	t.Setenv("GOCACHE", t.TempDir())
	runGo := func(env []string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "go", args...)
		cmd.Dir, cmd.Env = appDir, env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	runGo(append(os.Environ(), "GOMODCACHE="+filepath.Join(seed, "mod"), "GOCACHE="+filepath.Join(seed, "build")), "build", "-mod=mod", "-trimpath", "example.test/dep")
	start := func(goSeed, modCache string) []string {
		t.Helper()
		t.Setenv("HOLON_GO_SEED", goSeed)
		t.Setenv("GOMODCACHE", modCache)
		sup, err := NewSupervisor(t.Context(), Config{RootDir: root})
		if err != nil {
			t.Fatal(err)
		}
		defer sup.Close()
		return sup.baseEnv()
	}
	t.Chdir(seed)
	start(".", "")
	start(badSeed, "")
	if entries := readDir(filepath.Join(root, "cache")); len(entries) != 0 {
		t.Fatalf("failed seeds left %d cache entries", len(entries))
	}
	if err := os.Mkdir(filepath.Join(root, "cache", "go"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ modCache, compiled string }{
		{"", "example.test/app\n"},
		{filepath.Join(root, "cache", "go", "pkg", "mod"), ""},
	} {
		env := start(seed, tc.modCache)
		runGo(env, "mod", "verify")
		if out := runGo(env, "build", "-v", "-trimpath", "."); out != tc.compiled {
			t.Fatalf("build compiled %q; want %q", out, tc.compiled)
		}
	}
}
