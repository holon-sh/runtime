package env_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/holon-sh/runtime/pkg/cas"
	"github.com/holon-sh/runtime/pkg/env"
	"github.com/holon-sh/runtime/pkg/reaper"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "reap" {
		os.Exit(reaper.Main(os.Args[2:]))
	}
	os.Exit(m.Run())
}

func makeTree(t *testing.T, store *cas.Store, files map[string]string) runtimecontract.TreeManifest {
	t.Helper()
	m := make(map[string]runtimecontract.FileEntry, len(files))
	for rel, body := range files {
		b := []byte(body)
		sum := sha256.Sum256(b)
		d := "sha256:" + hex.EncodeToString(sum[:])
		if err := store.Put(d, bytes.NewReader(b)); err != nil {
			t.Fatalf("Put %s: %v", rel, err)
		}
		m[rel] = runtimecontract.FileEntry{
			Kind:   runtimecontract.KindFile,
			Mode:   0o644,
			Digest: d,
			Size:   int64(len(b)),
		}
	}
	return runtimecontract.TreeManifest{Files: m}
}

func TestEnsurePythonShebangsAndAttach(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	envsDir := filepath.Join(base, "envs")
	mgr := env.NewManager(envsDir, "", store)

	tree := makeTree(t, store, map[string]string{
		"pyproject.toml": "[project]\nname = 'demo'\n",
	})

	pyBin, err := exec.LookPath("python3")
	if err != nil {
		t.Fatalf("python3 required for shebang execution test: %v", err)
	}

	// Simulate uv/venv creating .venv/bin/python + direct shebang script + long-path sh wrapper + activate.
	installScript := `
set -eu
mkdir -p .venv/bin
ln -s '` + pyBin + `' .venv/bin/python

cat > .venv/bin/mytool <<EOF
#!$(pwd)/.venv/bin/python
import sys
print("PY_EXEC:" + sys.executable + ":" + ",".join(sys.argv[1:]))
EOF
chmod 755 .venv/bin/mytool

cat > .venv/bin/wrappedtool <<EOF
#!/bin/sh
'''exec' '$(pwd)/.venv/bin/python' "\$0" "\$@"
' '''
import sys
print("PY_EXEC:" + sys.executable + ":" + ",".join(sys.argv[1:]))
EOF
chmod 755 .venv/bin/wrappedtool

cat > .venv/bin/activate <<EOF
VIRTUAL_ENV="$(pwd)/.venv"
export VIRTUAL_ENV
EOF
chmod 644 .venv/bin/activate
`
	var out bytes.Buffer
	depKey := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	pyEnvDir, err := mgr.EnsurePython(context.Background(), depKey, "3.14", tree, []string{"sh", "-c", installScript}, nil, &out)
	if err != nil {
		t.Fatalf("EnsurePython: %v (output=%q)", err, out.String())
	}

	// Verify no staging dirs left behind.
	entries, err := os.ReadDir(envsDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".stage-") {
			t.Fatalf("leftover staging dir: %s", e.Name())
		}
	}

	// Verify shebangs were rewritten to final pyEnvDir (zero references to .stage-).
	for _, name := range []string{"mytool", "wrappedtool", "activate"} {
		data, err := os.ReadFile(filepath.Join(pyEnvDir, ".venv", "bin", name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if strings.Contains(string(data), ".stage-") {
			t.Fatalf("%s still references stage dir: %s", name, string(data))
		}
		if !strings.Contains(string(data), filepath.Join(pyEnvDir, ".venv")) {
			t.Fatalf("%s does not reference final venv %s: %s", name, pyEnvDir, string(data))
		}
	}

	// Execute both rewritten console entrypoints after staging dir is deleted!
	for _, name := range []string{"mytool", "wrappedtool"} {
		toolPath := filepath.Join(pyEnvDir, ".venv", "bin", name)
		gotOut, err := exec.Command(toolPath, "--check").CombinedOutput()
		if err != nil {
			t.Fatalf("exec %s after atomic promotion failed: %v (out=%q)", name, err, string(gotOut))
		}
		if !strings.Contains(string(gotOut), "PY_EXEC:") || !strings.Contains(string(gotOut), "--check") {
			t.Fatalf("unexpected output from %s: %q", name, string(gotOut))
		}
	}

	// Cache hit: second call with same depKey must NOT re-run install (even if install command would fail).
	pyEnvDir2, err := mgr.EnsurePython(context.Background(), depKey, "3.14", tree, []string{"sh", "-c", "exit 99"}, nil, &out)
	if err != nil {
		t.Fatalf("second EnsurePython should hit cache, got error: %v", err)
	}
	if pyEnvDir2 != pyEnvDir {
		t.Fatalf("cached pyEnvDir = %q, want %q", pyEnvDir2, pyEnvDir)
	}

	// AttachPython symlinks .venv and returns VIRTUAL_ENV, PATH, and workspace PYTHONPATH.
	genDir := filepath.Join(base, "gen", "1")
	if err := store.Materialize(genDir, tree); err != nil {
		t.Fatal(err)
	}
	overrides, err := mgr.AttachPython(genDir, pyEnvDir, []string{".", "packages/shared"})
	if err != nil {
		t.Fatalf("AttachPython: %v", err)
	}
	linkTarget, err := os.Readlink(filepath.Join(genDir, ".venv"))
	if err != nil || linkTarget != filepath.Join(pyEnvDir, ".venv") {
		t.Fatalf(".venv symlink = %q (%v), want %q", linkTarget, err, filepath.Join(pyEnvDir, ".venv"))
	}

	envMap := map[string]string{}
	for _, kv := range overrides {
		k, v, _ := strings.Cut(kv, "=")
		envMap[k] = v
	}
	if envMap["VIRTUAL_ENV"] != filepath.Join(pyEnvDir, ".venv") {
		t.Fatalf("VIRTUAL_ENV = %q, want %q", envMap["VIRTUAL_ENV"], filepath.Join(pyEnvDir, ".venv"))
	}
	wantBin := filepath.Join(pyEnvDir, ".venv", "bin")
	if !strings.HasPrefix(envMap["PATH"], wantBin) {
		t.Fatalf("PATH = %q, want prefix %q", envMap["PATH"], wantBin)
	}
	wantPyPath := genDir + string(os.PathListSeparator) + filepath.Join(genDir, "packages", "shared")
	if envMap["PYTHONPATH"] != wantPyPath {
		t.Fatalf("PYTHONPATH = %q, want %q", envMap["PYTHONPATH"], wantPyPath)
	}
}

func TestFailedInstallLeavesZeroPartialEnv(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	envsDir := filepath.Join(base, "envs")
	mgr := env.NewManager(envsDir, "", store)
	tree := makeTree(t, store, map[string]string{"pyproject.toml": "", "package.json": "{}"})

	// Failed Python install leaves zero py-<key> and zero .stage-* dirs.
	_, err = mgr.EnsurePython(context.Background(), "sha256:badpykey", "3.14", tree,
		[]string{"sh", "-c", "mkdir -p .venv/bin && touch .venv/bin/partial && exit 1"}, nil, nil)
	if err == nil {
		t.Fatal("expected EnsurePython failure")
	}
	if _, statErr := os.Stat(filepath.Join(envsDir, "py-badpykey")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("partial py-badpykey dir exists after failed install! statErr=%v", statErr)
	}

	// Failed Node install leaves zero node-<key> and zero .stage-* dirs.
	_, err = mgr.EnsureNode(context.Background(), "sha256:badnodekey", tree,
		[]string{"sh", "-c", "mkdir -p node_modules/partial && exit 2"}, nil, nil, nil)
	if err == nil {
		t.Fatal("expected EnsureNode failure")
	}
	if _, statErr := os.Stat(filepath.Join(envsDir, "node-badnodekey")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("partial node-badnodekey dir exists after failed install! statErr=%v", statErr)
	}

	entries, err := os.ReadDir(envsDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		names := make([]string, len(entries))
		for i, e := range entries {
			names[i] = e.Name()
		}
		t.Fatalf("envsDir not clean after failed installs: %v", names)
	}
}

func TestEnsureConcurrentSingleFlightSameKey(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	mgr := env.NewManager(filepath.Join(base, "envs"), "", store)
	tree := makeTree(t, store, map[string]string{"pyproject.toml": ""})
	counterFile := filepath.Join(base, "runs.txt")

	install := []string{"sh", "-c", "echo run >> '" + counterFile + "'; sleep 0.05; mkdir -p .venv/bin"}

	var wg sync.WaitGroup
	results := make([]string, 4)
	errs := make([]error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = mgr.EnsurePython(context.Background(), "sha256:sharedkey", "3.14", tree, install, nil, nil)
		}(i)
	}
	wg.Wait()

	for i := 0; i < 4; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d failed: %v", i, errs[i])
		}
		if results[i] != results[0] {
			t.Fatalf("goroutine %d got %q, want %q", i, results[i], results[0])
		}
	}
	data, err := os.ReadFile(counterFile)
	if err != nil {
		t.Fatal(err)
	}
	runs := len(strings.Split(strings.TrimSpace(string(data)), "\n"))
	if runs != 1 {
		t.Fatalf("install ran %d times concurrently for same key, want 1", runs)
	}
}

func setupMockPnpmInstallScript(version string) string {
	return `
set -eu
STAGE="$(pwd)"
# 3rd-party packages stored in root node_modules/.pnpm
mkdir -p node_modules/.pnpm/pkg-x@` + version + `/node_modules/pkg-x
printf 'export const pkgX = "` + version + `";\n' > node_modules/.pnpm/pkg-x@` + version + `/node_modules/pkg-x/index.js
printf '#!/bin/sh\necho cli-` + version + `\n' > node_modules/.pnpm/pkg-x@` + version + `/node_modules/pkg-x/bin.sh
chmod 755 node_modules/.pnpm/pkg-x@` + version + `/node_modules/pkg-x/bin.sh

mkdir -p node_modules/.pnpm/dep-b@` + version + `/node_modules/dep-b
printf 'export const depB = "` + version + `";\n' > node_modules/.pnpm/dep-b@` + version + `/node_modules/dep-b/index.js

# Root links: 3rd-party relative symlink, .bin symlink, ABSOLUTE workspace symlink, and scoped relative workspace symlink
ln -s .pnpm/pkg-x@` + version + `/node_modules/pkg-x node_modules/pkg-x
mkdir -p node_modules/.bin
ln -s ../pkg-x/bin.sh node_modules/.bin/pkg-cli
ln -s "$STAGE/packages/a" node_modules/pkg-a
mkdir -p node_modules/@acme
ln -s ../../packages/b node_modules/@acme/pkg-b

# Workspace member packages/b/node_modules with its own 3rd-party dep and ABSOLUTE workspace link to packages/a
mkdir -p packages/b/node_modules
ln -s ../../../node_modules/.pnpm/dep-b@` + version + `/node_modules/dep-b packages/b/node_modules/dep-b
ln -s "$STAGE/packages/a" packages/b/node_modules/pkg-a
`
}

func TestEnsureNodeAttachShallowAndCloneHardlinks(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	envsDir := filepath.Join(base, "envs")
	mgr := env.NewManager(envsDir, "", store)
	members := []string{"packages/a", "packages/b"}

	treeV1 := makeTree(t, store, map[string]string{
		"package.json":            `{"name":"root","private":true}`,
		"packages/a/package.json": `{"name":"pkg-a"}`,
		"packages/a/index.js":     `export const a = "gen-v1";`,
		"packages/b/package.json": `{"name":"@acme/pkg-b"}`,
		"packages/b/index.js":     `export const b = "b-v1";`,
	})
	treeV2 := makeTree(t, store, map[string]string{
		"package.json":            `{"name":"root","private":true}`,
		"packages/a/package.json": `{"name":"pkg-a"}`,
		"packages/a/index.js":     `export const a = "gen-v2";`,
		"packages/b/package.json": `{"name":"@acme/pkg-b"}`,
		"packages/b/index.js":     `export const b = "b-v2";`,
	})

	var out bytes.Buffer
	nodeEnv1, err := mgr.EnsureNode(context.Background(), "sha256:nodekey1", treeV1,
		[]string{"sh", "-c", setupMockPnpmInstallScript("1.0.0")}, members, nil, &out)
	if err != nil {
		t.Fatalf("EnsureNode v1: %v (out=%q)", err, out.String())
	}

	// 1. AttachNodeShallow into gen/1 and gen/2: 3rd-party resolves via .pnpm, workspace links resolve live to each genDir!
	gen1 := filepath.Join(base, "gen", "1")
	gen2 := filepath.Join(base, "gen", "2")
	if err := store.Materialize(gen1, treeV1); err != nil {
		t.Fatal(err)
	}
	if err := store.Materialize(gen2, treeV2); err != nil {
		t.Fatal(err)
	}
	if err := mgr.AttachNodeShallow(gen1, nodeEnv1, members); err != nil {
		t.Fatalf("AttachNodeShallow gen1: %v", err)
	}
	if err := mgr.AttachNodeShallow(gen2, nodeEnv1, members); err != nil {
		t.Fatalf("AttachNodeShallow gen2: %v", err)
	}

	// Verify 3rd-party .pnpm packages resolve in root and member node_modules.
	if got, err := os.ReadFile(filepath.Join(gen1, "node_modules", "pkg-x", "index.js")); err != nil || !strings.Contains(string(got), "1.0.0") {
		t.Fatalf("gen1 pkg-x = %q (%v)", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(gen1, "packages", "b", "node_modules", "dep-b", "index.js")); err != nil || !strings.Contains(string(got), "1.0.0") {
		t.Fatalf("gen1 member dep-b = %q (%v)", got, err)
	}

	// Verify workspace packages point at their OWN genDir (NOT deleted stageDir) and see live edits!
	if got, err := os.ReadFile(filepath.Join(gen1, "node_modules", "pkg-a", "index.js")); err != nil || !strings.Contains(string(got), "gen-v1") {
		t.Fatalf("gen1 pkg-a = %q (%v)", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(gen2, "node_modules", "pkg-a", "index.js")); err != nil || !strings.Contains(string(got), "gen-v2") {
		t.Fatalf("gen2 pkg-a = %q (%v)", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(gen1, "node_modules", "@acme", "pkg-b", "index.js")); err != nil || !strings.Contains(string(got), "b-v1") {
		t.Fatalf("gen1 @acme/pkg-b = %q (%v)", got, err)
	}
	// Live edit to gen1/packages/a/index.js immediately visible through both root and member workspace symlinks!
	if err := os.WriteFile(filepath.Join(gen1, "packages", "a", "index.js"), []byte(`export const a = "live-edit";`), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, via := range []string{
		filepath.Join(gen1, "node_modules", "pkg-a", "index.js"),
		filepath.Join(gen1, "packages", "b", "node_modules", "pkg-a", "index.js"),
	} {
		got, err := os.ReadFile(via)
		if err != nil || !strings.Contains(string(got), "live-edit") {
			t.Fatalf("live edit not visible via %s: %q (%v)", via, got, err)
		}
	}

	// 2. CloneNodeHardlinks into pageDir: realpath of .pnpm files stays strictly inside pageDir (Vite fs.allow)!
	pageDir := filepath.Join(base, "page")
	if err := store.Materialize(pageDir, treeV1); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CloneNodeHardlinks(pageDir, nodeEnv1, members); err != nil {
		t.Fatalf("CloneNodeHardlinks: %v", err)
	}

	evalPageDir, err := filepath.EvalSymlinks(pageDir)
	if err != nil {
		t.Fatal(err)
	}
	mustStayInsidePage := func(rel string) string {
		t.Helper()
		full := filepath.Join(pageDir, rel)
		resolved, err := filepath.EvalSymlinks(full)
		if err != nil {
			t.Fatalf("EvalSymlinks(%s): %v", rel, err)
		}
		if !strings.HasPrefix(resolved, evalPageDir+string(filepath.Separator)) {
			t.Fatalf("realpath(%s) = %q escaped pageDir %q (would violate Vite fs.allow)", rel, resolved, evalPageDir)
		}
		return resolved
	}

	realPkgX := mustStayInsidePage("node_modules/pkg-x/index.js")
	mustStayInsidePage("packages/b/node_modules/dep-b/index.js")
	realPkgA := mustStayInsidePage("node_modules/pkg-a/index.js")
	mustStayInsidePage("packages/b/node_modules/pkg-a/index.js")
	mustStayInsidePage("node_modules/@acme/pkg-b/index.js")
	mustStayInsidePage("node_modules/.bin/pkg-cli")

	if realPkgA != filepath.Join(evalPageDir, "packages", "a", "index.js") {
		t.Fatalf("pkg-a realpath = %q, want %q", realPkgA, filepath.Join(evalPageDir, "packages", "a", "index.js"))
	}

	// Verify hardlink shares inode with nodeEnv1.
	envPkgXInfo, err := os.Stat(filepath.Join(nodeEnv1, "root", "node_modules", ".pnpm", "pkg-x@1.0.0", "node_modules", "pkg-x", "index.js"))
	if err != nil {
		t.Fatal(err)
	}
	pagePkgXInfo, err := os.Stat(realPkgX)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(envPkgXInfo, pagePkgXInfo) {
		t.Fatal("CloneNodeHardlinks did not hardlink .pnpm regular file")
	}

	// Second CloneNodeHardlinks with same nodeEnv1 must skip work (~0ms) and preserve Vite cache!
	viteCacheFile := filepath.Join(pageDir, "node_modules", "_vite", "deps.json")
	if err := os.MkdirAll(filepath.Dir(viteCacheFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(viteCacheFile, []byte(`{"cached":true}`), 0o644); err != nil {
		t.Fatal(err)
	}

	t0 := time.Now()
	if err := mgr.CloneNodeHardlinks(pageDir, nodeEnv1, members); err != nil {
		t.Fatalf("second CloneNodeHardlinks: %v", err)
	}
	noopElapsed := time.Since(t0)
	if noopElapsed >= 10*time.Millisecond {
		t.Fatalf("second CloneNodeHardlinks with same env took %v, expected near-0ms no-op", noopElapsed)
	}
	if _, err := os.Stat(viteCacheFile); err != nil {
		t.Fatalf("second CloneNodeHardlinks wiped Vite cache: %v", err)
	}
	t.Logf("CloneNodeHardlinks same-env no-op completed in %v", noopElapsed)

	// Upgrading to a new nodeEnv2 swaps node_modules cleanly!
	nodeEnv2, err := mgr.EnsureNode(context.Background(), "sha256:nodekey2", treeV2,
		[]string{"sh", "-c", setupMockPnpmInstallScript("2.0.0")}, members, nil, &out)
	if err != nil {
		t.Fatalf("EnsureNode v2: %v", err)
	}
	if err := mgr.CloneNodeHardlinks(pageDir, nodeEnv2, members); err != nil {
		t.Fatalf("CloneNodeHardlinks upgrade to v2: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(pageDir, "node_modules", "pkg-x", "index.js")); err != nil || !strings.Contains(string(got), "2.0.0") {
		t.Fatalf("after upgrade pkg-x = %q (%v), want 2.0.0", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(pageDir, "packages", "b", "node_modules", "dep-b", "index.js")); err != nil || !strings.Contains(string(got), "2.0.0") {
		t.Fatalf("after upgrade member dep-b = %q (%v), want 2.0.0", got, err)
	}
	mustStayInsidePage("node_modules/pkg-x/index.js")
}

func TestCloneNodeHardlinksEXDEVFallback(t *testing.T) {
	otherFS := os.Getenv("ENV_EXDEV_DIR")
	if otherFS == "" {
		t.Skip("set ENV_EXDEV_DIR to a separate mount (causing EXDEV) to test copy fallback")
	}

	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	mgr := env.NewManager(filepath.Join(base, "envs"), "", store)
	members := []string{"packages/a", "packages/b"}
	tree := makeTree(t, store, map[string]string{
		"package.json":            `{"name":"root"}`,
		"packages/a/package.json": `{"name":"pkg-a"}`,
		"packages/a/index.js":     `export const a = "exdev";`,
		"packages/b/package.json": `{"name":"@acme/pkg-b"}`,
		"packages/b/index.js":     `export const b = "exdev";`,
	})
	nodeEnv, err := mgr.EnsureNode(context.Background(), "sha256:exdevkey", tree,
		[]string{"sh", "-c", setupMockPnpmInstallScript("3.0.0")}, members, nil, nil)
	if err != nil {
		t.Fatalf("EnsureNode: %v", err)
	}

	pageDir := filepath.Join(otherFS, "page-exdev")
	_ = os.RemoveAll(pageDir)
	t.Cleanup(func() { _ = os.RemoveAll(pageDir) })

	if err := store.Materialize(pageDir, tree); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CloneNodeHardlinks(pageDir, nodeEnv, members); err != nil {
		t.Fatalf("CloneNodeHardlinks across filesystems (EXDEV): %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(pageDir, "node_modules", "pkg-x", "index.js")); err != nil || !strings.Contains(string(got), "3.0.0") {
		t.Fatalf("pkg-x after EXDEV fallback = %q (%v)", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(pageDir, "node_modules", "pkg-a", "index.js")); err != nil || !strings.Contains(string(got), "exdev") {
		t.Fatalf("pkg-a after EXDEV fallback = %q (%v)", got, err)
	}
}

func makeReadOnlyTree(t *testing.T, dir string) {
	t.Helper()
	nested := filepath.Join(dir, "ro-sub", "inner")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nested, "locked.txt"), []byte("readonly"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(nested, 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, "ro-sub"), 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
}

func TestReadOnly0555DirectoryRemoval(t *testing.T) {
	base := t.TempDir()
	t.Cleanup(func() {
		_ = filepath.WalkDir(base, func(p string, d os.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(p, 0o700)
			}
			return nil
		})
	})
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	envsDir := filepath.Join(base, "envs")
	mgr := env.NewManager(envsDir, "", store)

	tree := makeTree(t, store, map[string]string{
		"package.json":                `{"name":"ro-test"}`,
		"packages/stale/package.json": `{"name":"stale"}`,
		"pyproject.toml":              "[project]\nname='ro-test'\n",
	})

	// 1. EnsureNode staging dir containing 0555 directories must not leak .stage-node-* (on failure or success).
	failROScript := `
set -eu
mkdir -p leftover/ro/sub node_modules/ro-pkg/sub
echo x > leftover/ro/sub/f.txt
echo y > node_modules/ro-pkg/sub/f.txt
chmod 444 leftover/ro/sub/f.txt node_modules/ro-pkg/sub/f.txt
chmod 555 leftover/ro/sub leftover/ro node_modules/ro-pkg/sub node_modules/ro-pkg
exit 2
`
	if _, err := mgr.EnsureNode(context.Background(), "sha256:rofail", tree, []string{"sh", "-c", failROScript}, nil, nil, nil); err == nil {
		t.Fatal("expected EnsureNode failure")
	}

	okROScript := `
set -eu
mkdir -p leftover/ro node_modules/.pnpm/ro@1.0.0/node_modules/ro
echo x > leftover/ro/f.txt
echo 'export const ro = 1;' > node_modules/.pnpm/ro@1.0.0/node_modules/ro/index.js
chmod 444 leftover/ro/f.txt node_modules/.pnpm/ro@1.0.0/node_modules/ro/index.js
chmod 555 leftover/ro node_modules/.pnpm/ro@1.0.0/node_modules/ro
ln -s .pnpm/ro@1.0.0/node_modules/ro node_modules/ro
`
	nodeEnv1, err := mgr.EnsureNode(context.Background(), "sha256:rokey1", tree, []string{"sh", "-c", okROScript}, nil, nil, nil)
	if err != nil {
		t.Fatalf("EnsureNode with 0555 dir: %v", err)
	}
	nodeEnv2, err := mgr.EnsureNode(context.Background(), "sha256:rokey2", tree, []string{"sh", "-c", okROScript}, nil, nil, nil)
	if err != nil {
		t.Fatalf("EnsureNode v2 with 0555 dir: %v", err)
	}

	entries, err := os.ReadDir(envsDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".stage-") {
			t.Fatalf("leaked staging dir with 0555 contents: %s", e.Name())
		}
	}

	// 2. AttachNodeShallow replacing an existing 0555 node_modules succeeds.
	genDir := filepath.Join(base, "gen-ro")
	if err := os.MkdirAll(genDir, 0o755); err != nil {
		t.Fatal(err)
	}
	makeReadOnlyTree(t, filepath.Join(genDir, "node_modules"))
	if err := mgr.AttachNodeShallow(genDir, nodeEnv1, nil); err != nil {
		t.Fatalf("AttachNodeShallow over existing 0555 node_modules: %v", err)
	}

	// 3. AttachPython replacing an existing 0555 .venv succeeds.
	pyEnvDir, err := mgr.EnsurePython(context.Background(), "sha256:ropy1", "3.14", tree,
		[]string{"sh", "-c", "mkdir -p .venv/bin"}, nil, nil)
	if err != nil {
		t.Fatalf("EnsurePython: %v", err)
	}
	makeReadOnlyTree(t, filepath.Join(genDir, ".venv"))
	if _, err := mgr.AttachPython(genDir, pyEnvDir, nil); err != nil {
		t.Fatalf("AttachPython over existing 0555 .venv: %v", err)
	}

	// 4. CloneNodeHardlinks removes 0555 stale member node_modules, cleans 0555 stale temp dirs,
	//    and swaps an existing 0555 root node_modules without leaking .node_modules.old-*.
	pageDir := filepath.Join(base, "page-ro")
	if err := os.MkdirAll(filepath.Join(pageDir, "packages", "stale"), 0o755); err != nil {
		t.Fatal(err)
	}
	makeReadOnlyTree(t, filepath.Join(pageDir, "node_modules"))
	makeReadOnlyTree(t, filepath.Join(pageDir, "packages", "stale", "node_modules"))
	makeReadOnlyTree(t, filepath.Join(pageDir, ".node_modules.old-preexisting"))

	if err := mgr.CloneNodeHardlinks(pageDir, nodeEnv1, []string{"packages/stale"}); err != nil {
		t.Fatalf("CloneNodeHardlinks over 0555 dirs: %v", err)
	}
	if _, statErr := os.Lstat(filepath.Join(pageDir, "packages", "stale", "node_modules")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("stale 0555 member node_modules was not removed: %v", statErr)
	}

	// Also swap again with another 0555 dir planted inside active node_modules to verify swapDir cleans oldDir.
	makeReadOnlyTree(t, filepath.Join(pageDir, "node_modules", "extra-ro"))
	if err := mgr.CloneNodeHardlinks(pageDir, nodeEnv2, []string{"packages/stale"}); err != nil {
		t.Fatalf("CloneNodeHardlinks swap over 0555 dir: %v", err)
	}

	pageEntries, err := os.ReadDir(pageDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range pageEntries {
		if strings.HasPrefix(e.Name(), ".node_modules.old-") || strings.HasPrefix(e.Name(), ".node_modules.tmp-") {
			t.Fatalf("leaked temp/old node_modules dir in pageDir: %s", e.Name())
		}
	}
}

func TestAttachNodeShallowPnpmWorkspaceLinks(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	mgr := env.NewManager(filepath.Join(base, "envs"), "", store)
	members := []string{"packages/ui", "packages/helper"}

	treeV1 := makeTree(t, store, map[string]string{
		"package.json":                 `{"name":"ws-root","private":true,"type":"module"}`,
		"packages/ui/package.json":     `{"name":"@holon/ui","type":"module","main":"index.js"}`,
		"packages/ui/index.js":         `export const ui = "ui-v1";`,
		"packages/helper/package.json": `{"name":"@holon/helper","type":"module","main":"index.js"}`,
		"packages/helper/index.js":     `import { ui } from "@holon/ui"; export const helper = "h+" + ui;`,
	})
	treeV2 := makeTree(t, store, map[string]string{
		"package.json":                 `{"name":"ws-root","private":true,"type":"module"}`,
		"packages/ui/package.json":     `{"name":"@holon/ui","type":"module","main":"index.js"}`,
		"packages/ui/index.js":         `export const ui = "ui-v2";`,
		"packages/helper/package.json": `{"name":"@holon/helper","type":"module","main":"index.js"}`,
		"packages/helper/index.js":     `import { ui } from "@holon/ui"; export const helper = "h+" + ui;`,
	})

	// Simulate real pnpm workspace layout with workspace symlinks inside node_modules/.pnpm:
	// - hoisted: node_modules/.pnpm/node_modules/@holon/ui -> ../../../../packages/ui
	// - unscoped dep with workspace peer: node_modules/.pnpm/pkg@1.0.0/node_modules/@holon/ui -> ../../../../../packages/ui
	// - scoped file: dep sharing @holon scope: node_modules/.pnpm/@holon+helper@file+packages+helper/node_modules/@holon/ui -> ../../../../../packages/ui
	// - unrelated 3rd-party dep: node_modules/.pnpm/lodash@4.17.21/node_modules/lodash
	pnpmInstallScript := `
set -eu
mkdir -p node_modules/.pnpm/node_modules/@holon
ln -s ../../../../packages/ui node_modules/.pnpm/node_modules/@holon/ui

mkdir -p node_modules/.pnpm/lodash@4.17.21/node_modules/lodash
printf '{"name":"lodash","type":"module","main":"index.js"}\n' > node_modules/.pnpm/lodash@4.17.21/node_modules/lodash/package.json
printf 'export const lodash = "4.17.21";\n' > node_modules/.pnpm/lodash@4.17.21/node_modules/lodash/index.js

mkdir -p node_modules/.pnpm/pkg@1.0.0/node_modules/pkg node_modules/.pnpm/pkg@1.0.0/node_modules/@holon
printf '{"name":"pkg","type":"module","main":"index.js"}\n' > node_modules/.pnpm/pkg@1.0.0/node_modules/pkg/package.json
printf 'import { ui } from "@holon/ui"; import { lodash } from "lodash"; export const val = "pkg+" + ui + "+" + lodash;\n' > node_modules/.pnpm/pkg@1.0.0/node_modules/pkg/index.js
ln -s ../../../../../packages/ui node_modules/.pnpm/pkg@1.0.0/node_modules/@holon/ui
ln -s ../../lodash@4.17.21/node_modules/lodash node_modules/.pnpm/pkg@1.0.0/node_modules/lodash

mkdir -p node_modules/.pnpm/@holon+helper@file+packages+helper/node_modules/@holon/helper
cp packages/helper/package.json packages/helper/index.js node_modules/.pnpm/@holon+helper@file+packages+helper/node_modules/@holon/helper/
ln -s ../../../../../packages/ui node_modules/.pnpm/@holon+helper@file+packages+helper/node_modules/@holon/ui

mkdir -p node_modules/@holon
ln -s .pnpm/pkg@1.0.0/node_modules/pkg node_modules/pkg
ln -s ../.pnpm/@holon+helper@file+packages+helper/node_modules/@holon/helper node_modules/@holon/helper
ln -s ../../packages/ui node_modules/@holon/ui
`

	nodeEnv, err := mgr.EnsureNode(context.Background(), "sha256:pnpmws", treeV1,
		[]string{"sh", "-c", pnpmInstallScript}, members, nil, nil)
	if err != nil {
		t.Fatalf("EnsureNode pnpm workspace: %v", err)
	}

	gen1 := filepath.Join(base, "gen", "1")
	gen2 := filepath.Join(base, "gen", "2")
	if err := store.Materialize(gen1, treeV1); err != nil {
		t.Fatal(err)
	}
	if err := store.Materialize(gen2, treeV2); err != nil {
		t.Fatal(err)
	}
	if err := mgr.AttachNodeShallow(gen1, nodeEnv, members); err != nil {
		t.Fatalf("AttachNodeShallow gen1: %v", err)
	}
	if err := mgr.AttachNodeShallow(gen2, nodeEnv, members); err != nil {
		t.Fatalf("AttachNodeShallow gen2: %v", err)
	}

	// 1. Every .pnpm workspace link resolves into its own genDir.
	checkPaths := []string{
		filepath.Join("node_modules", ".pnpm", "node_modules", "@holon", "ui", "index.js"),
		filepath.Join("node_modules", ".pnpm", "pkg@1.0.0", "node_modules", "@holon", "ui", "index.js"),
		filepath.Join("node_modules", ".pnpm", "@holon+helper@file+packages+helper", "node_modules", "@holon", "ui", "index.js"),
	}
	for _, rel := range checkPaths {
		if got, err := os.ReadFile(filepath.Join(gen1, rel)); err != nil || !strings.Contains(string(got), "ui-v1") {
			t.Fatalf("gen1 %s = %q (%v), want ui-v1", rel, got, err)
		}
		if got, err := os.ReadFile(filepath.Join(gen2, rel)); err != nil || !strings.Contains(string(got), "ui-v2") {
			t.Fatalf("gen2 %s = %q (%v), want ui-v2", rel, got, err)
		}
	}

	// 2. Unrelated 3rd-party .pnpm entry remains a single symlink to nodeEnv.
	lodashEntry := filepath.Join(gen1, "node_modules", ".pnpm", "lodash@4.17.21")
	info, err := os.Lstat(lodashEntry)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected unrelated .pnpm/lodash@4.17.21 to remain a symlink, got mode=%v err=%v", info, err)
	}
	if got, err := os.ReadFile(filepath.Join(gen1, "node_modules", ".pnpm", "pkg@1.0.0", "node_modules", "lodash", "index.js")); err != nil || !strings.Contains(string(got), "4.17.21") {
		t.Fatalf("sibling 3rd-party symlink lodash = %q (%v)", got, err)
	}

	// 3. Live edit to gen1/packages/ui/index.js is immediately visible through all .pnpm workspace links.
	if err := os.WriteFile(filepath.Join(gen1, "packages", "ui", "index.js"), []byte(`export const ui = "ui-live";`), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, rel := range checkPaths {
		if got, err := os.ReadFile(filepath.Join(gen1, rel)); err != nil || !strings.Contains(string(got), "ui-live") {
			t.Fatalf("live edit not visible at gen1 %s: %q (%v)", rel, got, err)
		}
	}

	// 4. Real Node ESM import through pkg and @holon/helper resolves @holon/ui inside gen1 (not nodeEnv).
	if nodeBin, err := exec.LookPath("node"); err == nil {
		cmd := exec.Command(nodeBin, "-e", `
import { val } from "pkg";
import { helper } from "@holon/helper";
console.log(val + "|" + helper);
`)
		cmd.Dir = gen1
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("node ESM import in gen1 failed: %v (out=%q)", err, string(out))
		}
		want := "pkg+ui-live+4.17.21|h+ui-live"
		if strings.TrimSpace(string(out)) != want {
			t.Fatalf("node ESM output = %q, want %q", strings.TrimSpace(string(out)), want)
		}
	}

	// 5. Fast-path check: when .pnpm has ZERO workspace links, .pnpm itself stays a single symlink.
	noWSNodeEnv, err := mgr.EnsureNode(context.Background(), "sha256:pnpmnows", treeV1,
		[]string{"sh", "-c", `mkdir -p node_modules/.pnpm/a@1.0.0/node_modules/a && touch node_modules/.pnpm/a@1.0.0/node_modules/a/index.js && ln -s .pnpm/a@1.0.0/node_modules/a node_modules/a`},
		nil, nil, nil)
	if err != nil {
		t.Fatalf("EnsureNode no-ws: %v", err)
	}
	genNoWS := filepath.Join(base, "gen", "nows")
	if err := mgr.AttachNodeShallow(genNoWS, noWSNodeEnv, nil); err != nil {
		t.Fatalf("AttachNodeShallow no-ws: %v", err)
	}
	pnpmInfo, err := os.Lstat(filepath.Join(genNoWS, "node_modules", ".pnpm"))
	if err != nil || pnpmInfo.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected .pnpm with zero workspace links to stay a single symlink, got mode=%v err=%v", pnpmInfo, err)
	}
}
