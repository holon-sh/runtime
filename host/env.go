package host

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	envReadyMarker = ".holon-ready"
	envLocalMarker = ".holon-local"
)

type nodeEnv struct {
	dir               string
	needsLocalInstall bool
}

func depKey(meta treeMeta, tag string, want func(rel, base string) bool) string {
	h := sha256.New()
	_, _ = io.WriteString(h, tag+"\n")
	for _, rel := range slices.Sorted(maps.Keys(meta.Entries)) {
		if !meta.Generated[rel] && want(rel, path.Base(rel)) {
			e := meta.Entries[rel]
			_, _ = fmt.Fprintf(h, "%s\x00%d\x00%o\x00%s\x00%s\n", rel, e.kind, e.mode, e.digest, e.target)
		}
	}
	const hexDigits = "0123456789abcdef"
	sum := h.Sum(nil)
	var out [16]byte
	for i := range 8 {
		out[2*i] = hexDigits[sum[i]>>4]
		out[2*i+1] = hexDigits[sum[i]&0x0f]
	}
	return string(out[:])
}

func pythonDepKey(meta treeMeta) string {
	return depKey(meta, "py-v1", func(rel, base string) bool {
		return rel == "uv.lock" || rel == ".python-version" || rel == "uv.toml" || base == "pyproject.toml"
	})
}

func nodeDepKey(meta treeMeta, manager string) string {
	return depKey(meta, "node-v1:"+manager, func(rel, base string) bool {
		return base == "package.json" || rel == "pnpm-lock.yaml" || rel == "package-lock.json" ||
			rel == "npm-shrinkwrap.json" || rel == "pnpm-workspace.yaml" ||
			rel == ".npmrc" || rel == ".nvmrc" || rel == ".node-version"
	})
}

func stageUserDir(envsDir, pattern, srcGenDir string, meta treeMeta) (string, error) {
	dir, err := os.MkdirTemp(envsDir, pattern)
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(dir)
	if err == nil {
		err = copyEntriesAtomic(root, srcGenDir, meta.Entries, meta.Generated)
		_ = root.Close()
	}
	if err != nil {
		_ = removeTree(dir)
		return "", err
	}
	return dir, nil
}

// ensurePython installs directly to /app/envs/py-<16hex> via UV_PROJECT_ENVIRONMENT.
func ensurePython(ctx context.Context, envsDir, key, srcGenDir string, meta treeMeta, install, baseEnv []string, out io.Writer, grace time.Duration) (string, error) {
	finalDir := filepath.Join(envsDir, "py-"+key)
	if fileExists(filepath.Join(finalDir, envReadyMarker)) {
		return finalDir, nil
	}
	_ = removeTree(finalDir)
	stageDir, err := stageUserDir(envsDir, ".stage-py-*", srcGenDir, meta)
	if err != nil {
		return "", err
	}
	defer func() { _ = removeTree(stageDir) }()

	stepEnv := setEnvMap(baseEnv, map[string]string{"UV_PROJECT_ENVIRONMENT": finalDir}, []string{"VIRTUAL_ENV"})
	if err := runStep(ctx, stageDir, install, stepEnv, out, grace); err != nil {
		_ = removeTree(finalDir)
		return "", err
	}
	if !isDir(finalDir) {
		return "", errors.New("python install did not create environment")
	}
	if err := os.WriteFile(filepath.Join(finalDir, envReadyMarker), []byte("ok\n"), 0o644); err != nil {
		_ = removeTree(finalDir)
		return "", err
	}
	return finalDir, nil
}

func attachPython(genDir, pyEnvDir string, meta treeMeta, baseEnv []string) ([]string, error) {
	venvLink := filepath.Join(genDir, ".venv")
	_ = removeTree(venvLink)
	if err := os.Symlink(pyEnvDir, venvLink); err != nil {
		return nil, err
	}
	pyPaths := []string{genDir}
	if isDir(filepath.Join(genDir, "src")) {
		pyPaths = append(pyPaths, filepath.Join(genDir, "src"))
	}
	for _, rel := range slices.Sorted(maps.Keys(meta.Entries)) {
		if !meta.Generated[rel] && path.Base(rel) == "pyproject.toml" && path.Dir(rel) != "." {
			abs := filepath.Join(genDir, filepath.FromSlash(path.Dir(rel)))
			pyPaths = append(pyPaths, abs)
			if isDir(filepath.Join(abs, "src")) {
				pyPaths = append(pyPaths, filepath.Join(abs, "src"))
			}
		}
	}
	env := setEnvMap(baseEnv, map[string]string{
		"VIRTUAL_ENV": pyEnvDir,
		"PYTHONPATH":  strings.Join(pyPaths, string(os.PathListSeparator)),
	}, nil)
	return prependPath(env, filepath.Join(pyEnvDir, "bin")), nil
}

// ensureNode stages install and renames only node_modules into /app/envs/node-<16hex>/node_modules.
func ensureNode(ctx context.Context, envsDir, key, srcGenDir string, meta treeMeta, install, baseEnv []string, out io.Writer, grace time.Duration) (nodeEnv, error) {
	finalDir := filepath.Join(envsDir, "node-"+key)
	if fileExists(filepath.Join(finalDir, envReadyMarker)) {
		return nodeEnv{dir: finalDir, needsLocalInstall: fileExists(filepath.Join(finalDir, envLocalMarker))}, nil
	}
	_ = removeTree(finalDir)
	stageDir, err := stageUserDir(envsDir, ".stage-node-*", srcGenDir, meta)
	if err != nil {
		return nodeEnv{}, err
	}
	defer func() { _ = removeTree(stageDir) }()

	if err := runStep(ctx, stageDir, install, baseEnv, out, grace); err != nil {
		return nodeEnv{}, err
	}
	needsLocal := hasWorkspaceOrExternalLinks(stageDir)
	if err := os.MkdirAll(finalDir, 0o755); err != nil {
		return nodeEnv{}, err
	}
	stagedNM, finalNM := filepath.Join(stageDir, "node_modules"), filepath.Join(finalDir, "node_modules")
	if isDir(stagedNM) {
		err = os.Rename(stagedNM, finalNM)
	} else {
		err = os.MkdirAll(finalNM, 0o755)
	}
	if err == nil && needsLocal {
		err = os.WriteFile(filepath.Join(finalDir, envLocalMarker), []byte("1\n"), 0o644)
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(finalDir, envReadyMarker), []byte("ok\n"), 0o644)
	}
	if err != nil {
		_ = removeTree(finalDir)
		return nodeEnv{}, err
	}
	return nodeEnv{dir: finalDir, needsLocalInstall: needsLocal}, nil
}

func hasWorkspaceOrExternalLinks(stageDir string) bool {
	nmDir, found := filepath.Join(stageDir, "node_modules"), false
	_ = filepath.WalkDir(stageDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || found || p == stageDir {
			return nil
		}
		if d.IsDir() && d.Name() == "node_modules" {
			found = p != nmDir
			return filepath.SkipDir
		}
		return nil
	})
	if found || !isDir(nmDir) {
		return found
	}
	dirs := []string{nmDir}
	for _, e := range readDir(nmDir) {
		if e.IsDir() && strings.HasPrefix(e.Name(), "@") {
			dirs = append(dirs, filepath.Join(nmDir, e.Name()))
		}
	}
	for _, dir := range dirs {
		for _, e := range readDir(dir) {
			if e.Type()&fs.ModeSymlink == 0 {
				continue
			}
			if target, err := os.Readlink(filepath.Join(dir, e.Name())); err == nil {
				if !filepath.IsAbs(target) {
					target = filepath.Join(dir, target)
				}
				if rel, err := filepath.Rel(nmDir, filepath.Clean(target)); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					return true
				}
			}
		}
	}
	return false
}

func installNodeOffline(ctx context.Context, genDir, manager string, locked bool, baseEnv []string, out io.Writer, grace time.Duration) error {
	argv := []string{"npm", "install", "--offline"}
	if manager == "pnpm" {
		argv = []string{"pnpm", "install", "--offline"}
		if locked {
			argv = append(argv, "--frozen-lockfile")
		}
	}
	return runStep(ctx, genDir, argv, baseEnv, out, grace)
}

func cleanNonPreserved(dir string, preserve map[string]bool) {
	cleanDirPreserving(dir, preserve, true)
}

func cleanDirPreserving(dir string, preserve map[string]bool, top bool) bool {
	kept := false
	for _, e := range readDir(dir) {
		name := e.Name()
		if name == "node_modules" || (top && preserve[name]) {
			kept = true
			continue
		}
		p := filepath.Join(dir, name)
		if e.IsDir() && cleanDirPreserving(p, preserve, false) {
			kept = true
			continue
		}
		_ = removeTree(p)
	}
	return kept
}

func readDir(dir string) []os.DirEntry { entries, _ := os.ReadDir(dir); return entries }
func fileExists(p string) bool         { info, err := os.Stat(p); return err == nil && info.Mode().IsRegular() }
func isDir(p string) bool              { info, err := os.Stat(p); return err == nil && info.IsDir() }

func fileExistsIn(rootDir, rel string) bool {
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return false
	}
	defer root.Close()
	info, err := root.Stat(rel)
	return err == nil && info.Mode().IsRegular()
}
