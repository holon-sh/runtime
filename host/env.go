package host

import (
	"context"
	"encoding/hex"
	"errors"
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

func depKey(meta treeMeta, tag string, want func(rel, base string) bool) string {
	sum := hashEntries(meta, tag, func(rel string) bool {
		return !meta.Generated[rel] && want(rel, path.Base(rel))
	})
	return hex.EncodeToString(sum[:8])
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

// ensurePython installs directly to finalDir (/app/envs/py-<16hex>) via UV_PROJECT_ENVIRONMENT.
func ensurePython(ctx context.Context, finalDir, srcGenDir string, meta treeMeta, install, baseEnv []string, out io.Writer, grace time.Duration) error {
	if fileExists(filepath.Join(finalDir, envReadyMarker)) {
		return nil
	}
	_ = removeTree(finalDir)
	stageDir, err := stageUserDir(filepath.Dir(finalDir), ".stage-py-*", srcGenDir, meta)
	if err != nil {
		return err
	}
	defer func() { _ = removeTree(stageDir) }()

	stepEnv := setEnvMap(baseEnv, map[string]string{"UV_PROJECT_ENVIRONMENT": finalDir}, []string{"VIRTUAL_ENV"})
	if err := runStep(ctx, stageDir, install, stepEnv, out, grace); err != nil {
		_ = removeTree(finalDir)
		return err
	}
	if !isDir(finalDir) {
		return errors.New("python install did not create environment")
	}
	if err := os.WriteFile(filepath.Join(finalDir, envReadyMarker), []byte("ok\n"), 0o644); err != nil {
		_ = removeTree(finalDir)
		return err
	}
	return nil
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

// ensureNode stages install and renames only node_modules into finalDir/node_modules.
func ensureNode(ctx context.Context, finalDir, srcGenDir string, meta treeMeta, install, baseEnv []string, out io.Writer, grace time.Duration) (bool, error) {
	if fileExists(filepath.Join(finalDir, envReadyMarker)) {
		return fileExists(filepath.Join(finalDir, envLocalMarker)), nil
	}
	_ = removeTree(finalDir)
	stageDir, err := stageUserDir(filepath.Dir(finalDir), ".stage-node-*", srcGenDir, meta)
	if err != nil {
		return false, err
	}
	defer func() { _ = removeTree(stageDir) }()

	if err := runStep(ctx, stageDir, install, baseEnv, out, grace); err != nil {
		return false, err
	}
	needsLocal := hasWorkspaceOrExternalLinks(stageDir)
	if err := os.MkdirAll(finalDir, 0o755); err != nil {
		return false, err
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
		return false, err
	}
	return needsLocal, nil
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
				if rel, err := filepath.Rel(nmDir, filepath.Clean(target)); err != nil || !filepath.IsLocal(rel) {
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

func cleanNonPreserved(dir string) {
	cleanDirPreserving(dir, true)
}

func cleanDirPreserving(dir string, top bool) bool {
	kept := false
	for _, e := range readDir(dir) {
		name := e.Name()
		if name == "node_modules" || (top && pagePreserve[name]) {
			kept = true
			continue
		}
		p := filepath.Join(dir, name)
		if e.IsDir() && cleanDirPreserving(p, false) {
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
	defer func() { _ = root.Close() }()
	info, err := root.Stat(rel)
	return err == nil && info.Mode().IsRegular()
}
