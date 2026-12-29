package env

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/holon-sh/runtime/pkg/cas"
	"github.com/holon-sh/runtime/pkg/reaper"
)

const (
	workspaceMetaFile = "workspace-links.json"
	defaultStepGrace  = 5 * time.Second
)

// Manager builds and caches immutable Python and Node dependency environments
// under <envsDir>/{py,node}-<depKey> using atomic staging and promotion.
type Manager struct {
	envsDir   string
	reaperExe string
	cas       *cas.Store

	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

// NewManager creates an environment manager rooted at envsDir.
func NewManager(envsDir, reaperExe string, casStore *cas.Store) *Manager {
	return &Manager{
		envsDir:   filepath.Clean(envsDir),
		reaperExe: reaperExe,
		cas:       casStore,
		locks:     make(map[string]*sync.Mutex),
	}
}

func (m *Manager) lockKey(key string) func() {
	m.mu.Lock()
	lk, ok := m.locks[key]
	if !ok {
		lk = &sync.Mutex{}
		m.locks[key] = lk
	}
	m.mu.Unlock()
	lk.Lock()
	return lk.Unlock
}

// EnsurePython materializes tree in a private staging directory, runs install
// via reaper.RunStep, rewrites .venv/bin shebangs for the final path, and
// atomically promotes the resulting .venv into <envsDir>/py-<depKey>.
func (m *Manager) EnsurePython(ctx context.Context, depKey, pythonVersion string, tree runtimecontract.TreeManifest, install []string, baseEnv []string, out io.Writer) (string, error) {
	if m.cas == nil {
		return "", errors.New("env: nil cas store")
	}
	if len(install) == 0 {
		return "", errors.New("env: empty python install command")
	}
	key, err := sanitizeDepKey(depKey)
	if err != nil {
		return "", err
	}

	unlock := m.lockKey("py-" + key)
	defer unlock()

	finalDir := filepath.Join(m.envsDir, "py-"+key)
	if isDir(filepath.Join(finalDir, ".venv")) {
		return finalDir, nil
	}

	if err := os.MkdirAll(m.envsDir, 0o755); err != nil {
		return "", fmt.Errorf("env: mkdir envs dir: %w", err)
	}
	stageDir, err := os.MkdirTemp(m.envsDir, ".stage-py-*")
	if err != nil {
		return "", fmt.Errorf("env: create python stage dir: %w", err)
	}
	defer func() { _ = removeAllForce(stageDir) }()

	if err := m.cas.Materialize(stageDir, tree); err != nil {
		return "", fmt.Errorf("env: materialize python stage: %w", err)
	}

	stagedVenv := filepath.Join(stageDir, ".venv")
	finalVenv := filepath.Join(finalDir, ".venv")

	stepEnv := prepareStepEnv(baseEnv, map[string]string{
		"UV_PROJECT_ENVIRONMENT": stagedVenv,
	}, []string{"VIRTUAL_ENV"})

	if err := reaper.RunStep(ctx, m.reaperExe, stageDir, install, stepEnv, out, defaultStepGrace); err != nil {
		return "", err
	}

	if !isDir(stagedVenv) {
		return "", errors.New("env: python install did not produce .venv")
	}

	if err := rewriteVenvBinPaths(stageDir, stagedVenv, finalDir, finalVenv); err != nil {
		return "", fmt.Errorf("env: rewrite venv shebangs: %w", err)
	}

	promoteDir := filepath.Join(stageDir, ".promote")
	if err := os.MkdirAll(promoteDir, 0o755); err != nil {
		return "", fmt.Errorf("env: mkdir promote dir: %w", err)
	}
	if err := os.Rename(stagedVenv, filepath.Join(promoteDir, ".venv")); err != nil {
		return "", fmt.Errorf("env: stage venv for promotion: %w", err)
	}
	if err := os.Rename(promoteDir, finalDir); err != nil {
		if isDir(filepath.Join(finalDir, ".venv")) {
			return finalDir, nil
		}
		return "", fmt.Errorf("env: promote python env: %w", err)
	}
	return finalDir, nil
}

// AttachPython symlinks <genDir>/.venv to <pyEnvDir>/.venv and returns the
// VIRTUAL_ENV, PATH, and PYTHONPATH environment overrides for running inside genDir.
func (m *Manager) AttachPython(genDir, pyEnvDir string, pythonPaths []string) ([]string, error) {
	if strings.TrimSpace(genDir) == "" || strings.TrimSpace(pyEnvDir) == "" {
		return nil, errors.New("env: empty genDir or pyEnvDir")
	}
	cleanGen := filepath.Clean(genDir)
	venvSrc := filepath.Join(filepath.Clean(pyEnvDir), ".venv")
	if !isDir(venvSrc) {
		return nil, fmt.Errorf("env: python venv not found at %s", venvSrc)
	}
	if err := os.MkdirAll(cleanGen, 0o755); err != nil {
		return nil, fmt.Errorf("env: mkdir gen dir: %w", err)
	}

	venvDst := filepath.Join(cleanGen, ".venv")
	if err := removeAllForce(venvDst); err != nil {
		return nil, fmt.Errorf("env: remove existing .venv: %w", err)
	}
	if err := os.Symlink(venvSrc, venvDst); err != nil {
		return nil, fmt.Errorf("env: symlink .venv: %w", err)
	}

	venvBin := filepath.Join(venvSrc, "bin")
	pathVal := venvBin
	if cur := os.Getenv("PATH"); cur != "" {
		pathVal = venvBin + string(os.PathListSeparator) + cur
	}

	overrides := []string{
		"VIRTUAL_ENV=" + venvSrc,
		"PATH=" + pathVal,
	}

	if len(pythonPaths) > 0 {
		seen := make(map[string]struct{}, len(pythonPaths))
		resolved := make([]string, 0, len(pythonPaths))
		for _, p := range pythonPaths {
			rel, err := cleanMemberOrDot(p)
			if err != nil {
				return nil, fmt.Errorf("env: invalid pythonPath %q: %w", p, err)
			}
			abs := cleanGen
			if rel != "." {
				abs = filepath.Join(cleanGen, filepath.FromSlash(rel))
			}
			if _, ok := seen[abs]; ok {
				continue
			}
			seen[abs] = struct{}{}
			resolved = append(resolved, abs)
		}
		if len(resolved) > 0 {
			overrides = append(overrides, "PYTHONPATH="+strings.Join(resolved, string(os.PathListSeparator)))
		}
	}
	return overrides, nil
}

// EnsureNode materializes tree in a private staging directory, runs install
// via reaper.RunStep, preserves root node_modules and any workspace member
// <member>/node_modules along with relative workspace-link metadata, and
// atomically promotes the result into <envsDir>/node-<depKey>.
func (m *Manager) EnsureNode(ctx context.Context, depKey string, tree runtimecontract.TreeManifest, install []string, members []string, baseEnv []string, out io.Writer) (string, error) {
	if m.cas == nil {
		return "", errors.New("env: nil cas store")
	}
	if len(install) == 0 {
		return "", errors.New("env: empty node install command")
	}
	key, err := sanitizeDepKey(depKey)
	if err != nil {
		return "", err
	}
	cleanMembers, err := normalizeMembers(members)
	if err != nil {
		return "", err
	}

	unlock := m.lockKey("node-" + key)
	defer unlock()

	finalDir := filepath.Join(m.envsDir, "node-"+key)
	if isDir(filepath.Join(finalDir, "root", "node_modules")) {
		return finalDir, nil
	}

	if err := os.MkdirAll(m.envsDir, 0o755); err != nil {
		return "", fmt.Errorf("env: mkdir envs dir: %w", err)
	}
	stageDir, err := os.MkdirTemp(m.envsDir, ".stage-node-*")
	if err != nil {
		return "", fmt.Errorf("env: create node stage dir: %w", err)
	}
	defer func() { _ = removeAllForce(stageDir) }()

	if err := m.cas.Materialize(stageDir, tree); err != nil {
		return "", fmt.Errorf("env: materialize node stage: %w", err)
	}

	stepEnv := prepareStepEnv(baseEnv, nil, nil)
	if err := reaper.RunStep(ctx, m.reaperExe, stageDir, install, stepEnv, out, defaultStepGrace); err != nil {
		return "", err
	}

	meta, err := collectAndRewriteWorkspaceLinks(stageDir, cleanMembers)
	if err != nil {
		return "", fmt.Errorf("env: inspect workspace links: %w", err)
	}

	promoteDir := filepath.Join(stageDir, ".promote")
	rootDestParent := filepath.Join(promoteDir, "root")
	if err := os.MkdirAll(rootDestParent, 0o755); err != nil {
		return "", fmt.Errorf("env: mkdir promote root: %w", err)
	}

	stagedRootNM := filepath.Join(stageDir, "node_modules")
	if isDir(stagedRootNM) {
		if err := os.Rename(stagedRootNM, filepath.Join(rootDestParent, "node_modules")); err != nil {
			return "", fmt.Errorf("env: move root node_modules: %w", err)
		}
	} else {
		if err := os.MkdirAll(filepath.Join(rootDestParent, "node_modules"), 0o755); err != nil {
			return "", fmt.Errorf("env: mkdir empty root node_modules: %w", err)
		}
	}

	for _, member := range cleanMembers {
		stagedMemberNM := filepath.Join(stageDir, filepath.FromSlash(member), "node_modules")
		if !isDir(stagedMemberNM) {
			continue
		}
		memberDestParent := filepath.Join(promoteDir, "members", filepath.FromSlash(member))
		if err := os.MkdirAll(memberDestParent, 0o755); err != nil {
			return "", fmt.Errorf("env: mkdir promote member %s: %w", member, err)
		}
		if err := os.Rename(stagedMemberNM, filepath.Join(memberDestParent, "node_modules")); err != nil {
			return "", fmt.Errorf("env: move member %s node_modules: %w", member, err)
		}
	}

	if len(meta.Root) > 0 || len(meta.Members) > 0 {
		raw, err := json.MarshalIndent(meta, "", "  ")
		if err != nil {
			return "", fmt.Errorf("env: encode workspace metadata: %w", err)
		}
		if err := os.WriteFile(filepath.Join(promoteDir, workspaceMetaFile), raw, 0o644); err != nil {
			return "", fmt.Errorf("env: write workspace metadata: %w", err)
		}
	}

	if err := os.Rename(promoteDir, finalDir); err != nil {
		if isDir(filepath.Join(finalDir, "root", "node_modules")) {
			return finalDir, nil
		}
		return "", fmt.Errorf("env: promote node env: %w", err)
	}
	return finalDir, nil
}

type workspaceMeta struct {
	Root    map[string]string            `json:"root,omitempty"`
	Members map[string]map[string]string `json:"members,omitempty"`
}

func loadWorkspaceMeta(nodeEnvDir string) (workspaceMeta, error) {
	var meta workspaceMeta
	data, err := os.ReadFile(filepath.Join(nodeEnvDir, workspaceMetaFile))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return meta, nil
		}
		return meta, err
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return workspaceMeta{}, fmt.Errorf("env: parse %s: %w", workspaceMetaFile, err)
	}
	return meta, nil
}

func collectAndRewriteWorkspaceLinks(stageDir string, members []string) (workspaceMeta, error) {
	cleanStage := filepath.Clean(stageDir)
	evalStage, err := filepath.EvalSymlinks(cleanStage)
	if err != nil {
		evalStage = cleanStage
	}

	stageRoots := []string{cleanStage}
	if evalStage != cleanStage {
		stageRoots = append(stageRoots, evalStage)
	}

	meta := workspaceMeta{}
	scanNM := func(nmDir string) (map[string]string, error) {
		if !isDir(nmDir) {
			return nil, nil
		}
		links := make(map[string]string)

		inspectSymlink := func(dir, full, key string) error {
			rawTarget, err := os.Readlink(full)
			if err != nil {
				return err
			}
			absTarget := rawTarget
			if !filepath.IsAbs(rawTarget) {
				absTarget = filepath.Join(dir, rawTarget)
			}
			absTarget = filepath.Clean(absTarget)

			relFromStage, inStage := relInsideAny(stageRoots, absTarget)
			if !inStage {
				return nil
			}
			if filepath.IsAbs(rawTarget) {
				// Rewrite absolute stage-local symlink to a portable relative symlink.
				logicalTarget := filepath.Join(cleanStage, filepath.FromSlash(relFromStage))
				relTarget, relErr := filepath.Rel(dir, logicalTarget)
				if relErr == nil {
					if err := os.Remove(full); err != nil {
						if errors.Is(err, fs.ErrPermission) {
							_ = os.Chmod(dir, 0o755)
							err = os.Remove(full)
						}
						if err != nil {
							return err
						}
					}
					if err := os.Symlink(relTarget, full); err != nil {
						return err
					}
				}
			}
			if !pointsIntoNodeModules(relFromStage) {
				links[key] = relFromStage
			}
			return nil
		}

		// scanPackageDir inspects direct and @scope/* symlinks in a node_modules directory.
		scanPackageDir := func(dir, prefix string) error {
			entries, err := os.ReadDir(dir)
			if err != nil {
				return err
			}
			for _, ent := range entries {
				name := ent.Name()
				full := filepath.Join(dir, name)
				key := name
				if prefix != "" {
					key = prefix + "/" + name
				}
				if ent.Type()&fs.ModeSymlink != 0 {
					if err := inspectSymlink(dir, full, key); err != nil {
						return err
					}
					continue
				}
				if ent.IsDir() && strings.HasPrefix(name, "@") {
					scopeEntries, err := os.ReadDir(full)
					if err != nil {
						return err
					}
					for _, sub := range scopeEntries {
						if sub.Type()&fs.ModeSymlink == 0 {
							continue
						}
						subFull := filepath.Join(full, sub.Name())
						if err := inspectSymlink(full, subFull, key+"/"+sub.Name()); err != nil {
							return err
						}
					}
				}
			}
			return nil
		}

		if err := scanPackageDir(nmDir, ""); err != nil {
			return nil, err
		}

		pnpmDir := filepath.Join(nmDir, ".pnpm")
		if isDir(pnpmDir) {
			pnpmEntries, err := os.ReadDir(pnpmDir)
			if err != nil {
				return nil, err
			}
			for _, ent := range pnpmEntries {
				if !ent.IsDir() {
					continue
				}
				name := ent.Name()
				if name == "node_modules" {
					if err := scanPackageDir(filepath.Join(pnpmDir, "node_modules"), ".pnpm/node_modules"); err != nil {
						return nil, err
					}
					continue
				}
				nestedNM := filepath.Join(pnpmDir, name, "node_modules")
				if isDir(nestedNM) {
					if err := scanPackageDir(nestedNM, ".pnpm/"+name+"/node_modules"); err != nil {
						return nil, err
					}
				}
			}
		}

		if len(links) == 0 {
			return nil, nil
		}
		return links, nil
	}

	rootLinks, err := scanNM(filepath.Join(cleanStage, "node_modules"))
	if err != nil {
		return workspaceMeta{}, err
	}
	if len(rootLinks) > 0 {
		meta.Root = rootLinks
	}

	for _, member := range members {
		mLinks, err := scanNM(filepath.Join(cleanStage, filepath.FromSlash(member), "node_modules"))
		if err != nil {
			return workspaceMeta{}, err
		}
		if len(mLinks) > 0 {
			if meta.Members == nil {
				meta.Members = make(map[string]map[string]string)
			}
			meta.Members[member] = mLinks
		}
	}
	return meta, nil
}

func relInsideAny(roots []string, absPath string) (relSlash string, ok bool) {
	for _, root := range roots {
		rel, err := filepath.Rel(root, absPath)
		if err != nil {
			continue
		}
		slash := filepath.ToSlash(rel)
		if slash != "." && slash != ".." && !strings.HasPrefix(slash, "../") {
			return slash, true
		}
	}
	return "", false
}

func pointsIntoNodeModules(relSlash string) bool {
	if relSlash == "node_modules" || strings.HasPrefix(relSlash, "node_modules/") {
		return true
	}
	return strings.Contains("/"+relSlash+"/", "/node_modules/")
}

func rewriteVenvBinPaths(stageDir, stagedVenv, finalDir, finalVenv string) error {
	binDir := filepath.Join(stagedVenv, "bin")
	entries, err := os.ReadDir(binDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}

	// Collect both raw and symlink-resolved forms of stage paths (handles macOS /var -> /private/var).
	oldVenvPaths := uniqueNonEmpty(stagedVenv, evalPath(stagedVenv))
	oldStagePaths := uniqueNonEmpty(stageDir, evalPath(stageDir))

	for _, ent := range entries {
		full := filepath.Join(binDir, ent.Name())
		info, err := os.Lstat(full)
		if err != nil {
			return err
		}

		if info.Mode()&fs.ModeSymlink != 0 {
			target, err := os.Readlink(full)
			if err != nil {
				return err
			}
			updated := replacePrefix(target, oldVenvPaths, finalVenv)
			if updated == target {
				updated = replacePrefix(target, oldStagePaths, finalDir)
			}
			if updated != target {
				if err := os.Remove(full); err != nil {
					return err
				}
				if err := os.Symlink(updated, full); err != nil {
					return err
				}
			}
			continue
		}

		if !info.Mode().IsRegular() {
			continue
		}
		data, err := os.ReadFile(full)
		if err != nil {
			return err
		}
		isShebang := bytes.HasPrefix(data, []byte("#!"))
		isActivate := strings.HasPrefix(ent.Name(), "activate")
		if !isShebang && !isActivate {
			continue
		}

		updated := data
		if isShebang {
			// Rewrite within the shebang header (covers direct #!<venv>/bin/python
			// as well as #!/bin/sh\n'''exec' '<venv>/bin/python' ... long-path wrappers).
			hdrLen := len(updated)
			if hdrLen > 1024 {
				hdrLen = 1024
			}
			hdr := updated[:hdrLen]
			replaced := hdr
			for _, old := range oldVenvPaths {
				replaced = bytes.ReplaceAll(replaced, []byte(old), []byte(finalVenv))
			}
			if !bytes.Equal(replaced, hdr) {
				updated = append(append([]byte(nil), replaced...), updated[hdrLen:]...)
				updated = wrapLongPythonShebang(updated, finalVenv)
			}
		}
		if isActivate {
			for _, old := range oldVenvPaths {
				updated = bytes.ReplaceAll(updated, []byte(old), []byte(finalVenv))
			}
		}

		if !bytes.Equal(updated, data) {
			if err := os.WriteFile(full, updated, info.Mode().Perm()); err != nil {
				return err
			}
		}
	}
	return nil
}

// wrapLongPythonShebang upgrades a rewritten direct "#!<finalVenv>/bin/python..."
// shebang to the standard pip/uv "/bin/sh" polyglot wrapper whenever the first
// line exceeds Linux's conservative 120-byte BINPRM_BUF_SIZE margin or contains whitespace.
func wrapLongPythonShebang(script []byte, finalVenv string) []byte {
	nl := bytes.IndexByte(script, '\n')
	if nl < 0 {
		return script
	}
	firstLine := string(script[:nl])
	if !strings.HasPrefix(firstLine, "#!") {
		return script
	}
	interpLine := strings.TrimSpace(firstLine[2:])
	if !strings.HasPrefix(interpLine, finalVenv+string(filepath.Separator)) {
		return script
	}
	if len(firstLine) <= 120 && !strings.ContainsAny(finalVenv, " \t") {
		return script
	}
	interp := interpLine
	restArgs := ""
	if idx := strings.IndexAny(interpLine[len(finalVenv):], " \t"); idx >= 0 {
		split := len(finalVenv) + idx
		interp = interpLine[:split]
		restArgs = strings.TrimSpace(interpLine[split:])
	}
	quotedInterp := "'" + strings.ReplaceAll(interp, "'", "'\"'\"'") + "'"
	execLine := "'''exec' " + quotedInterp
	if restArgs != "" {
		execLine += " " + restArgs
	}
	execLine += ` "$0" "$@"` + "\n' '''\n"
	header := "#!/bin/sh\n" + execLine
	out := make([]byte, 0, len(header)+len(script)-(nl+1))
	out = append(out, header...)
	out = append(out, script[nl+1:]...)
	return out
}

func evalPath(p string) string {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved
	}
	return p
}

func uniqueNonEmpty(vals ...string) []string {
	var out []string
	for _, v := range vals {
		if v == "" || slices.Contains(out, v) {
			continue
		}
		out = append(out, v)
	}
	return out
}

func replacePrefix(target string, oldPrefixes []string, newPrefix string) string {
	for _, old := range oldPrefixes {
		if target == old {
			return newPrefix
		}
		if strings.HasPrefix(target, old+string(filepath.Separator)) {
			return newPrefix + target[len(old):]
		}
	}
	return target
}

func prepareStepEnv(baseEnv []string, overrides map[string]string, unset []string) []string {
	src := baseEnv
	if len(src) == 0 {
		src = os.Environ()
	}
	unsetSet := make(map[string]struct{}, len(unset))
	for _, k := range unset {
		unsetSet[k] = struct{}{}
	}
	out := make([]string, 0, len(src)+len(overrides))
	for _, kv := range src {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			out = append(out, kv)
			continue
		}
		if _, drop := unsetSet[k]; drop {
			continue
		}
		if _, replaced := overrides[k]; replaced {
			continue
		}
		out = append(out, kv)
	}
	keys := make([]string, 0, len(overrides))
	for k := range overrides {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		out = append(out, k+"="+overrides[k])
	}
	return out
}

func sanitizeDepKey(depKey string) (string, error) {
	k := strings.TrimPrefix(strings.TrimSpace(depKey), "sha256:")
	if k == "" || k == "." || k == ".." {
		return "", fmt.Errorf("env: invalid depKey %q", depKey)
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		ok := (c >= '0' && c <= '9') ||
			(c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			c == '.' || c == '_' || c == '-'
		if !ok {
			return "", fmt.Errorf("env: invalid depKey %q", depKey)
		}
	}
	return k, nil
}

func normalizeMembers(members []string) ([]string, error) {
	if len(members) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(members))
	out := make([]string, 0, len(members))
	for _, m := range members {
		rel, err := cleanMemberOrDot(m)
		if err != nil {
			return nil, fmt.Errorf("env: invalid member %q: %w", m, err)
		}
		if rel == "." {
			continue
		}
		if _, dup := seen[rel]; dup {
			continue
		}
		seen[rel] = struct{}{}
		out = append(out, rel)
	}
	slices.Sort(out)
	return out, nil
}

func cleanMemberOrDot(p string) (string, error) {
	if p == "" || strings.ContainsRune(p, '\x00') || strings.ContainsRune(p, '\\') || strings.HasPrefix(p, "/") {
		return "", errors.New("must be a clean relative path")
	}
	c := path.Clean(p)
	if c == ".." || strings.HasPrefix(c, "../") {
		return "", errors.New("path escapes root")
	}
	return c, nil
}

func isDir(p string) bool {
	info, err := os.Stat(p)
	return err == nil && info.IsDir()
}

// removeAllForce removes path, making any read-only directories (such as 0555
// unpacked packages under non-root UID 10001) owner-writable before retrying.
func removeAllForce(path string) error {
	err := os.RemoveAll(path)
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	_ = filepath.WalkDir(path, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o700)
		}
		return nil
	})
	if err := os.RemoveAll(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}
