package cas

import (
	"crypto/sha256"
	"encoding/hex"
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
	"sync/atomic"

	"github.com/holon-sh/protocol/runtimecontract"
)

const (
	materializeWorkers = 4
	maxSymlinkHops     = 40
)

var syncTempSeq atomic.Uint64

// Materialize unpacks tree into dst using a kernel-confined os.Root handle and
// a 4-worker io.Copy pool (copy_file_range on Linux). CAS blobs are never
// hardlinked into dst so 0444 blobs cannot be poisoned by writable trees.
func (s *Store) Materialize(dst string, tree runtimecontract.TreeManifest) error {
	if err := tree.Validate(); err != nil {
		return err
	}
	entries, err := mergeAndValidateEntries(tree, nil)
	if err != nil {
		return err
	}

	type fileJob struct {
		rel      string
		blobPath string
		perm     fs.FileMode
	}
	type dirJob struct {
		rel  string
		perm fs.FileMode
	}
	type symJob struct {
		rel    string
		target string
	}

	parentDirs := make(map[string]fs.FileMode)
	var files []fileJob
	var syms []symJob

	for rel, e := range entries {
		if parent := path.Dir(rel); parent != "." {
			if _, ok := parentDirs[parent]; !ok {
				parentDirs[parent] = 0o755
			}
		}
		switch e.Kind {
		case runtimecontract.KindDir:
			parentDirs[rel] = e.NormalizedPerm()
		case runtimecontract.KindFile:
			bp, err := s.BlobPath(e.Digest)
			if err != nil {
				return fmt.Errorf("cas: %s: %w", rel, err)
			}
			files = append(files, fileJob{rel: rel, blobPath: bp, perm: e.NormalizedPerm()})
		case runtimecontract.KindSymlink:
			syms = append(syms, symJob{rel: rel, target: e.Target})
		}
	}

	dirs := make([]dirJob, 0, len(parentDirs))
	for rel, perm := range parentDirs {
		dirs = append(dirs, dirJob{rel: rel, perm: perm})
	}
	slices.SortFunc(dirs, func(a, b dirJob) int { return strings.Compare(a.rel, b.rel) })
	slices.SortFunc(files, func(a, b fileJob) int { return strings.Compare(a.rel, b.rel) })
	slices.SortFunc(syms, func(a, b symJob) int { return strings.Compare(a.rel, b.rel) })

	if err := os.MkdirAll(dst, 0o755); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: mkdir dst: %w", err))
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return wrapStorageErr(fmt.Errorf("cas: open root %s: %w", dst, err))
	}
	defer root.Close()

	for _, d := range dirs {
		if err := root.MkdirAll(d.rel, d.perm); err != nil {
			return wrapStorageErr(fmt.Errorf("cas: mkdir %s: %w", d.rel, err))
		}
	}

	if len(files) > 0 {
		workers := materializeWorkers
		if len(files) < workers {
			workers = len(files)
		}
		jobs := make(chan fileJob, len(files))
		for _, f := range files {
			jobs <- f
		}
		close(jobs)

		var firstErr error
		var errOnce sync.Once
		var failed atomic.Bool
		setErr := func(err error) {
			errOnce.Do(func() {
				firstErr = err
				failed.Store(true)
			})
		}

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for job := range jobs {
					if failed.Load() {
						return
					}
					if err := copyBlobExclusive(root, job.blobPath, job.rel, job.perm); err != nil {
						setErr(err)
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
	}

	// Create symlinks after regular files so file creation can never traverse
	// a newly materialized symlink.
	for _, sym := range syms {
		if err := root.Symlink(sym.target, sym.rel); err != nil {
			return wrapStorageErr(fmt.Errorf("cas: symlink %s: %w", sym.rel, err))
		}
	}
	return nil
}

// SyncDir incrementally synchronizes dst from prev to next under os.OpenRoot(dst),
// preserving top-level names listed in preserve (such as "node_modules" and "dist")
// and returning the sorted relative paths of all added, changed, or deleted entries.
func (s *Store) SyncDir(dst string, prev *runtimecontract.TreeManifest, next runtimecontract.TreeManifest, preserve map[string]bool) ([]string, error) {
	if err := next.Validate(); err != nil {
		return nil, err
	}
	nextMap, err := mergeAndValidateEntries(next, preserve)
	if err != nil {
		return nil, err
	}

	if err := os.MkdirAll(dst, 0o755); err != nil {
		return nil, wrapStorageErr(fmt.Errorf("cas: mkdir dst: %w", err))
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return nil, wrapStorageErr(fmt.Errorf("cas: open root %s: %w", dst, err))
	}
	defer root.Close()

	neededDirs := parentDirSet(nextMap)
	changedSet := make(map[string]struct{})
	toDelete := make(map[string]runtimecontract.FileKind)
	toWrite := make(map[string]runtimecontract.FileEntry)

	if prev != nil {
		prevMap, err := mergeAndValidateEntries(*prev, preserve)
		if err != nil {
			return nil, err
		}
		for rel, pe := range prevMap {
			ne, exists := nextMap[rel]
			if !exists {
				if pe.Kind == runtimecontract.KindDir && neededDirs[rel] {
					continue
				}
				toDelete[rel] = pe.Kind
				changedSet[rel] = struct{}{}
				continue
			}
			if pe.Kind != ne.Kind {
				toDelete[rel] = pe.Kind
				toWrite[rel] = ne
				changedSet[rel] = struct{}{}
				continue
			}
			if !sameFileEntry(pe, ne) {
				toWrite[rel] = ne
				changedSet[rel] = struct{}{}
			}
		}
		for rel, ne := range nextMap {
			if _, existed := prevMap[rel]; !existed {
				toWrite[rel] = ne
				changedSet[rel] = struct{}{}
			}
		}
	} else {
		diskEntries, err := scanRootEntries(root, preserve)
		if err != nil {
			return nil, err
		}
		for rel, de := range diskEntries {
			ne, exists := nextMap[rel]
			if !exists {
				if de.kind == runtimecontract.KindDir && neededDirs[rel] {
					continue
				}
				toDelete[rel] = de.kind
				changedSet[rel] = struct{}{}
				continue
			}
			if de.kind != ne.Kind {
				toDelete[rel] = de.kind
				toWrite[rel] = ne
				changedSet[rel] = struct{}{}
				continue
			}
			matches, err := diskEntryMatches(root, rel, de, ne)
			if err != nil {
				return nil, err
			}
			if !matches {
				toWrite[rel] = ne
				changedSet[rel] = struct{}{}
			}
		}
		for rel, ne := range nextMap {
			if _, exists := diskEntries[rel]; !exists {
				toWrite[rel] = ne
				changedSet[rel] = struct{}{}
			}
		}
	}

	// Phase 1: delete removed or kind-changed entries (files/symlinks first, then dirs deepest-first).
	var delNonDirs, delDirs []string
	for rel, kind := range toDelete {
		if kind == runtimecontract.KindDir {
			delDirs = append(delDirs, rel)
		} else {
			delNonDirs = append(delNonDirs, rel)
		}
	}
	slices.Sort(delNonDirs)
	for _, rel := range delNonDirs {
		if err := removeEntry(root, rel); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(delDirs, func(a, b string) int {
		da, db := strings.Count(a, "/"), strings.Count(b, "/")
		if da != db {
			return db - da
		}
		return strings.Compare(b, a)
	})
	for _, rel := range delDirs {
		if err := root.RemoveAll(rel); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, wrapStorageErr(fmt.Errorf("cas: remove dir %s: %w", rel, err))
		}
	}

	// Clean up empty intermediate parent directories left behind by deletions.
	for _, rel := range delNonDirs {
		pruneEmptyParents(root, path.Dir(rel), neededDirs, nextMap, preserve)
	}
	for _, rel := range delDirs {
		pruneEmptyParents(root, path.Dir(rel), neededDirs, nextMap, preserve)
	}

	// Phase 2: write added/changed entries (dirs, then atomic files, then atomic symlinks).
	var writeDirs, writeFiles, writeSyms []string
	for rel, e := range toWrite {
		switch e.Kind {
		case runtimecontract.KindDir:
			writeDirs = append(writeDirs, rel)
		case runtimecontract.KindFile:
			writeFiles = append(writeFiles, rel)
		case runtimecontract.KindSymlink:
			writeSyms = append(writeSyms, rel)
		}
	}
	slices.Sort(writeDirs)
	slices.Sort(writeFiles)
	slices.Sort(writeSyms)

	for _, rel := range writeDirs {
		e := toWrite[rel]
		if err := ensureParentDirs(root, path.Dir(rel)); err != nil {
			return nil, err
		}
		if info, err := root.Lstat(rel); err == nil && !info.IsDir() {
			if err := root.Remove(rel); err != nil {
				return nil, wrapStorageErr(fmt.Errorf("cas: clear conflicting %s: %w", rel, err))
			}
		}
		if err := root.MkdirAll(rel, e.NormalizedPerm()); err != nil {
			return nil, wrapStorageErr(fmt.Errorf("cas: mkdir %s: %w", rel, err))
		}
		if err := root.Chmod(rel, e.NormalizedPerm()); err != nil {
			return nil, wrapStorageErr(fmt.Errorf("cas: chmod %s: %w", rel, err))
		}
	}

	for _, rel := range writeFiles {
		e := toWrite[rel]
		bp, err := s.BlobPath(e.Digest)
		if err != nil {
			return nil, fmt.Errorf("cas: %s: %w", rel, err)
		}
		if err := ensureParentDirs(root, path.Dir(rel)); err != nil {
			return nil, err
		}
		if err := writeFileAtomic(root, bp, rel, e.NormalizedPerm()); err != nil {
			return nil, err
		}
	}

	for _, rel := range writeSyms {
		e := toWrite[rel]
		if err := ensureParentDirs(root, path.Dir(rel)); err != nil {
			return nil, err
		}
		if err := writeSymlinkAtomic(root, e.Target, rel); err != nil {
			return nil, err
		}
	}

	changed := make([]string, 0, len(changedSet))
	for rel := range changedSet {
		changed = append(changed, rel)
	}
	slices.Sort(changed)
	return changed, nil
}

func copyBlobExclusive(root *os.Root, blobPath, rel string, perm fs.FileMode) error {
	src, err := os.Open(blobPath)
	if err != nil {
		return fmt.Errorf("cas: open blob for %s: %w", rel, err)
	}
	defer src.Close()

	dst, err := root.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return wrapStorageErr(fmt.Errorf("cas: create %s: %w", rel, err))
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		_ = root.Remove(rel)
		return wrapStorageErr(fmt.Errorf("cas: copy %s: %w", rel, err))
	}
	if err := dst.Chmod(perm); err != nil {
		_ = dst.Close()
		_ = root.Remove(rel)
		return wrapStorageErr(fmt.Errorf("cas: chmod %s: %w", rel, err))
	}
	if err := dst.Close(); err != nil {
		_ = root.Remove(rel)
		return wrapStorageErr(fmt.Errorf("cas: close %s: %w", rel, err))
	}
	return nil
}

func writeFileAtomic(root *os.Root, blobPath, rel string, perm fs.FileMode) error {
	if info, err := root.Lstat(rel); err == nil && info.IsDir() {
		if err := root.RemoveAll(rel); err != nil {
			return wrapStorageErr(fmt.Errorf("cas: replace dir %s: %w", rel, err))
		}
	}

	src, err := os.Open(blobPath)
	if err != nil {
		return fmt.Errorf("cas: open blob for %s: %w", rel, err)
	}
	defer src.Close()

	tmpRel := tempRelPath(rel)
	dst, err := root.OpenFile(tmpRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return wrapStorageErr(fmt.Errorf("cas: create temp %s: %w", tmpRel, err))
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = root.Remove(tmpRel)
		}
	}()

	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		return wrapStorageErr(fmt.Errorf("cas: copy %s: %w", rel, err))
	}
	if err := dst.Chmod(perm); err != nil {
		_ = dst.Close()
		return wrapStorageErr(fmt.Errorf("cas: chmod %s: %w", rel, err))
	}
	if err := dst.Close(); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: close %s: %w", rel, err))
	}
	if err := root.Rename(tmpRel, rel); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: rename %s: %w", rel, err))
	}
	cleanup = false
	return nil
}

func writeSymlinkAtomic(root *os.Root, target, rel string) error {
	if info, err := root.Lstat(rel); err == nil && info.IsDir() {
		if err := root.RemoveAll(rel); err != nil {
			return wrapStorageErr(fmt.Errorf("cas: replace dir %s: %w", rel, err))
		}
	}
	tmpRel := tempRelPath(rel)
	if err := root.Symlink(target, tmpRel); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: symlink temp %s: %w", tmpRel, err))
	}
	if err := root.Rename(tmpRel, rel); err != nil {
		_ = root.Remove(tmpRel)
		return wrapStorageErr(fmt.Errorf("cas: rename symlink %s: %w", rel, err))
	}
	return nil
}

func tempRelPath(rel string) string {
	seq := syncTempSeq.Add(1)
	name := fmt.Sprintf(".holon-sync-%d-%d.tmp", os.Getpid(), seq)
	parent := path.Dir(rel)
	if parent == "." {
		return name
	}
	return path.Join(parent, name)
}

func ensureParentDirs(root *os.Root, dir string) error {
	if dir == "." || dir == "" {
		return nil
	}
	// If any ancestor component currently exists as a non-directory, remove it first.
	parts := strings.Split(dir, "/")
	cur := ""
	for _, part := range parts {
		if cur == "" {
			cur = part
		} else {
			cur += "/" + part
		}
		if info, err := root.Lstat(cur); err == nil && !info.IsDir() {
			if err := root.Remove(cur); err != nil {
				return wrapStorageErr(fmt.Errorf("cas: clear ancestor %s: %w", cur, err))
			}
		}
	}
	if err := root.MkdirAll(dir, 0o755); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: mkdir %s: %w", dir, err))
	}
	return nil
}

func removeEntry(root *os.Root, rel string) error {
	err := root.Remove(rel)
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if info, statErr := root.Lstat(rel); statErr == nil && info.IsDir() {
		return wrapStorageErr(root.RemoveAll(rel))
	}
	return wrapStorageErr(fmt.Errorf("cas: remove %s: %w", rel, err))
}

func pruneEmptyParents(root *os.Root, dir string, neededDirs map[string]bool, nextMap map[string]runtimecontract.FileEntry, preserve map[string]bool) {
	for dir != "." && dir != "" {
		if neededDirs[dir] || isPreserved(dir, preserve) {
			return
		}
		if _, ok := nextMap[dir]; ok {
			return
		}
		if err := root.Remove(dir); err != nil {
			return
		}
		dir = path.Dir(dir)
	}
}

func mergeAndValidateEntries(tree runtimecontract.TreeManifest, preserve map[string]bool) (map[string]runtimecontract.FileEntry, error) {
	out := make(map[string]runtimecontract.FileEntry, len(tree.Files)+len(tree.Generated))
	addMap := func(m map[string]runtimecontract.FileEntry) error {
		for rel, e := range m {
			if err := validateRelPath(rel); err != nil {
				return err
			}
			if isPreserved(rel, preserve) {
				continue
			}
			switch e.Kind {
			case runtimecontract.KindFile:
				if _, err := parseSHA256Digest(e.Digest); err != nil {
					return fmt.Errorf("cas: %s: %w", rel, err)
				}
			case runtimecontract.KindDir:
			case runtimecontract.KindSymlink:
				if err := validateRelativeSymlink(rel, e.Target); err != nil {
					return err
				}
			default:
				return fmt.Errorf("cas: %s: unsupported kind %d", rel, e.Kind)
			}
			out[rel] = e
		}
		return nil
	}
	if err := addMap(tree.Files); err != nil {
		return nil, err
	}
	if err := addMap(tree.Generated); err != nil {
		return nil, err
	}
	if err := validateSymlinkChains(out); err != nil {
		return nil, err
	}
	return out, nil
}

func validateSymlinkChains(entries map[string]runtimecontract.FileEntry) error {
	var syms []string
	for rel, e := range entries {
		if e.Kind == runtimecontract.KindSymlink {
			syms = append(syms, rel)
		}
	}
	if len(syms) == 0 {
		return nil
	}
	for rel := range entries {
		for d := path.Dir(rel); d != "." && d != ""; d = path.Dir(d) {
			if e, ok := entries[d]; ok && e.Kind == runtimecontract.KindSymlink {
				return fmt.Errorf("cas: path %q traverses symlink %q", rel, d)
			}
		}
	}
	slices.Sort(syms)
	for _, rel := range syms {
		if err := validateSymlinkChain(rel, entries[rel].Target, entries); err != nil {
			return err
		}
	}
	return nil
}

func validateSymlinkChain(linkPath, target string, entries map[string]runtimecontract.FileEntry) error {
	var stack []string
	if dir := path.Dir(linkPath); dir != "." {
		stack = strings.Split(dir, "/")
	}
	queue := strings.Split(target, "/")
	hops := 0

	for len(queue) > 0 {
		seg := queue[0]
		queue = queue[1:]
		switch seg {
		case "", ".":
			continue
		case "..":
			if len(stack) == 0 {
				return fmt.Errorf("cas: symlink %q target %q escapes root", linkPath, target)
			}
			stack = stack[:len(stack)-1]
			continue
		}

		candidate := seg
		if len(stack) > 0 {
			candidate = strings.Join(stack, "/") + "/" + seg
		}
		if e, ok := entries[candidate]; ok && e.Kind == runtimecontract.KindSymlink {
			hops++
			if hops > maxSymlinkHops {
				return fmt.Errorf("cas: symlink %q exceeds maximum symlink hops (%d)", linkPath, maxSymlinkHops)
			}
			if e.Target == "" || strings.HasPrefix(e.Target, "/") || filepath.IsAbs(e.Target) {
				return fmt.Errorf("cas: symlink %q traverses disallowed target %q", linkPath, e.Target)
			}
			queue = slices.Concat(strings.Split(e.Target, "/"), queue)
			continue
		}
		stack = append(stack, seg)
	}
	return nil
}

func validateRelPath(rel string) error {
	if rel == "" || strings.ContainsRune(rel, '\x00') || strings.ContainsRune(rel, '\\') {
		return fmt.Errorf("cas: invalid relative path %q", rel)
	}
	if strings.HasPrefix(rel, "/") || strings.HasSuffix(rel, "/") {
		return fmt.Errorf("cas: invalid relative path %q", rel)
	}
	if path.Clean(rel) != rel || rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
		return fmt.Errorf("cas: invalid relative path %q", rel)
	}
	return nil
}

func validateRelativeSymlink(linkPath, target string) error {
	if target == "" || strings.ContainsRune(target, '\x00') || strings.HasPrefix(target, "/") || filepath.IsAbs(target) {
		return fmt.Errorf("cas: symlink %q has disallowed target %q", linkPath, target)
	}
	resolved := path.Clean(path.Join(path.Dir(linkPath), target))
	if resolved == ".." || strings.HasPrefix(resolved, "../") {
		return fmt.Errorf("cas: symlink %q target %q escapes root", linkPath, target)
	}
	return nil
}

func isPreserved(rel string, preserve map[string]bool) bool {
	if len(preserve) == 0 {
		return false
	}
	if preserve[rel] {
		return true
	}
	top := rel
	if idx := strings.IndexByte(rel, '/'); idx >= 0 {
		top = rel[:idx]
	}
	if preserve[top] {
		return true
	}
	for p := range preserve {
		if strings.ContainsRune(p, '/') && strings.HasPrefix(rel, p+"/") {
			return true
		}
	}
	return false
}

func parentDirSet(entries map[string]runtimecontract.FileEntry) map[string]bool {
	dirs := make(map[string]bool)
	for rel := range entries {
		for d := path.Dir(rel); d != "." && d != ""; d = path.Dir(d) {
			if dirs[d] {
				break
			}
			dirs[d] = true
		}
	}
	return dirs
}

func sameFileEntry(a, b runtimecontract.FileEntry) bool {
	return a.Kind == b.Kind &&
		a.NormalizedPerm() == b.NormalizedPerm() &&
		a.Digest == b.Digest &&
		a.Target == b.Target
}

type diskEntry struct {
	kind runtimecontract.FileKind
	perm fs.FileMode
	size int64
}

func scanRootEntries(root *os.Root, preserve map[string]bool) (map[string]diskEntry, error) {
	out := make(map[string]diskEntry)
	var walk func(dir string) error
	walk = func(dir string) error {
		f, err := root.Open(dir)
		if err != nil {
			return fmt.Errorf("cas: open dir %s: %w", dir, err)
		}
		entries, readErr := f.ReadDir(-1)
		_ = f.Close()
		if readErr != nil {
			return fmt.Errorf("cas: readdir %s: %w", dir, readErr)
		}
		for _, ent := range entries {
			name := ent.Name()
			rel := name
			if dir != "." {
				rel = dir + "/" + name
			}
			if isPreserved(rel, preserve) {
				continue
			}
			if strings.HasPrefix(name, ".holon-sync-") && strings.HasSuffix(name, ".tmp") {
				_ = root.Remove(rel)
				continue
			}
			info, err := root.Lstat(rel)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					continue
				}
				return err
			}
			mode := info.Mode()
			switch {
			case mode&fs.ModeSymlink != 0:
				out[rel] = diskEntry{kind: runtimecontract.KindSymlink}
			case info.IsDir():
				out[rel] = diskEntry{kind: runtimecontract.KindDir, perm: mode.Perm()}
				if err := walk(rel); err != nil {
					return err
				}
			default:
				out[rel] = diskEntry{kind: runtimecontract.KindFile, perm: mode.Perm(), size: info.Size()}
			}
		}
		return nil
	}
	if err := walk("."); err != nil {
		return nil, err
	}
	return out, nil
}

func diskEntryMatches(root *os.Root, rel string, de diskEntry, want runtimecontract.FileEntry) (bool, error) {
	switch want.Kind {
	case runtimecontract.KindDir:
		return de.perm == want.NormalizedPerm(), nil
	case runtimecontract.KindSymlink:
		target, err := root.Readlink(rel)
		if err != nil {
			return false, err
		}
		return target == want.Target, nil
	case runtimecontract.KindFile:
		if de.perm != want.NormalizedPerm() {
			return false, nil
		}
		if want.Size > 0 && de.size != want.Size {
			return false, nil
		}
		f, err := root.Open(rel)
		if err != nil {
			return false, err
		}
		defer f.Close()
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			return false, err
		}
		got := "sha256:" + hex.EncodeToString(h.Sum(nil))
		return got == want.Digest, nil
	default:
		return false, nil
	}
}
