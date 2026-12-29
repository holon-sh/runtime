package env

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

const nodeEnvMarkerFile = ".holon-env"

var cloneTempSeq atomic.Uint64

// AttachNodeShallow attaches an immutable node environment into genDir using a
// real node_modules shell directory (~0.3ms): .pnpm and 3rd-party packages
// symlink into nodeEnvDir while workspace package links point directly at
// <genDir>/<member> so edits in genDir take effect immediately.
func (m *Manager) AttachNodeShallow(genDir, nodeEnvDir string, members []string) error {
	if strings.TrimSpace(genDir) == "" || strings.TrimSpace(nodeEnvDir) == "" {
		return errors.New("env: empty genDir or nodeEnvDir")
	}
	cleanGen := filepath.Clean(genDir)
	cleanEnv := filepath.Clean(nodeEnvDir)
	cleanMembers, err := normalizeMembers(members)
	if err != nil {
		return err
	}

	rootSrc := filepath.Join(cleanEnv, "root", "node_modules")
	if !isDir(rootSrc) {
		return fmt.Errorf("env: node_modules not found at %s", rootSrc)
	}
	meta, err := loadWorkspaceMeta(cleanEnv)
	if err != nil {
		return err
	}

	if err := attachShallowTree(cleanGen, rootSrc, filepath.Join(cleanGen, "node_modules"), meta.Root); err != nil {
		return err
	}

	for _, member := range cleanMembers {
		memberSrc := filepath.Join(cleanEnv, "members", filepath.FromSlash(member), "node_modules")
		if !isDir(memberSrc) {
			continue
		}
		memberDst := filepath.Join(cleanGen, filepath.FromSlash(member), "node_modules")
		if err := attachShallowTree(cleanGen, memberSrc, memberDst, meta.Members[member]); err != nil {
			return err
		}
	}
	return nil
}

func attachShallowTree(projectDir, srcNM, dstNM string, wsLinks map[string]string) error {
	if err := removeAllForce(dstNM); err != nil {
		return fmt.Errorf("env: remove existing %s: %w", dstNM, err)
	}
	if err := os.MkdirAll(dstNM, 0o755); err != nil {
		return fmt.Errorf("env: mkdir %s: %w", dstNM, err)
	}

	var populate func(srcDir, dstDir, prefix string) error
	populate = func(srcDir, dstDir, prefix string) error {
		entries, err := os.ReadDir(srcDir)
		if err != nil {
			return err
		}
		for _, ent := range entries {
			name := ent.Name()
			key := name
			if prefix != "" {
				key = prefix + "/" + name
			}
			srcPath := filepath.Join(srcDir, name)
			dstPath := filepath.Join(dstDir, name)

			if targetRel, isWS := wsLinks[key]; isWS {
				relTarget, err := filepath.Rel(dstDir, filepath.Join(projectDir, filepath.FromSlash(targetRel)))
				if err != nil {
					return err
				}
				if err := os.Symlink(relTarget, dstPath); err != nil {
					return err
				}
				continue
			}

			if ent.Type()&fs.ModeSymlink != 0 {
				target, err := os.Readlink(srcPath)
				if err != nil {
					return err
				}
				if err := os.Symlink(target, dstPath); err != nil {
					return err
				}
				continue
			}

			if ent.IsDir() {
				switch {
				case prefix == "" && name == ".bin":
					if err := copyBinDirShallow(srcPath, dstPath); err != nil {
						return err
					}
				case (prefix == "" && strings.HasPrefix(name, "@")) ||
					hasNestedWSLink(wsLinks, key) ||
					(isPnpmPackageNM(prefix) && strings.HasPrefix(name, "@") && !strings.Contains(prefix, "/node_modules/@")):
					if err := os.MkdirAll(dstPath, 0o755); err != nil {
						return err
					}
					if err := populate(srcPath, dstPath, key); err != nil {
						return err
					}
				case isPnpmPackageNM(prefix):
					if err := cloneDirHardlinks(projectDir, srcPath, dstPath, dstPath, nil); err != nil {
						return err
					}
				default:
					if err := os.Symlink(srcPath, dstPath); err != nil {
						return err
					}
				}
				continue
			}

			if err := linkOrCopyPath(srcPath, dstPath); err != nil {
				return err
			}
		}
		return nil
	}

	return populate(srcNM, dstNM, "")
}

func hasNestedWSLink(wsLinks map[string]string, dirKey string) bool {
	prefix := dirKey + "/"
	for k := range wsLinks {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	return false
}

// isPnpmPackageNM reports whether prefix is inside a pnpm virtual store entry's
// node_modules (".pnpm/<entry>/node_modules" or ".pnpm/<entry>/node_modules/@scope"),
// excluding the hoisted ".pnpm/node_modules" directory.
func isPnpmPackageNM(prefix string) bool {
	rest, ok := strings.CutPrefix(prefix, ".pnpm/")
	if !ok || strings.HasPrefix(rest, "node_modules") {
		return false
	}
	_, after, hasNM := strings.Cut(rest, "/node_modules")
	return hasNM && (after == "" || strings.HasPrefix(after, "/@"))
}

func copyBinDirShallow(srcBin, dstBin string) error {
	if err := os.MkdirAll(dstBin, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(srcBin)
	if err != nil {
		return err
	}
	for _, ent := range entries {
		srcPath := filepath.Join(srcBin, ent.Name())
		dstPath := filepath.Join(dstBin, ent.Name())
		if ent.Type()&fs.ModeSymlink != 0 {
			target, err := os.Readlink(srcPath)
			if err != nil {
				return err
			}
			if err := os.Symlink(target, dstPath); err != nil {
				return err
			}
			continue
		}
		if ent.IsDir() {
			if err := os.Symlink(srcPath, dstPath); err != nil {
				return err
			}
			continue
		}
		if err := linkOrCopyPath(srcPath, dstPath); err != nil {
			return err
		}
	}
	return nil
}

// CloneNodeHardlinks materializes real node_modules trees inside pageDir by
// hardlinking regular files via unix.Linkat (falling back to copy on EXDEV)
// and recreating relative/workspace symlinks so realpath stays under pageDir
// (satisfying Vite fs.allow). When <pageDir>/node_modules/.holon-env already
// matches nodeEnvDir, CloneNodeHardlinks returns immediately with no work.
func (m *Manager) CloneNodeHardlinks(pageDir, nodeEnvDir string, members []string) error {
	if strings.TrimSpace(pageDir) == "" || strings.TrimSpace(nodeEnvDir) == "" {
		return errors.New("env: empty pageDir or nodeEnvDir")
	}
	cleanPage := filepath.Clean(pageDir)
	cleanEnv := filepath.Clean(nodeEnvDir)
	cleanMembers, err := normalizeMembers(members)
	if err != nil {
		return err
	}

	markerPath := filepath.Join(cleanPage, "node_modules", nodeEnvMarkerFile)
	if data, err := os.ReadFile(markerPath); err == nil && strings.TrimSpace(string(data)) == cleanEnv {
		allMembersPresent := true
		for _, member := range cleanMembers {
			memberSrc := filepath.Join(cleanEnv, "members", filepath.FromSlash(member), "node_modules")
			memberDst := filepath.Join(cleanPage, filepath.FromSlash(member), "node_modules")
			if isDir(memberSrc) && !isDir(memberDst) {
				allMembersPresent = false
				break
			}
		}
		if allMembersPresent {
			return nil
		}
	}

	rootSrc := filepath.Join(cleanEnv, "root", "node_modules")
	if !isDir(rootSrc) {
		return fmt.Errorf("env: node_modules not found at %s", rootSrc)
	}
	meta, err := loadWorkspaceMeta(cleanEnv)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(cleanPage, 0o755); err != nil {
		return fmt.Errorf("env: mkdir pageDir: %w", err)
	}

	cleanStaleTempDirs(cleanPage)

	// Swap workspace member node_modules first so the root .holon-env marker
	// is only promoted after every member tree is in place.
	for _, member := range cleanMembers {
		memberParent := filepath.Join(cleanPage, filepath.FromSlash(member))
		memberDst := filepath.Join(memberParent, "node_modules")
		memberSrc := filepath.Join(cleanEnv, "members", filepath.FromSlash(member), "node_modules")
		if !isDir(memberSrc) {
			if err := removeAllForce(memberDst); err != nil {
				return fmt.Errorf("env: remove stale member node_modules %s: %w", member, err)
			}
			continue
		}
		if err := os.MkdirAll(memberParent, 0o755); err != nil {
			return fmt.Errorf("env: mkdir member parent %s: %w", member, err)
		}
		cleanStaleTempDirs(memberParent)
		tmpMember := filepath.Join(memberParent, fmt.Sprintf(".node_modules.tmp-%d-%d", os.Getpid(), cloneTempSeq.Add(1)))
		if err := cloneDirHardlinks(cleanPage, memberSrc, tmpMember, memberDst, meta.Members[member]); err != nil {
			_ = removeAllForce(tmpMember)
			return fmt.Errorf("env: clone member %s node_modules: %w", member, err)
		}
		if err := swapDir(tmpMember, memberDst); err != nil {
			_ = removeAllForce(tmpMember)
			return fmt.Errorf("env: swap member %s node_modules: %w", member, err)
		}
	}

	rootDst := filepath.Join(cleanPage, "node_modules")
	tmpRoot := filepath.Join(cleanPage, fmt.Sprintf(".node_modules.tmp-%d-%d", os.Getpid(), cloneTempSeq.Add(1)))
	if err := cloneDirHardlinks(cleanPage, rootSrc, tmpRoot, rootDst, meta.Root); err != nil {
		_ = removeAllForce(tmpRoot)
		return fmt.Errorf("env: clone root node_modules: %w", err)
	}
	if err := os.WriteFile(filepath.Join(tmpRoot, nodeEnvMarkerFile), []byte(cleanEnv+"\n"), 0o644); err != nil {
		_ = removeAllForce(tmpRoot)
		return fmt.Errorf("env: write %s: %w", nodeEnvMarkerFile, err)
	}
	if err := swapDir(tmpRoot, rootDst); err != nil {
		_ = removeAllForce(tmpRoot)
		return fmt.Errorf("env: swap root node_modules: %w", err)
	}
	return nil
}

func cloneDirHardlinks(projectDir, srcNM, tmpDstNM, logicalDstNM string, wsLinks map[string]string) error {
	if err := os.MkdirAll(tmpDstNM, 0o755); err != nil {
		return err
	}
	dstRoot, err := os.OpenRoot(tmpDstNM)
	if err != nil {
		return err
	}
	defer dstRoot.Close()

	var walk func(srcDir, relDir string) error
	walk = func(srcDir, relDir string) error {
		entries, err := os.ReadDir(srcDir)
		if err != nil {
			return err
		}

		openRel := "."
		if relDir != "" {
			openRel = relDir
		}
		dirFile, err := dstRoot.Open(openRel)
		if err != nil {
			return err
		}

		type subDir struct {
			src string
			rel string
		}
		var subDirs []subDir

		for _, ent := range entries {
			name := ent.Name()
			if relDir == "" && name == nodeEnvMarkerFile {
				continue
			}
			srcPath := filepath.Join(srcDir, name)
			relSlash := name
			if relDir != "" {
				relSlash = relDir + "/" + name
			}

			if targetRel, isWS := wsLinks[relSlash]; isWS {
				logicalParent := filepath.Dir(filepath.Join(logicalDstNM, filepath.FromSlash(relSlash)))
				relTarget, err := filepath.Rel(logicalParent, filepath.Join(projectDir, filepath.FromSlash(targetRel)))
				if err != nil {
					_ = dirFile.Close()
					return err
				}
				if err := dstRoot.Symlink(relTarget, relSlash); err != nil {
					_ = dirFile.Close()
					return err
				}
				continue
			}

			if ent.Type()&fs.ModeSymlink != 0 {
				target, err := os.Readlink(srcPath)
				if err != nil {
					_ = dirFile.Close()
					return err
				}
				if err := dstRoot.Symlink(target, relSlash); err != nil {
					_ = dirFile.Close()
					return err
				}
				continue
			}

			if ent.IsDir() {
				info, err := ent.Info()
				if err != nil {
					_ = dirFile.Close()
					return err
				}
				perm := info.Mode().Perm()
				if perm == 0 {
					perm = 0o755
				}
				if err := dstRoot.Mkdir(relSlash, perm|0o700); err != nil {
					_ = dirFile.Close()
					return err
				}
				subDirs = append(subDirs, subDir{src: srcPath, rel: relSlash})
				continue
			}

			linkErr := unix.Linkat(unix.AT_FDCWD, srcPath, int(dirFile.Fd()), name, 0)
			runtime.KeepAlive(dirFile)
			if linkErr != nil {
				if errors.Is(linkErr, unix.EXDEV) || errors.Is(linkErr, unix.EMLINK) {
					info, infoErr := ent.Info()
					if infoErr != nil {
						_ = dirFile.Close()
						return infoErr
					}
					if err := copyFileIntoRoot(dstRoot, srcPath, relSlash, info.Mode().Perm()); err != nil {
						_ = dirFile.Close()
						return err
					}
					continue
				}
				_ = dirFile.Close()
				return fmt.Errorf("linkat %s -> %s: %w", srcPath, relSlash, linkErr)
			}
		}

		if err := dirFile.Close(); err != nil {
			return err
		}
		for _, sub := range subDirs {
			if err := walk(sub.src, sub.rel); err != nil {
				return err
			}
		}
		return nil
	}

	return walk(srcNM, "")
}

func linkOrCopyPath(srcPath, dstPath string) error {
	dstDir := filepath.Dir(dstPath)
	dirFile, err := os.Open(dstDir)
	if err != nil {
		return err
	}
	defer dirFile.Close()

	linkErr := unix.Linkat(unix.AT_FDCWD, srcPath, int(dirFile.Fd()), filepath.Base(dstPath), 0)
	runtime.KeepAlive(dirFile)
	if linkErr == nil {
		return nil
	}
	if !errors.Is(linkErr, unix.EXDEV) && !errors.Is(linkErr, unix.EMLINK) {
		return fmt.Errorf("linkat %s -> %s: %w", srcPath, dstPath, linkErr)
	}
	info, err := os.Stat(srcPath)
	if err != nil {
		return err
	}
	return copyFilePlain(srcPath, dstPath, info.Mode().Perm())
}

func copyFileIntoRoot(root *os.Root, srcPath, relSlash string, perm fs.FileMode) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer src.Close()
	if perm == 0 {
		perm = 0o644
	}
	dst, err := root.OpenFile(relSlash, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		_ = root.Remove(relSlash)
		return err
	}
	if err := dst.Chmod(perm); err != nil {
		_ = dst.Close()
		_ = root.Remove(relSlash)
		return err
	}
	return dst.Close()
}

func copyFilePlain(srcPath, dstPath string, perm fs.FileMode) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer src.Close()
	if perm == 0 {
		perm = 0o644
	}
	dst, err := os.OpenFile(dstPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		_ = os.Remove(dstPath)
		return err
	}
	if err := dst.Chmod(perm); err != nil {
		_ = dst.Close()
		_ = os.Remove(dstPath)
		return err
	}
	return dst.Close()
}

func swapDir(tmpDir, dstDir string) error {
	_, statErr := os.Lstat(dstDir)
	if errors.Is(statErr, fs.ErrNotExist) {
		return os.Rename(tmpDir, dstDir)
	}
	if statErr != nil {
		return statErr
	}

	oldDir := filepath.Join(filepath.Dir(dstDir), fmt.Sprintf(".node_modules.old-%d-%d", os.Getpid(), cloneTempSeq.Add(1)))
	if err := os.Rename(dstDir, oldDir); err != nil {
		return err
	}
	if err := os.Rename(tmpDir, dstDir); err != nil {
		_ = os.Rename(oldDir, dstDir)
		return err
	}
	return removeAllForce(oldDir)
}

func cleanStaleTempDirs(parent string) {
	entries, err := os.ReadDir(parent)
	if err != nil {
		return
	}
	for _, ent := range entries {
		name := ent.Name()
		if strings.HasPrefix(name, ".node_modules.tmp-") || strings.HasPrefix(name, ".node_modules.old-") {
			_ = removeAllForce(filepath.Join(parent, name))
		}
	}
}
