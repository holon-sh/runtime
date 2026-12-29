package host

import (
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const goSeedEnv = "HOLON_GO_SEED"

func seedGoCache() {
	root := os.Getenv(goSeedEnv)
	if root == "" {
		return
	}
	seedTree(filepath.Join(root, "mod"), os.Getenv("GOMODCACHE"), func(entry fs.DirEntry) bool {
		return entry.IsDir() && strings.IndexByte(entry.Name(), '@') > 0
	})
	buildDst := os.Getenv("GOCACHE")
	if seedTree(filepath.Join(root, "build"), buildDst, func(entry fs.DirEntry) bool {
		return !entry.IsDir() && strings.HasSuffix(entry.Name(), "-d")
	}) {
		if f, err := os.OpenFile(filepath.Join(buildDst, "trim.txt"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644); err == nil {
			_, _ = f.Write(strconv.AppendInt(nil, time.Now().Unix(), 10))
			_ = f.Close()
		}
	}
}

func seedTree(src, dst string, link func(fs.DirEntry) bool) bool {
	if !filepath.IsAbs(dst) || os.MkdirAll(dst, 0o755) != nil {
		return false
	}
	return filepath.WalkDir(src, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == src {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if link(entry) {
			_ = os.Symlink(path, target)
			if entry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if entry.IsDir() {
			_ = os.MkdirAll(target, 0o755)
			return nil
		}
		if _, err := os.Lstat(target); err == nil {
			return nil
		}
		if data, err := os.ReadFile(path); err == nil {
			_ = os.WriteFile(target, data, 0o644)
		}
		return nil
	}) == nil
}
