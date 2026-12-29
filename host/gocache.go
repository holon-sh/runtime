package host

import (
	"errors"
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
	cachePrefix := "cache" + string(filepath.Separator)
	seedTree(filepath.Join(root, "mod"), os.Getenv("GOMODCACHE"), func(rel string, _ fs.DirEntry) bool {
		return !strings.HasPrefix(rel, cachePrefix)
	})
	buildDst := os.Getenv("GOCACHE")
	if seedTree(filepath.Join(root, "build"), buildDst, func(_ string, entry fs.DirEntry) bool {
		return strings.HasSuffix(entry.Name(), "-d")
	}) {
		if f, err := os.OpenFile(filepath.Join(buildDst, "trim.txt"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644); err == nil {
			_, _ = f.Write(strconv.AppendInt(nil, time.Now().Unix(), 10))
			_ = f.Close()
		}
	}
}

func seedTree(src, dst string, link func(rel string, entry fs.DirEntry) bool) bool {
	if !filepath.IsAbs(dst) || os.MkdirAll(dst, 0o755) != nil {
		return false
	}
	return filepath.WalkDir(src, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == src {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			_ = os.MkdirAll(target, 0o755)
			return nil
		}
		if link(rel, entry) {
			_ = os.Symlink(path, target)
			return nil
		}
		if _, err := os.Lstat(target); err == nil {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		tmp, err := os.CreateTemp(filepath.Dir(target), ".seed-*")
		if err != nil {
			return nil
		}
		_, err = tmp.Write(data)
		if errors.Join(err, tmp.Chmod(0o644), tmp.Close()) != nil || os.Rename(tmp.Name(), target) != nil {
			_ = os.Remove(tmp.Name())
		}
		return nil
	}) == nil
}
