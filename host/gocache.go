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

func seedGoCache() error {
	root := os.Getenv(goSeedEnv)
	if root == "" {
		return nil
	}
	cachePrefix := "cache" + string(filepath.Separator)
	modErr := seedTree(filepath.Join(root, "mod"), os.Getenv("GOMODCACHE"), func(rel string, entry fs.DirEntry) bool {
		return entry.IsDir() && strings.Contains(entry.Name(), "@") && !strings.HasPrefix(rel, cachePrefix)
	})
	buildDst := os.Getenv("GOCACHE")
	buildErr := seedTree(filepath.Join(root, "build"), buildDst, func(_ string, entry fs.DirEntry) bool {
		return !entry.IsDir() && strings.HasSuffix(entry.Name(), "-d")
	})
	var trimErr error
	if buildErr == nil && filepath.IsAbs(buildDst) {
		trim := filepath.Join(buildDst, "trim.txt")
		if _, err := os.Lstat(trim); errors.Is(err, fs.ErrNotExist) {
			trimErr = os.WriteFile(trim, strconv.AppendInt(nil, time.Now().Unix(), 10), 0o644)
		}
	}
	return errors.Join(modErr, buildErr, trimErr)
}

func seedTree(src, dst string, link func(rel string, entry fs.DirEntry) bool) error {
	if !filepath.IsAbs(dst) {
		return nil
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	return filepath.WalkDir(src, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == src {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if link(rel, entry) {
			if err := os.Symlink(path, target); err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			if entry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if entry.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if _, err := os.Lstat(target); err == nil {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
}
