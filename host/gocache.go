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
	seedTree(filepath.Join(root, "mod"), os.Getenv("GOMODCACHE"), func(rel string) bool {
		return !strings.HasPrefix(rel, "cache/")
	})
	buildDst := os.Getenv("GOCACHE")
	if seedTree(filepath.Join(root, "build"), buildDst, func(rel string) bool {
		return strings.HasSuffix(rel, "-d")
	}) {
		writeAtomic(filepath.Join(buildDst, "trim.txt"), strconv.AppendInt(nil, time.Now().Unix(), 10))
	}
}

func seedTree(src, dst string, link func(rel string) bool) bool {
	if !filepath.IsAbs(dst) || os.MkdirAll(dst, 0o755) != nil {
		return false
	}
	return filepath.WalkDir(src, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == src {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		switch {
		case entry.IsDir():
			_ = os.MkdirAll(target, 0o755)
		case link(rel):
			_ = os.Symlink(path, target)
		default:
			if _, err := os.Lstat(target); err != nil {
				if data, err := os.ReadFile(path); err == nil {
					writeAtomic(target, data)
				}
			}
		}
		return nil
	}) == nil
}

func writeAtomic(target string, data []byte) {
	if tmp, err := os.CreateTemp(filepath.Dir(target), ".seed-*"); err == nil {
		_, err = tmp.Write(data)
		if errors.Join(err, tmp.Chmod(0o644), tmp.Close()) != nil || os.Rename(tmp.Name(), target) != nil {
			_ = os.Remove(tmp.Name())
		}
	}
}
