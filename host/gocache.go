package host

import (
	"cmp"
	"os"
	"path/filepath"
	"syscall"
)

func goCacheDirs(root string) (mod, build string) {
	return cmp.Or(os.Getenv("GOMODCACHE"), filepath.Join(root, "cache", "go")), filepath.Join(root, "cache", "go-build")
}

func seedGoCache(root string) {
	seed := os.Getenv("HOLON_GO_SEED")
	if !filepath.IsAbs(seed) {
		return
	}
	mod, build := goCacheDirs(root)
	seedTree(filepath.Join(seed, "mod"), mod)
	seedTree(filepath.Join(seed, "build"), build)
}

func seedTree(src, dst string) {
	if len(readDir(dst)) > 0 {
		return
	}
	stage := filepath.Clean(dst) + ".seed"
	_ = os.RemoveAll(stage)
	if os.CopyFS(stage, os.DirFS(src)) == nil {
		_ = syscall.Rename(stage, dst) // os.Rename does not replace an empty directory
	}
	_ = os.RemoveAll(stage)
}
