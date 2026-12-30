package host

import (
	"cmp"
	"os"
	"path/filepath"
	"syscall"
)

const goSeedEnv = "HOLON_GO_SEED"

func seedGoCache(root string) {
	seed := os.Getenv(goSeedEnv)
	if !filepath.IsAbs(seed) {
		return
	}
	seedTree(filepath.Join(seed, "mod"), cmp.Or(os.Getenv("GOMODCACHE"), filepath.Join(root, "cache", "go")))
	seedTree(filepath.Join(seed, "build"), filepath.Join(root, "cache", "go-build"))
}

func seedTree(src, dst string) {
	dst = filepath.Clean(dst)
	if !filepath.IsAbs(dst) || len(readDir(dst)) > 0 {
		return
	}
	stage := filepath.Join(filepath.Dir(dst), "."+filepath.Base(dst)+".seed")
	_ = os.RemoveAll(stage)
	if os.CopyFS(stage, os.DirFS(src)) == nil {
		_ = syscall.Rmdir(dst) // os.Rename does not replace an empty directory
		_ = os.Rename(stage, dst)
	}
	_ = os.RemoveAll(stage)
}
