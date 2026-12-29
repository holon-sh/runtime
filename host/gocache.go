package host

import (
	"cmp"
	"os"
	"path/filepath"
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
	if !filepath.IsAbs(dst) || !isDir(src) {
		return
	}
	if entries, err := os.ReadDir(dst); err == nil && len(entries) > 0 {
		return
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return
	}
	stage := filepath.Join(filepath.Dir(dst), "."+filepath.Base(dst)+".seed")
	_ = os.RemoveAll(stage)
	if err := os.CopyFS(stage, os.DirFS(src)); err != nil || os.Rename(stage, dst) != nil {
		_ = os.RemoveAll(stage)
	}
}
