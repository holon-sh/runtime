package cas_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/holon-sh/runtime/pkg/cas"
	"github.com/klauspost/compress/zstd"
)

func digestBytes(b []byte) string {
	s := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(s[:])
}

func putBlob(t *testing.T, store *cas.Store, content []byte) string {
	t.Helper()
	d := digestBytes(content)
	if err := store.Put(d, bytes.NewReader(content)); err != nil {
		t.Fatalf("Put(%s): %v", d, err)
	}
	return d
}

func TestPutHasOpenPutFrameAndMissing(t *testing.T) {
	store, err := cas.NewStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	payload := []byte("hello content-addressed store\n")
	digest := digestBytes(payload)

	// 1. Corrupt digest rejected before committing.
	if err := store.Put(digest, bytes.NewReader([]byte("corrupted"))); !errors.Is(err, cas.ErrDigestMismatch) {
		t.Fatalf("expected ErrDigestMismatch, got %v", err)
	}
	if store.Has(digest) {
		t.Fatal("Has returned true after rejected Put")
	}

	// 2. Valid Put stores 0444 blob.
	if err := store.Put(digest, bytes.NewReader(payload)); err != nil {
		t.Fatalf("Put valid: %v", err)
	}
	if !store.Has(digest) {
		t.Fatal("Has returned false after valid Put")
	}
	bp, err := store.BlobPath(digest)
	if err != nil {
		t.Fatalf("BlobPath: %v", err)
	}
	info, err := os.Stat(bp)
	if err != nil {
		t.Fatalf("Stat blob: %v", err)
	}
	if info.Mode().Perm() != 0o444 {
		t.Fatalf("blob perm = %o, want 0444", info.Mode().Perm())
	}

	rc, err := store.Open(digest)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Open got %q (%v), want %q", got, err, payload)
	}

	// 3. Duplicate Put with corrupt payload MUST still reject (cannot sneak corrupt frame past Has).
	if err := store.Put(digest, bytes.NewReader([]byte("sneaky-corrupt"))); !errors.Is(err, cas.ErrDigestMismatch) {
		t.Fatalf("duplicate Put with corrupt bytes: expected ErrDigestMismatch, got %v", err)
	}
	// Duplicate Put with valid payload succeeds.
	if err := store.Put(digest, bytes.NewReader(payload)); err != nil {
		t.Fatalf("duplicate Put with valid bytes: %v", err)
	}

	// 4. PutFrame Raw and Zstd.
	rawData := []byte("raw frame payload")
	rawDigest := digestBytes(rawData)
	if err := store.PutFrame(&runtimecontract.SyncBlobFrame{
		Encoding: runtimecontract.BlobRaw,
		Digest:   rawDigest,
		Length:   uint64(len(rawData)),
		Body:     bytes.NewReader(rawData),
	}); err != nil {
		t.Fatalf("PutFrame raw: %v", err)
	}

	zstdData := bytes.Repeat([]byte("compressible zstd payload\n"), 64)
	zstdDigest := digestBytes(zstdData)
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	compressed := enc.EncodeAll(zstdData, nil)
	_ = enc.Close()

	if err := store.PutFrame(&runtimecontract.SyncBlobFrame{
		Encoding: runtimecontract.BlobZstd,
		Digest:   zstdDigest,
		Length:   uint64(len(compressed)),
		Body:     bytes.NewReader(compressed),
	}); err != nil {
		t.Fatalf("PutFrame zstd: %v", err)
	}
	if !store.Has(zstdDigest) {
		t.Fatal("zstd blob not stored")
	}

	// Zstd frame with mismatched digest rejected.
	if err := store.PutFrame(&runtimecontract.SyncBlobFrame{
		Encoding: runtimecontract.BlobZstd,
		Digest:   rawDigest,
		Length:   uint64(len(compressed)),
		Body:     bytes.NewReader(compressed),
	}); !errors.Is(err, cas.ErrDigestMismatch) {
		t.Fatalf("PutFrame zstd mismatch: got %v, want ErrDigestMismatch", err)
	}

	// 5. Missing reports sorted unique missing digests across Files and Generated.
	missA := digestBytes([]byte("missing-a"))
	missB := digestBytes([]byte("missing-b"))
	tree := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"present.txt": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: digest, Size: int64(len(payload))},
			"a1.txt":      {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: missA, Size: 9},
			"a2.txt":      {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: missA, Size: 9},
			"empty":       {Kind: runtimecontract.KindDir, Mode: 0o755},
			"link":        {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "present.txt"},
		},
		Generated: map[string]runtimecontract.FileEntry{
			"gen/b.txt": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: missB, Size: 9},
		},
	}
	missing, err := store.Missing(tree)
	if err != nil {
		t.Fatalf("Missing: %v", err)
	}
	wantMissing := []string{missA, missB}
	slices.Sort(wantMissing)
	if !slices.Equal(missing, wantMissing) {
		t.Fatalf("Missing = %v, want %v", missing, wantMissing)
	}
}

func TestMaterializeNoHardlinkCorruption(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}

	appContent := []byte("original-app-bytes\n")
	execContent := []byte("#!/bin/sh\necho ok\n")
	genContent := []byte("generated-client\n")
	dApp := putBlob(t, store, appContent)
	dExec := putBlob(t, store, execContent)
	dGen := putBlob(t, store, genContent)

	tree := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"src/app.py":   {Kind: runtimecontract.KindFile, Mode: 0o600, Digest: dApp, Size: int64(len(appContent))},
			"bin/run.sh":   {Kind: runtimecontract.KindFile, Mode: 0o711, Digest: dExec, Size: int64(len(execContent))},
			"empty/nested": {Kind: runtimecontract.KindDir, Mode: 0o700},
			"src/link.py":  {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "app.py"},
		},
		Generated: map[string]runtimecontract.FileEntry{
			"generated/client.ts": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dGen, Size: int64(len(genContent))},
		},
	}

	genDir := filepath.Join(base, "gen", "1")
	if err := store.Materialize(genDir, tree); err != nil {
		t.Fatalf("Materialize: %v", err)
	}

	// Verify normalized perms and contents.
	appPath := filepath.Join(genDir, "src", "app.py")
	appInfo, err := os.Stat(appPath)
	if err != nil {
		t.Fatal(err)
	}
	if appInfo.Mode().Perm() != 0o644 {
		t.Fatalf("app.py perm = %o, want 0644", appInfo.Mode().Perm())
	}
	execInfo, err := os.Stat(filepath.Join(genDir, "bin", "run.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if execInfo.Mode().Perm() != 0o755 {
		t.Fatalf("run.sh perm = %o, want 0755", execInfo.Mode().Perm())
	}
	linkTarget, err := os.Readlink(filepath.Join(genDir, "src", "link.py"))
	if err != nil || linkTarget != "app.py" {
		t.Fatalf("link.py target = %q (%v), want app.py", linkTarget, err)
	}

	// Verify CAS blob is NOT hardlinked (different inode) and cannot be poisoned via chmod + mutate.
	bp, err := store.BlobPath(dApp)
	if err != nil {
		t.Fatal(err)
	}
	casInfo, err := os.Stat(bp)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(appInfo, casInfo) {
		t.Fatal("materialized file shares inode with CAS blob (hardlink prohibited)")
	}

	if err := os.Chmod(appPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(appPath, []byte("POISONED_BY_APP"), 0o644); err != nil {
		t.Fatal(err)
	}

	casBytes, err := os.ReadFile(bp)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(casBytes, appContent) {
		t.Fatalf("CAS blob was corrupted! got %q, want %q", casBytes, appContent)
	}
	casInfoAfter, err := os.Stat(bp)
	if err != nil || casInfoAfter.Mode().Perm() != 0o444 {
		t.Fatalf("CAS blob perm changed to %o (%v)", casInfoAfter.Mode().Perm(), err)
	}
}

func TestMaterializeSymlinkEscapeRejected(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("secret-payload")
	d := putBlob(t, store, payload)

	// 1. Escaping relative symlink rejected by Validate + Materialize.
	badRelTree := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"sub/escape": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "../../outside"},
		},
	}
	if err := store.Materialize(filepath.Join(base, "gen-bad-rel"), badRelTree); err == nil {
		t.Fatal("expected error for escaping symlink ../../outside")
	}

	// 2. Absolute symlink target rejected.
	badAbsTree := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"abs": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "/etc/passwd"},
		},
	}
	if err := store.Materialize(filepath.Join(base, "gen-bad-abs"), badAbsTree); err == nil {
		t.Fatal("expected error for absolute symlink target")
	}

	// 3. Pre-existing malicious symlink in dst blocked by os.OpenRoot.
	outsideDir := filepath.Join(base, "outside")
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(base, "gen-preexisting-sym")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(dst, "generated")); err != nil {
		t.Fatal(err)
	}

	validTree := runtimecontract.TreeManifest{
		Generated: map[string]runtimecontract.FileEntry{
			"generated/escape.txt": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: d, Size: int64(len(payload))},
		},
	}
	if err := store.Materialize(dst, validTree); err == nil {
		t.Fatal("expected os.OpenRoot to block write through external symlink")
	}
	if _, err := os.Stat(filepath.Join(outsideDir, "escape.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("escape.txt leaked outside dst! stat err=%v", err)
	}
}

func TestMaterializeAndSyncDirMultiHopSymlinkEscapeRejected(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(base, "secret.txt"), []byte("OUTSIDE-SECRET"), 0o644); err != nil {
		t.Fatal(err)
	}
	okPayload := []byte("inside-ok\n")
	dOK := putBlob(t, store, okPayload)

	rejectCases := []struct {
		name string
		tree runtimecontract.TreeManifest
	}{
		{
			name: "two-hop escape across Files",
			tree: runtimecontract.TreeManifest{
				Files: map[string]runtimecontract.FileEntry{
					"sub/up":  {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: ".."},
					"sub/esc": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "up/../secret.txt"},
				},
			},
		},
		{
			name: "two-hop escape across Files and Generated",
			tree: runtimecontract.TreeManifest{
				Files: map[string]runtimecontract.FileEntry{
					"sub/up": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: ".."},
				},
				Generated: map[string]runtimecontract.FileEntry{
					"sub/esc": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "up/../secret.txt"},
				},
			},
		},
		{
			name: "deep multi-hop escape",
			tree: runtimecontract.TreeManifest{
				Files: map[string]runtimecontract.FileEntry{
					"d1/d2/up":  {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "../.."},
					"d1/d2/esc": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "up/../../../etc/passwd"},
				},
			},
		},
		{
			name: "symlink cycle",
			tree: runtimecontract.TreeManifest{
				Files: map[string]runtimecontract.FileEntry{
					"a": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "b"},
					"b": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "a"},
				},
			},
		},
		{
			name: "self-referencing symlink cycle",
			tree: runtimecontract.TreeManifest{
				Files: map[string]runtimecontract.FileEntry{
					"sub/self": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "self"},
				},
			},
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			matDst := filepath.Join(base, "mat-"+tc.name)
			if err := store.Materialize(matDst, tc.tree); err == nil {
				t.Fatalf("Materialize accepted invalid symlink chain %s", tc.name)
			}
			if _, statErr := os.Stat(matDst); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("Materialize touched filesystem before rejecting %s: stat=%v", tc.name, statErr)
			}

			syncDst := filepath.Join(base, "sync-"+tc.name)
			if _, err := store.SyncDir(syncDst, nil, tc.tree, nil); err == nil {
				t.Fatalf("SyncDir accepted invalid symlink chain %s", tc.name)
			}
			if _, statErr := os.Stat(syncDst); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("SyncDir touched filesystem before rejecting %s: stat=%v", tc.name, statErr)
			}
		})
	}

	// Valid multi-hop symlink chain staying strictly inside root must still succeed.
	validTree := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"sub/ok.txt": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dOK, Size: int64(len(okPayload))},
			"sub/up":     {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: ".."},
			"sub/hop":    {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "up/sub/ok.txt"},
		},
	}
	validDst := filepath.Join(base, "valid-chain")
	if err := store.Materialize(validDst, validTree); err != nil {
		t.Fatalf("Materialize valid multi-hop chain: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(validDst, "sub", "hop"))
	if err != nil || !bytes.Equal(got, okPayload) {
		t.Fatalf("valid multi-hop read = %q (%v), want %q", got, err, okPayload)
	}
}

func TestSyncDirUntrackedNonDirReplacedByKindDir(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	pageDir := filepath.Join(base, "page")

	baseContent := []byte("base\n")
	childContent := []byte("inside-newdir\n")
	dBase := putBlob(t, store, baseContent)
	dChild := putBlob(t, store, childContent)

	tree1 := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"index.txt": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dBase, Size: int64(len(baseContent))},
		},
	}
	if _, err := store.SyncDir(pageDir, nil, tree1, nil); err != nil {
		t.Fatalf("initial SyncDir: %v", err)
	}

	// Plant untracked regular file and symlink at paths that tree2 turns into KindDir.
	if err := os.WriteFile(filepath.Join(pageDir, "newdir"), []byte("untracked-file"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("index.txt", filepath.Join(pageDir, "newsymdir")); err != nil {
		t.Fatal(err)
	}

	tree2 := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"index.txt":        {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dBase, Size: int64(len(baseContent))},
			"newdir":           {Kind: runtimecontract.KindDir, Mode: 0o755},
			"newdir/child.txt": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dChild, Size: int64(len(childContent))},
			"newsymdir":        {Kind: runtimecontract.KindDir, Mode: 0o755},
		},
	}
	changed, err := store.SyncDir(pageDir, &tree1, tree2, nil)
	if err != nil {
		t.Fatalf("SyncDir(tree1 -> tree2) with colliding untracked file/symlink: %v", err)
	}
	if !slices.Contains(changed, "newdir") || !slices.Contains(changed, "newsymdir") {
		t.Fatalf("expected newdir and newsymdir in changed list, got %v", changed)
	}
	for _, d := range []string{"newdir", "newsymdir"} {
		info, err := os.Lstat(filepath.Join(pageDir, d))
		if err != nil || !info.IsDir() {
			t.Fatalf("%s is not a directory after SyncDir: info=%v err=%v", d, info, err)
		}
	}
	if got, err := os.ReadFile(filepath.Join(pageDir, "newdir", "child.txt")); err != nil || !bytes.Equal(got, childContent) {
		t.Fatalf("newdir/child.txt = %q (%v), want %q", got, err, childContent)
	}
}

func TestPutStream(t *testing.T) {
	casDir := filepath.Join(t.TempDir(), "cas")
	store, err := cas.NewStore(casDir)
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := store.PutStream(nil); err == nil {
		t.Fatal("PutStream(nil) succeeded, want error")
	}

	payload := bytes.Repeat([]byte("streamed-checkpoint-blob\n"), 4096) // >64 KiB
	wantDigest := digestBytes(payload)

	d1, n1, err := store.PutStream(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("PutStream first: %v", err)
	}
	if d1 != wantDigest || n1 != int64(len(payload)) {
		t.Fatalf("PutStream first = (%s, %d), want (%s, %d)", d1, n1, wantDigest, len(payload))
	}

	// Duplicate PutStream deduplicates and cleans up temp file.
	d2, n2, err := store.PutStream(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("PutStream duplicate: %v", err)
	}
	if d2 != wantDigest || n2 != int64(len(payload)) {
		t.Fatalf("PutStream duplicate = (%s, %d), want (%s, %d)", d2, n2, wantDigest, len(payload))
	}

	bp, err := store.BlobPath(wantDigest)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(bp)
	if err != nil || info.Mode().Perm() != 0o444 {
		t.Fatalf("blob stat = %v (%v), want perm 0444", info, err)
	}
	rc, err := store.Open(wantDigest)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Open mismatch: len=%d err=%v", len(got), err)
	}

	tmpEntries, err := os.ReadDir(filepath.Join(casDir, "tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("PutStream left %d temp files in tmp/", len(tmpEntries))
	}
}

func TestSyncDirIncrementalAndPreserves(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	pageDir := filepath.Join(base, "page")

	// Pre-populate preserved dirs and a stale unmanaged file.
	mustWrite := func(rel string, data string) {
		t.Helper()
		full := filepath.Join(pageDir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite("node_modules/pkg/index.js", "preserved-nm")
	mustWrite("dist/mcp/index.html", "preserved-dist")
	mustWrite("stale/old.txt", "stale")

	preserve := map[string]bool{"node_modules": true, "dist": true}

	bIndex1 := []byte("console.log('v1');\n")
	bKeep := []byte("unchanged content\n")
	bDel := []byte("to be deleted\n")
	bMode := []byte("#!/bin/sh\necho m\n")
	bKind := []byte("was-a-file\n")

	dIndex1 := putBlob(t, store, bIndex1)
	dKeep := putBlob(t, store, bKeep)
	dDel := putBlob(t, store, bDel)
	dMode := putBlob(t, store, bMode)
	dKind := putBlob(t, store, bKind)

	tree1 := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"src/index.ts":  {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dIndex1, Size: int64(len(bIndex1))},
			"src/keep.ts":   {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dKeep, Size: int64(len(bKeep))},
			"gone/drop.ts":  {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dDel, Size: int64(len(bDel))},
			"bin/tool.sh":   {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dMode, Size: int64(len(bMode))},
			"flip":          {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dKind, Size: int64(len(bKind))},
			"src/latest.ts": {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "index.ts"},
		},
	}

	// First sync with prev == nil removes stale/old.txt and populates tree1.
	changed1, err := store.SyncDir(pageDir, nil, tree1, preserve)
	if err != nil {
		t.Fatalf("SyncDir(nil -> tree1): %v", err)
	}
	if !slices.Contains(changed1, "stale/old.txt") || !slices.Contains(changed1, "src/index.ts") {
		t.Fatalf("unexpected initial changed list: %v", changed1)
	}
	if _, err := os.Stat(filepath.Join(pageDir, "stale", "old.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("stale/old.txt was not removed")
	}

	// Idempotent re-sync with prev == nil makes zero changes.
	changedRepeat, err := store.SyncDir(pageDir, nil, tree1, preserve)
	if err != nil {
		t.Fatalf("SyncDir repeat(nil -> tree1): %v", err)
	}
	if len(changedRepeat) != 0 {
		t.Fatalf("idempotent SyncDir reported changes: %v", changedRepeat)
	}

	keepPath := filepath.Join(pageDir, "src", "keep.ts")
	keepBefore, err := os.Stat(keepPath)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(15 * time.Millisecond)

	// Incremental sync prev=tree1 -> tree2.
	bIndex2 := []byte("console.log('v2');\n")
	bAdded := []byte("export const added = 1;\n")
	bFlipChild := []byte("now inside flip dir\n")
	dIndex2 := putBlob(t, store, bIndex2)
	dAdded := putBlob(t, store, bAdded)
	dFlipChild := putBlob(t, store, bFlipChild)

	tree2 := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"src/index.ts":   {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dIndex2, Size: int64(len(bIndex2))},
			"src/keep.ts":    {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dKeep, Size: int64(len(bKeep))},
			"src/new/add.ts": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dAdded, Size: int64(len(bAdded))},
			"bin/tool.sh":    {Kind: runtimecontract.KindFile, Mode: 0o755, Digest: dMode, Size: int64(len(bMode))},
			"flip/child.txt": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dFlipChild, Size: int64(len(bFlipChild))},
			"src/latest.ts":  {Kind: runtimecontract.KindSymlink, Mode: 0o777, Target: "keep.ts"},
			// Preserved top-level entries mentioned in manifest must still be ignored.
			"dist/should-skip.txt": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dAdded, Size: int64(len(bAdded))},
		},
	}

	changed2, err := store.SyncDir(pageDir, &tree1, tree2, preserve)
	if err != nil {
		t.Fatalf("SyncDir(tree1 -> tree2): %v", err)
	}
	wantChanged2 := []string{
		"bin/tool.sh",
		"flip",
		"flip/child.txt",
		"gone/drop.ts",
		"src/index.ts",
		"src/latest.ts",
		"src/new/add.ts",
	}
	if !slices.Equal(changed2, wantChanged2) {
		t.Fatalf("changed2 = %v, want %v", changed2, wantChanged2)
	}

	// Unchanged file must not have been rewritten (same inode & mtime).
	keepAfter, err := os.Stat(keepPath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(keepBefore, keepAfter) || !keepBefore.ModTime().Equal(keepAfter.ModTime()) {
		t.Fatal("unchanged src/keep.ts was rewritten during incremental SyncDir")
	}

	// Verify updates, deletions, mode change, symlink retarget, and preserved dirs.
	if got, _ := os.ReadFile(filepath.Join(pageDir, "src", "index.ts")); !bytes.Equal(got, bIndex2) {
		t.Fatalf("src/index.ts = %q, want %q", got, bIndex2)
	}
	if info, err := os.Stat(filepath.Join(pageDir, "bin", "tool.sh")); err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("bin/tool.sh perm = %o (%v), want 0755", info.Mode().Perm(), err)
	}
	if target, err := os.Readlink(filepath.Join(pageDir, "src", "latest.ts")); err != nil || target != "keep.ts" {
		t.Fatalf("src/latest.ts target = %q (%v), want keep.ts", target, err)
	}
	if _, err := os.Stat(filepath.Join(pageDir, "gone")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty parent dir 'gone' was not pruned: err=%v", err)
	}
	if got, _ := os.ReadFile(filepath.Join(pageDir, "flip", "child.txt")); !bytes.Equal(got, bFlipChild) {
		t.Fatalf("flip/child.txt = %q, want %q", got, bFlipChild)
	}
	if got, _ := os.ReadFile(filepath.Join(pageDir, "node_modules", "pkg", "index.js")); string(got) != "preserved-nm" {
		t.Fatalf("node_modules was modified: %q", got)
	}
	if got, _ := os.ReadFile(filepath.Join(pageDir, "dist", "mcp", "index.html")); string(got) != "preserved-dist" {
		t.Fatalf("dist was modified: %q", got)
	}
	if _, err := os.Stat(filepath.Join(pageDir, "dist", "should-skip.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("preserved dist/ was written to")
	}
}

func TestENOSPC(t *testing.T) {
	smallDir := os.Getenv("CAS_ENOSPC_DIR")
	if smallDir == "" {
		t.Skip("set CAS_ENOSPC_DIR to a small tmpfs (e.g. size=1m) to test ENOSPC")
	}

	// 1. Put exceeding tmpfs capacity returns ErrInsufficientStorage (wrapping ENOSPC).
	smallCAS := filepath.Join(smallDir, "cas-enospc")
	_ = os.RemoveAll(smallCAS)
	t.Cleanup(func() { _ = os.RemoveAll(smallCAS) })

	store, err := cas.NewStore(smallCAS)
	if err != nil {
		t.Fatalf("NewStore on small tmpfs: %v", err)
	}
	big := bytes.Repeat([]byte("X"), 2<<20) // 2 MiB > 1 MiB tmpfs
	err = store.Put(digestBytes(big), bytes.NewReader(big))
	if !errors.Is(err, cas.ErrInsufficientStorage) {
		t.Fatalf("Put 2MiB on 1MiB tmpfs: got %v, want ErrInsufficientStorage", err)
	}
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("expected wrapped syscall.ENOSPC, got %v", err)
	}

	// Verify failed Put cleaned up its temp file in tmp/.
	tmpEntries, err := os.ReadDir(filepath.Join(smallCAS, "tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("failed Put left %d temp files on full tmpfs", len(tmpEntries))
	}

	// PutStream exceeding tmpfs capacity also returns ErrInsufficientStorage and cleans up tmp/.
	if _, _, err := store.PutStream(bytes.NewReader(big)); !errors.Is(err, cas.ErrInsufficientStorage) || !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("PutStream 2MiB on 1MiB tmpfs: got %v, want ErrInsufficientStorage wrapping ENOSPC", err)
	}
	tmpEntries, err = os.ReadDir(filepath.Join(smallCAS, "tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(tmpEntries) != 0 {
		t.Fatalf("failed PutStream left %d temp files on full tmpfs", len(tmpEntries))
	}

	// 2. Materialize onto small tmpfs exceeding capacity returns ErrInsufficientStorage.
	normalStore, err := cas.NewStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	chunk := bytes.Repeat([]byte("M"), 512<<10) // 512 KiB
	dChunk := putBlob(t, normalStore, chunk)
	tree := runtimecontract.TreeManifest{
		Files: map[string]runtimecontract.FileEntry{
			"a.bin": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dChunk, Size: int64(len(chunk))},
			"b.bin": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dChunk, Size: int64(len(chunk))},
			"c.bin": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dChunk, Size: int64(len(chunk))},
		},
	}
	matDst := filepath.Join(smallDir, "mat-enospc")
	_ = os.RemoveAll(matDst)
	t.Cleanup(func() { _ = os.RemoveAll(matDst) })

	err = normalStore.Materialize(matDst, tree)
	if !errors.Is(err, cas.ErrInsufficientStorage) {
		t.Fatalf("Materialize 1.5MiB on 1MiB tmpfs: got %v, want ErrInsufficientStorage", err)
	}
}

func TestConcurrentPutAndMaterializePool(t *testing.T) {
	base := t.TempDir()
	store, err := cas.NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatal(err)
	}

	const numFiles = 120
	files := make(map[string]runtimecontract.FileEntry, numFiles)
	contents := make(map[string][]byte, numFiles)

	// Concurrently Put overlapping blobs across 8 goroutines.
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := 0; i < numFiles; i++ {
		body := []byte(fmt.Sprintf("file-%03d-payload\n", i))
		d := digestBytes(body)
		rel := fmt.Sprintf("pkg/m%02d/f%03d.txt", i%10, i)
		contents[rel] = body
		files[rel] = runtimecontract.FileEntry{
			Kind:   runtimecontract.KindFile,
			Mode:   0o644,
			Digest: d,
			Size:   int64(len(body)),
		}
		for g := 0; g < 2; g++ {
			wg.Add(1)
			go func(dig string, b []byte) {
				defer wg.Done()
				if err := store.Put(dig, bytes.NewReader(b)); err != nil {
					mu.Lock()
					t.Errorf("concurrent Put(%s): %v", dig, err)
					mu.Unlock()
				}
			}(d, body)
		}
	}
	wg.Wait()

	dst := filepath.Join(base, "gen", "pool")
	if err := store.Materialize(dst, runtimecontract.TreeManifest{Files: files}); err != nil {
		t.Fatalf("Materialize %d files: %v", numFiles, err)
	}
	for rel, want := range contents {
		got, err := os.ReadFile(filepath.Join(dst, rel))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("file %s = %q (%v), want %q", rel, got, err, want)
		}
	}
}
