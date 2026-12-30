package host

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
)

const (
	maxArchiveBytes    = 256 << 20
	maxCompressedBytes = maxArchiveBytes + (1 << 20)
	maxZstdMemory      = 64 << 20
	maxPlanBytes       = 4 << 20
)

var errArchiveTooLarge = fmt.Errorf("archive exceeds %d MiB limit", maxArchiveBytes>>20)

type writerOnly struct{ io.Writer }

var (
	syncTempSeq     atomic.Uint64
	copyBufPool     = sync.Pool{New: func() any { return new([32 << 10]byte) }}
	zstdDecoderPool sync.Pool
)

type entryKind uint8

const (
	kindFile entryKind = iota + 1
	kindDir
	kindSymlink
)

type treeEntry struct {
	kind   entryKind
	mode   fs.FileMode
	digest string
	target string
}

type treeMeta struct {
	Digest    string
	Entries   map[string]treeEntry
	Generated map[string]bool
}

func mkdirParent(root *os.Root, rel string) error {
	if dir := path.Dir(rel); dir != "." {
		return root.MkdirAll(dir, 0o755)
	}
	return nil
}

// extractTarZstd streams a flat tar+zstd archive into dst via os.OpenRoot,
// normalizing permissions, parsing .holon/plan.json, verifying symlink confinement
// via root.Stat, and computing per-file and archive SHA-256 digests.
func extractTarZstd(r io.Reader, dst string) (treeMeta, error) {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return treeMeta{}, err
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return treeMeta{}, err
	}
	defer func() { _ = root.Close() }()

	archiveHash := sha256.New()
	compressed := &io.LimitedReader{R: r, N: maxCompressedBytes + 1}
	tee := io.TeeReader(compressed, archiveHash)
	var dec *zstd.Decoder
	if pooled := zstdDecoderPool.Get(); pooled != nil {
		dec = pooled.(*zstd.Decoder)
		err = dec.Reset(tee)
	} else {
		// Cap zstd window and frame memory (RFC 8878 §3.1.1.1.2 requires >= 8 MiB).
		dec, err = zstd.NewReader(tee,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderLowmem(true),
			zstd.WithDecoderMaxMemory(maxZstdMemory),
		)
	}
	if err != nil {
		return treeMeta{}, fmt.Errorf("zstd init: %w", err)
	}
	defer func() {
		if dec.Reset(nil) == nil {
			zstdDecoderPool.Put(dec)
		} else {
			dec.Close()
		}
	}()

	buf := copyBufPool.Get().(*[32 << 10]byte)
	defer copyBufPool.Put(buf)
	fh := sha256.New()
	var sum [sha256.Size]byte

	meta := treeMeta{Entries: make(map[string]treeEntry)}
	var syms []string
	var totalBytes int64
	unpacked := &io.LimitedReader{R: dec, N: maxArchiveBytes + 1}
	tr := tar.NewReader(unpacked)
	fileReader := io.TeeReader(tr, fh)

	for {
		hdr, err := tr.Next()
		if unpacked.N == 0 || compressed.N == 0 {
			return treeMeta{}, errArchiveTooLarge
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return treeMeta{}, fmt.Errorf("read tar: %w", err)
		}
		clean := path.Clean(strings.TrimSuffix(hdr.Name, "/"))
		if clean == "." || clean == "" {
			continue
		}
		if strings.HasPrefix(clean, "/") || clean == ".." || strings.HasPrefix(clean, "../") ||
			strings.HasPrefix(clean, ".wh.") || strings.Contains(clean, "/.wh.") || hasBadByte(clean) {
			return treeMeta{}, fmt.Errorf("invalid path %q", clean)
		}
		if clean == runtimecontract.SourcePlanPath {
			if hdr.Typeflag != tar.TypeReg {
				return treeMeta{}, errors.New("plan entry must be a regular file")
			}
			data, err := io.ReadAll(io.LimitReader(tr, maxPlanBytes+1))
			if unpacked.N == 0 || compressed.N == 0 {
				return treeMeta{}, errArchiveTooLarge
			}
			if err != nil || len(data) > maxPlanBytes {
				return treeMeta{}, errors.New("invalid plan entry")
			}
			var plan runtimecontract.SourcePlan
			if err := json.Unmarshal(data, &plan); err != nil {
				return treeMeta{}, fmt.Errorf("parse plan: %w", err)
			}
			if len(plan.Generated) > 0 && meta.Generated == nil {
				meta.Generated = make(map[string]bool, len(plan.Generated))
			}
			for _, g := range plan.Generated {
				meta.Generated[g] = true
			}
			continue
		}
		top, _, _ := strings.Cut(clean, "/")
		if top == ".gen" || top == envReadyMarker || top == envLocalMarker {
			return treeMeta{}, fmt.Errorf("reserved path %q", clean)
		}
		if _, dup := meta.Entries[clean]; dup {
			return treeMeta{}, fmt.Errorf("duplicate path %q", clean)
		}

		perm := fs.FileMode(0o644)
		if hdr.Typeflag == tar.TypeDir || fs.FileMode(hdr.Mode)&0o111 != 0 {
			perm = 0o755
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := root.MkdirAll(clean, perm); err != nil {
				return treeMeta{}, err
			}
			meta.Entries[clean] = treeEntry{kind: kindDir, mode: perm}
		case tar.TypeReg:
			if hdr.Size < 0 || hdr.Size > maxArchiveBytes-totalBytes {
				return treeMeta{}, errArchiveTooLarge
			}
			totalBytes += hdr.Size
			if err := mkdirParent(root, clean); err != nil {
				return treeMeta{}, err
			}
			f, err := root.OpenFile(clean, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
			if err != nil {
				return treeMeta{}, err
			}
			fh.Reset()
			n, cErr := io.CopyBuffer(writerOnly{f}, fileReader, buf[:])
			closeErr := errors.Join(f.Chmod(perm), f.Close())
			if unpacked.N == 0 || compressed.N == 0 {
				return treeMeta{}, errArchiveTooLarge
			}
			if err := errors.Join(cErr, closeErr); err != nil {
				return treeMeta{}, err
			}
			if n != hdr.Size {
				return treeMeta{}, fmt.Errorf("short read for %q", clean)
			}
			meta.Entries[clean] = treeEntry{kind: kindFile, mode: perm, digest: hex.EncodeToString(fh.Sum(sum[:0]))}
		case tar.TypeSymlink:
			if hdr.Linkname == "" || strings.HasPrefix(hdr.Linkname, "/") || hasBadByte(hdr.Linkname) {
				return treeMeta{}, fmt.Errorf("disallowed symlink target %q at %q", hdr.Linkname, clean)
			}
			meta.Entries[clean] = treeEntry{kind: kindSymlink, mode: 0o755, target: hdr.Linkname}
			syms = append(syms, clean)
		default:
			return treeMeta{}, fmt.Errorf("unsupported tar entry %q", clean)
		}
	}

	_, drainErr := io.CopyBuffer(io.Discard, unpacked, buf[:])
	if unpacked.N == 0 || compressed.N == 0 {
		return treeMeta{}, errArchiveTooLarge
	}
	if drainErr != nil {
		return treeMeta{}, fmt.Errorf("read zstd: %w", drainErr)
	}
	_, drainErr = io.CopyBuffer(io.Discard, tee, buf[:])
	if compressed.N == 0 {
		return treeMeta{}, errArchiveTooLarge
	}
	if drainErr != nil {
		return treeMeta{}, drainErr
	}
	for _, rel := range syms {
		if err := mkdirParent(root, rel); err != nil {
			return treeMeta{}, err
		}
		if err := root.Symlink(meta.Entries[rel].target, rel); err != nil {
			return treeMeta{}, err
		}
	}
	// os.Root.Stat natively rejects escaping symlinks and ELOOP cycles while allowing in-root dangling links.
	for _, rel := range syms {
		if _, err := root.Stat(rel); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return treeMeta{}, fmt.Errorf("symlink %q: %w", rel, err)
		}
	}
	meta.Digest = "sha256:" + hex.EncodeToString(archiveHash.Sum(sum[:0]))
	return meta, nil
}

func isPagePreserved(rel string) bool {
	top, _, _ := strings.Cut(rel, "/")
	if pagePreserve[top] {
		return true
	}
	for seg := range strings.SplitSeq(rel, "/") {
		if seg == "node_modules" {
			return true
		}
	}
	return false
}

// syncPageDir incrementally syncs non-preserved entries from srcGenDir into dstPageDir via atomic renames.
func syncPageDir(srcGenDir, dstPageDir string, prev *treeMeta, next treeMeta) (changed, removed []string, err error) {
	if err := os.MkdirAll(dstPageDir, 0o755); err != nil {
		return nil, nil, err
	}
	var prevEntries map[string]treeEntry
	if prev == nil {
		cleanNonPreserved(dstPageDir)
	} else {
		prevEntries = prev.Entries
	}
	root, err := os.OpenRoot(dstPageDir)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = root.Close() }()

	toWrite := map[string]treeEntry{}
	var delDirs []string
	for rel, pe := range prevEntries {
		if isPagePreserved(rel) {
			continue
		}
		if ne, ok := next.Entries[rel]; !ok {
			if pe.kind == kindDir {
				delDirs = append(delDirs, rel)
			} else {
				_ = root.Remove(rel)
			}
			removed = append(removed, rel)
		} else if pe != ne {
			if pe.kind != ne.kind {
				_ = root.RemoveAll(rel)
			}
			toWrite[rel] = ne
		}
	}
	slices.SortFunc(delDirs, func(a, b string) int { return strings.Count(b, "/") - strings.Count(a, "/") })
	for _, rel := range delDirs {
		_ = root.Remove(rel)
	}
	for rel, ne := range next.Entries {
		if _, ok := prevEntries[rel]; !ok && !isPagePreserved(rel) {
			toWrite[rel] = ne
		}
	}
	if err := copyEntriesAtomic(root, srcGenDir, toWrite, nil); err != nil {
		return nil, nil, err
	}
	slices.Sort(removed)
	return slices.Sorted(maps.Keys(toWrite)), removed, nil
}

func copyEntriesAtomic(root *os.Root, srcDir string, entries map[string]treeEntry, skip map[string]bool) error {
	buf := copyBufPool.Get().(*[32 << 10]byte)
	defer copyBufPool.Put(buf)
	for _, rel := range slices.Sorted(maps.Keys(entries)) {
		if skip[rel] {
			continue
		}
		e := entries[rel]
		if err := mkdirParent(root, rel); err != nil {
			return err
		}
		if e.kind == kindDir {
			if err := root.MkdirAll(rel, e.mode); err != nil {
				return err
			}
			continue
		}
		tmp := path.Join(path.Dir(rel), fmt.Sprintf(".holon-tmp-%d", syncTempSeq.Add(1)))
		switch e.kind {
		case kindFile:
			src, err := os.Open(filepath.Join(srcDir, filepath.FromSlash(rel)))
			if err != nil {
				return err
			}
			dst, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, e.mode)
			if err != nil {
				_ = src.Close()
				return err
			}
			_, cErr := io.CopyBuffer(dst, src, buf[:])
			err = errors.Join(cErr, dst.Chmod(e.mode), dst.Close(), src.Close())
			if err == nil {
				err = root.Rename(tmp, rel)
			}
			if err != nil {
				_ = root.Remove(tmp)
				return err
			}
		case kindSymlink:
			if err := root.Symlink(e.target, tmp); err != nil {
				return err
			}
			if err := root.Rename(tmp, rel); err != nil {
				_ = root.Remove(tmp)
				return err
			}
		}
	}
	return nil
}

func hashEntries(meta treeMeta, tag string, want func(rel string) bool) [sha256.Size]byte {
	h := sha256.New()
	if tag != "" {
		_, _ = io.WriteString(h, tag+"\n")
	}
	for _, rel := range slices.Sorted(maps.Keys(meta.Entries)) {
		if want(rel) {
			e := meta.Entries[rel]
			_, _ = fmt.Fprintf(h, "%s\x00%d\x00%o\x00%s\x00%s\n", rel, e.kind, e.mode, e.digest, e.target)
		}
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

func nonPageDigest(meta treeMeta, pageInputs []string) string {
	sum := hashEntries(meta, "", func(rel string) bool {
		return !slices.ContainsFunc(pageInputs, func(p string) bool { return rel == p || strings.HasPrefix(rel, p+"/") })
	})
	return hex.EncodeToString(sum[:])
}

type userFS struct {
	fs.FS
	generated map[string]bool
}

func (u userFS) Open(name string) (fs.File, error) {
	if u.generated[name] {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return u.FS.Open(name)
}

func (u userFS) ReadDir(name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(u.FS, name)
	if len(u.generated) == 0 {
		return entries, err
	}
	return slices.DeleteFunc(entries, func(e fs.DirEntry) bool { return u.generated[path.Join(name, e.Name())] }), err
}
