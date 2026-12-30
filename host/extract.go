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
	maxSymlinkHops     = 40 // Linux MAXSYMLINKS
)

var errArchiveTooLarge = fmt.Errorf("archive exceeds %d MiB limit", maxArchiveBytes>>20)

type writerOnly struct{ io.Writer }

type limitReader struct {
	r    io.Reader
	left int64
}

func (l *limitReader) Read(p []byte) (int, error) {
	if l.left < 0 {
		return 0, errArchiveTooLarge
	}
	n, err := l.r.Read(p[:min(int64(len(p)), l.left+1)])
	if l.left -= int64(n); l.left < 0 {
		return n - 1, errArchiveTooLarge
	}
	return n, err
}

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

func checkSymlink(entries map[string]treeEntry, rel string) error {
	var stack []string
	for hops, queue := 0, strings.Split(rel, "/"); len(queue) > 0; {
		seg := queue[0]
		queue = queue[1:]
		switch seg {
		case "", ".":
		case "..":
			if len(stack) == 0 {
				return fmt.Errorf("symlink %q escapes root", rel)
			}
			stack = stack[:len(stack)-1]
		default:
			stack = append(stack, seg)
			if e := entries[strings.Join(stack, "/")]; e.kind == kindSymlink {
				if hops++; hops > maxSymlinkHops {
					return fmt.Errorf("symlink %q: too many links", rel)
				}
				stack = stack[:len(stack)-1]
				queue = append(strings.Split(e.target, "/"), queue...)
			}
		}
	}
	return nil
}

// extractTarZstd streams a flat tar+zstd archive into dst via os.OpenRoot,
// normalizing permissions, parsing .holon/plan.json, verifying symlink confinement,
// and computing per-file and archive SHA-256 digests.
func extractTarZstd(r io.Reader, dst string) (meta treeMeta, err error) {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return treeMeta{}, err
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return treeMeta{}, err
	}
	defer func() { _ = root.Close() }()

	archiveHash := sha256.New()
	compressed := &limitReader{r: r, left: maxCompressedBytes}
	tee := io.TeeReader(compressed, archiveHash)
	dec, ok := zstdDecoderPool.Get().(*zstd.Decoder)
	if ok {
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

	meta = treeMeta{Entries: make(map[string]treeEntry)}
	var syms []string
	var totalBytes int64
	unpacked := &limitReader{r: dec, left: maxArchiveBytes}
	defer func() {
		if compressed.left < 0 || unpacked.left < 0 {
			meta, err = treeMeta{}, errArchiveTooLarge
		}
	}()
	tr := tar.NewReader(unpacked)
	fileReader := io.TeeReader(tr, fh)

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return treeMeta{}, fmt.Errorf("read tar: %w", err)
		}
		clean := path.Clean(hdr.Name)
		if clean == "." {
			continue
		}
		if !fs.ValidPath(clean) || strings.HasPrefix(clean, ".wh.") || strings.Contains(clean, "/.wh.") || hasBadByte(clean) {
			return treeMeta{}, fmt.Errorf("invalid path %q", clean)
		}
		if clean == runtimecontract.SourcePlanPath {
			if hdr.Typeflag != tar.TypeReg {
				return treeMeta{}, errors.New("plan entry must be a regular file")
			}
			data, err := io.ReadAll(io.LimitReader(tr, maxPlanBytes+1))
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

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := root.MkdirAll(clean, 0o755); err != nil {
				return treeMeta{}, err
			}
			meta.Entries[clean] = treeEntry{kind: kindDir, mode: 0o755}
		case tar.TypeReg:
			if hdr.Size > maxArchiveBytes-totalBytes {
				return treeMeta{}, errArchiveTooLarge
			}
			totalBytes += hdr.Size
			perm := fs.FileMode(0o644)
			if hdr.Mode&0o111 != 0 {
				perm = 0o755
			}
			if err := mkdirParent(root, clean); err != nil {
				return treeMeta{}, err
			}
			f, err := root.OpenFile(clean, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
			if err != nil {
				return treeMeta{}, err
			}
			fh.Reset()
			_, cErr := io.CopyBuffer(writerOnly{f}, fileReader, buf[:])
			if err := errors.Join(cErr, f.Chmod(perm), f.Close()); err != nil {
				return treeMeta{}, err
			}
			meta.Entries[clean] = treeEntry{kind: kindFile, mode: perm, digest: hex.EncodeToString(fh.Sum(sum[:0]))}
		case tar.TypeSymlink:
			if hdr.Linkname == "" || strings.HasPrefix(hdr.Linkname, "/") || hasBadByte(hdr.Linkname) {
				return treeMeta{}, fmt.Errorf("disallowed symlink target %q at %q", hdr.Linkname, clean)
			}
			if err := mkdirParent(root, clean); err != nil {
				return treeMeta{}, err
			}
			meta.Entries[clean] = treeEntry{kind: kindSymlink, mode: 0o755, target: hdr.Linkname}
			syms = append(syms, clean)
		default:
			return treeMeta{}, fmt.Errorf("unsupported tar entry %q", clean)
		}
	}

	if _, err := io.Copy(io.Discard, unpacked); err != nil {
		return treeMeta{}, fmt.Errorf("read zstd: %w", err)
	}
	for _, rel := range syms {
		if err := root.Symlink(meta.Entries[rel].target, rel); err != nil {
			return treeMeta{}, err
		}
	}
	// checkSymlink catches dangling escapes and cycles in memory; root.Stat enforces OS confinement and rejects ENOTDIR.
	for _, rel := range syms {
		if err := checkSymlink(meta.Entries, rel); err != nil {
			return treeMeta{}, err
		}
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
