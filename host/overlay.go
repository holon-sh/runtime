package host

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/sys/unix"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
)

// tree is what the source directory holds: an overlay's files, and beside them what the app's tools made there.
type tree struct {
	profile recipe.Profile
	// entries are the paths the overlay brought, and what it brought there.
	entries map[string]entry
	// installed are the commands of the last install there, if it ran to its end, and opened is what it or one before it
	// opened of the project. An install may find what one before it made current without opening what that is made from.
	installed string
	opened    map[string]bool
	// left is what a build's install left there, by path, and nil where that is not known.
	left map[string]trace
	// torn says that a step left the directory in no state to go on from.
	torn bool
}

// trace tells what is at a path from anything put there later, and from the same file once it was changed: no process
// can set a change time. A directory's is left out, because it is of its entries.
type trace struct {
	mode    uint32
	inode   uint64
	size    int64
	changed unix.Timespec
}

// entry is what an overlay holds at a path: a directory, a link and where it points, or a file and its bytes' digest.
type entry struct {
	mode fs.FileMode
	held string
}

// unpacked is an overlay in a directory of its own beside the source directory.
type unpacked struct {
	overlay ocispec.Descriptor
	dir     string
	entries map[string]entry
	// implied are the directories among entries that the overlay does not name itself, but only something in them.
	implied map[string]bool
	// removed are the paths that the overlay takes away, with all below them, from the one that it lies over.
	removed map[string]bool
	// refs keeps a kept base's directory until neither s.base nor any staged overlay refers to it.
	refs atomic.Int32
}

func (u *unpacked) release() {
	if u != nil && u.refs.Add(-1) == 0 {
		_ = remove(u.dir)
	}
}

// staged is the overlay of a save or a build, with the recipe of its project.
type staged struct {
	*unpacked
	// under is the pinned base directory this overlay lies over, if any, released by discard.
	under   *unpacked
	base    ocispec.Descriptor
	profile recipe.Profile
	steps   recipe.Recipe
}

// discard removes n's staging directory and releases its pin on the base directory.
func (n *staged) discard() {
	_ = remove(n.dir)
	if u := n.under; u != nil {
		n.under = nil
		u.release()
	}
}

// beside names the directory where the supervisor keeps its own files, on the source directory's volume.
func (s *supervisor) beside() string { return s.root + ".staging" }

// stage unpacks the overlay of repository that asked names into a directory of its own beside the source directory, and
// reads its recipe there. One that lies over a base merges the base's entries in memory and pins the base directory
// until discard is called, so unchanged base files are not copied. Nothing the app runs from changes and no other
// request is held up, so an overlay that is refused costs nothing. The caller discards it.
func (s *supervisor) stage(ctx context.Context, repository *remote.Repository, asked runtimecontract.Reload, brought []byte, profile recipe.Profile) (_ *staged, err error) {
	own, err := s.fetch(ctx, repository, "source", asked.Source, asked.Base != "", brought)
	if err != nil {
		return nil, err
	}
	next := &staged{unpacked: own, profile: profile}
	defer func() {
		if err != nil {
			next.discard()
		}
	}()
	if asked.Base != "" {
		if err = s.complete(ctx, repository, next, asked.Base); err != nil {
			return nil, err
		}
	}
	for _, name := range s.seeded {
		if _, held := next.entries[name]; held {
			return nil, fault{fmt.Errorf("the source holds %s, which is where the pod keeps its toolchains", name), http.StatusBadRequest}
		}
	}
	if next.steps, err = recipe.Read(next.fs(), next.profile); err != nil {
		return nil, fault{err, http.StatusBadRequest}
	}
	return next, nil
}

// complete adds to next what its overlay leaves of the base named, and pins that base until next is discarded. The pod
// keeps the last base that a save lay over for those to come. A request over another base fetches that one itself, so
// that none waits for what another fetches.
func (s *supervisor) complete(ctx context.Context, repository *remote.Repository, next *staged, named string) error {
	s.basing.RLock()
	base := s.base
	if base != nil && base.overlay.Digest.String() == named {
		base.refs.Add(1)
		s.basing.RUnlock()
	} else {
		s.basing.RUnlock()
		var err error
		if base, err = s.fetch(ctx, repository, "base", named, false, nil); err != nil {
			return err
		}
		base.refs.Store(2)
		s.basing.Lock()
		old := s.base
		s.base = base
		s.basing.Unlock()
		old.release()
	}
	next.under, next.base = base, base.overlay
	next.merge(base)
	return nil
}

// fetch unpacks the overlay named of repository into a directory of its own beside the source directory. What it is to
// the request, a source or a base, tells the errors apart. Only one that lies over another can hold whiteouts. The
// registry is asked first also for one that the request brought, because that checks the request's token.
func (s *supervisor) fetch(ctx context.Context, repository *remote.Repository, what, named string, over bool, brought []byte) (_ *unpacked, err error) {
	dir, err := os.MkdirTemp(s.beside(), what+"-")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errUnusable, err)
	}
	defer func() {
		if err != nil {
			_ = remove(dir)
		}
	}()
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errUnusable, err)
	}
	defer func() { _ = root.Close() }()
	described, blob, err := repository.Blobs().FetchReference(ctx, named)
	if errors.Is(err, errdef.ErrNotFound) && brought != nil {
		described, blob, err = ocispec.Descriptor{Digest: digest.Digest(named), Size: int64(len(brought))}, io.NopCloser(bytes.NewReader(brought)), nil
	}
	if errors.Is(err, errdef.ErrNotFound) {
		return nil, fault{fmt.Errorf("the app's repository holds no such %s", what), http.StatusNotFound}
	}
	if err != nil {
		return nil, fault{fmt.Errorf("fetch %s: %w", what, err), http.StatusBadGateway}
	}
	defer func() { _ = blob.Close() }()
	described.MediaType = runtimecontract.OverlayMediaType
	next := &unpacked{overlay: described, dir: dir, entries: map[string]entry{}, implied: map[string]bool{}, removed: map[string]bool{}}
	// Bytes that are not the ones the digest names say nothing about the overlay: that is the registry's fault, or
	// the network's, and not the caller's.
	verified := content.NewVerifyReader(blob, described)
	refused := next.unpack(root, verified, over)
	if _, err = io.Copy(io.Discard, verified); err == nil {
		err = verified.Verify()
	}
	switch {
	case errors.Is(refused, syscall.ENOSPC):
		return nil, fmt.Errorf("%w: %w", errUnusable, refused)
	case err != nil:
		return nil, fault{fmt.Errorf("fetch %s: %w", what, err), http.StatusBadGateway}
	case refused != nil:
		return nil, fault{fmt.Errorf("unpack %s: %w", what, refused), http.StatusBadRequest}
	}
	return next, nil
}

func (u *unpacked) unpack(root *os.Root, overlay io.Reader, over bool) error {
	decoder, err := zstd.NewReader(overlay, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
	if err != nil {
		return err
	}
	defer decoder.Close()
	for archive := tar.NewReader(decoder); ; {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		name, perm := filepath.Clean(header.Name), fs.FileMode(header.Mode).Perm()
		if !filepath.IsLocal(name) {
			return fmt.Errorf("%q is outside the source", header.Name)
		}
		dir, last := filepath.Split(name)
		if removed, whiteout := strings.CutPrefix(last, runtimecontract.WhiteoutPrefix); over && whiteout {
			u.removed[dir+removed] = true
			continue
		}
		switch header.Typeflag {
		case tar.TypeDir:
			if name != "." {
				err = u.put(root, name, entry{mode: fs.ModeDir | perm | 0o700}, nil)
			}
		case tar.TypeReg:
			sum := digest.SHA256.Digester()
			err = u.put(root, name, entry{mode: perm}, io.TeeReader(archive, sum.Hash()))
			// The digest is of what put has read by now.
			u.entries[name] = entry{mode: perm, held: sum.Digest().Encoded()}
		case tar.TypeSymlink:
			err = u.put(root, name, entry{mode: fs.ModeSymlink, held: header.Linkname}, nil)
		default:
			err = fmt.Errorf("unsupported entry %q", header.Name)
		}
		if err != nil {
			return err
		}
	}
}

// put has u hold brought at name, in its directory, which is root. The bytes of a file come from content.
func (u *unpacked) put(root *os.Root, name string, brought entry, content io.Reader) error {
	// A path's directories come with it.
	dir := filepath.Dir(name)
	if brought.mode.IsDir() {
		dir = name
	}
	for at := dir; at != "."; at = filepath.Dir(at) {
		there, held := u.entries[at]
		if held && !there.mode.IsDir() {
			return fmt.Errorf("%q is in %s, which is not a directory", name, at)
		}
		if !held {
			u.entries[at], u.implied[at] = entry{mode: fs.ModeDir | 0o755}, true
		}
	}
	if err := root.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	switch brought.mode.Type() {
	case fs.ModeDir:
		delete(u.implied, name)
	case fs.ModeSymlink:
		if err := root.Symlink(brought.held, name); err != nil {
			return err
		}
	default:
		file, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, brought.mode)
		if err != nil {
			return err
		}
		_, err = io.Copy(file, content)
		if err = errors.Join(err, file.Chmod(brought.mode), file.Close()); err != nil {
			return err
		}
	}
	u.entries[name] = brought
	return nil
}

// merge adds to u what base holds and u neither replaces nor removes. A directory that base does not name comes with
// what is left in it, and not without.
func (u *unpacked) merge(base *unpacked) {
	grown := make(map[string]entry, len(base.entries)+len(u.entries))
	maps.Copy(grown, u.entries)
	u.entries = grown
	for name, below := range base.entries {
		if base.implied[name] || u.hides(name, below) {
			continue
		}
		for at := filepath.Dir(name); at != "."; at = filepath.Dir(at) {
			if _, held := u.entries[at]; !held {
				u.entries[at], u.implied[at] = entry{mode: fs.ModeDir | 0o755}, true
			}
		}
		if below.mode.IsDir() {
			delete(u.implied, name)
		}
		u.entries[name] = below
	}
}

// overlayFS presents a staged overlay's merged entries to recipe.Read, opening regular files from the overlay and then
// its base.
type overlayFS struct {
	*staged
	children map[string][]string
}

func (n *staged) fs() *overlayFS {
	children := map[string][]string{}
	for name := range n.entries {
		dir := path.Dir(name)
		children[dir] = append(children[dir], name)
	}
	for _, names := range children {
		slices.Sort(names)
	}
	return &overlayFS{staged: n, children: children}
}

func (f *overlayFS) follow(name string) (string, entry, error) {
	if !fs.ValidPath(name) {
		return "", entry{}, fs.ErrInvalid
	}
	if e, ok := f.entries[name]; ok && e.mode.Type() != fs.ModeSymlink {
		return name, e, nil
	}
	cur, parts := ".", strings.Split(name, "/")
	for hops := 0; len(parts) > 0; {
		next := path.Clean(path.Join(cur, parts[0]))
		parts = parts[1:]
		if !filepath.IsLocal(next) {
			return "", entry{}, fs.ErrInvalid
		}
		if next == "." {
			cur = "."
			continue
		}
		e, ok := f.entries[next]
		if !ok {
			return "", entry{}, fs.ErrNotExist
		}
		if e.mode.Type() == fs.ModeSymlink {
			if hops++; hops > 40 {
				return "", entry{}, syscall.ELOOP
			}
			if e.held == "" || path.IsAbs(e.held) {
				return "", entry{}, fs.ErrInvalid
			}
			parts = slices.Concat(strings.Split(e.held, "/"), parts)
			continue
		}
		if !e.mode.IsDir() && len(parts) > 0 {
			return "", entry{}, syscall.ENOTDIR
		}
		cur = next
	}
	if cur == "." {
		return ".", entry{mode: fs.ModeDir | 0o755}, nil
	}
	return cur, f.entries[cur], nil
}

func (f *overlayFS) Open(name string) (fs.File, error) {
	resolved, e, err := f.follow(name)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	if e.mode.IsDir() {
		return nil, &fs.PathError{Op: "open", Path: name, Err: syscall.EISDIR}
	}
	file, err := os.Open(filepath.Join(f.dir, resolved))
	if errors.Is(err, fs.ErrNotExist) && f.under != nil {
		file, err = os.Open(filepath.Join(f.under.dir, resolved))
	}
	if err == nil && path.Base(resolved) != path.Base(name) {
		return namedFile{file, path.Base(name)}, nil
	}
	return file, err
}

func (f *overlayFS) Stat(name string) (fs.FileInfo, error) {
	resolved, e, err := f.follow(name)
	if err != nil {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: err}
	}
	if e.mode.IsDir() {
		return entryInfo{name: path.Base(name), mode: e.mode}, nil
	}
	info, err := os.Stat(filepath.Join(f.dir, resolved))
	if errors.Is(err, fs.ErrNotExist) && f.under != nil {
		info, err = os.Stat(filepath.Join(f.under.dir, resolved))
	}
	if err != nil {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: err}
	}
	return namedInfo{info, path.Base(name)}, nil
}

func (f *overlayFS) ReadDir(name string) ([]fs.DirEntry, error) {
	resolved, e, err := f.follow(name)
	if err != nil {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: err}
	}
	if !e.mode.IsDir() {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: syscall.ENOTDIR}
	}
	names := f.children[resolved]
	out := make([]fs.DirEntry, len(names))
	for i, full := range names {
		out[i] = entryInfo{name: path.Base(full), mode: f.entries[full].mode}
	}
	return out, nil
}

type namedFile struct {
	*os.File
	name string
}

func (f namedFile) Stat() (fs.FileInfo, error) {
	info, err := f.File.Stat()
	if err != nil {
		return nil, err
	}
	return namedInfo{info, f.name}, nil
}

type namedInfo struct {
	fs.FileInfo
	name string
}

func (i namedInfo) Name() string { return i.name }

type entryInfo struct {
	name string
	mode fs.FileMode
}

func (i entryInfo) Name() string               { return i.name }
func (i entryInfo) Size() int64                { return 0 }
func (i entryInfo) Mode() fs.FileMode          { return i.mode }
func (i entryInfo) Type() fs.FileMode          { return i.mode.Type() }
func (i entryInfo) ModTime() time.Time         { return time.Time{} }
func (i entryInfo) IsDir() bool                { return i.mode.IsDir() }
func (i entryInfo) Sys() any                   { return nil }
func (i entryInfo) Info() (fs.FileInfo, error) { return i, nil }

// hides reports whether u replaces or removes below, which the overlay under it holds at name. A directory that u only
// has something in is still the one below.
func (u *unpacked) hides(name string, below entry) bool {
	if _, held := u.entries[name]; held && !(u.implied[name] && below.mode.IsDir()) {
		return true
	}
	for at := name; at != "."; at = filepath.Dir(at) {
		if there, held := u.entries[at]; u.removed[at] || held && !there.mode.IsDir() {
			return true
		}
	}
	return false
}

// apply makes the source directory hold entries, whose files are staged in next, beside what the app's tools made there.
func (s *supervisor) apply(next *staged, entries map[string]entry, install bool) error {
	if err := s.bring(next, entries, install); err != nil {
		return err
	}
	if install {
		for _, name := range recipe.Generated {
			if above, err := os.Lstat(filepath.Join(s.root, filepath.Dir(name))); err == nil && above.IsDir() {
				if err := remove(filepath.Join(s.root, name)); err != nil {
					return err
				}
			}
		}
	}
	// What only the overlay before brought goes, unless a tool put something else in its place, or in the place of a
	// directory it is in: that is the tool's.
	before, there := slices.Sorted(maps.Keys(s.held.entries)), map[string]bool{".": true}
	for _, name := range before {
		if path, kind := filepath.Join(s.root, name), s.held.entries[name].mode.Type(); there[filepath.Dir(name)] {
			found, err := os.Lstat(path)
			if there[name] = err == nil && found.Mode().Type() == kind; there[name] && kind.IsDir() {
				_ = os.Chmod(path, found.Mode().Perm()|0o700)
			}
		}
	}
	for _, name := range slices.Backward(before) {
		if _, stays := entries[name]; !stays && there[name] {
			// A directory stays if tools put something in it.
			if err := os.Remove(filepath.Join(s.root, name)); err != nil && !errors.Is(err, syscall.ENOTEMPTY) {
				return err
			}
		}
	}
	return nil
}

// bring puts entries, whose files are staged in next, into the source directory. It looks at what is on disk, because a
// tool can have changed any of it: what a tool removed, or put something else in the place of, is brought again, and
// nothing is changed through a link. A file that is there and that the save does not change stays as it is, with what a
// tool may have written into it, unless exactly asks for the overlay's bytes. An install does: what an earlier one
// wrote into a lockfile is not the save's.
func (s *supervisor) bring(next *staged, entries map[string]entry, exactly bool) error {
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		brought, path := entries[name], filepath.Join(s.root, name)
		there, err := os.Lstat(path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			return err
		case brought.mode.IsDir() && there.IsDir():
			if err := os.Chmod(path, brought.mode.Perm()); err != nil {
				return err
			}
			continue
		case there.Mode().Type() == brought.mode.Type() && (exactly && read(path, there) == brought || !exactly && s.held.entries[name] == brought):
			continue
		default:
			if err := remove(path); err != nil {
				return err
			}
		}
		switch brought.mode.Type() {
		case fs.ModeDir:
			err = errors.Join(os.Mkdir(path, 0o700), os.Chmod(path, brought.mode.Perm()))
		case fs.ModeSymlink:
			err = os.Symlink(brought.held, path)
		default:
			// The staged file stays, for an apply that starts again. Files inherited from the kept base are copied so
			// the app's tools cannot write through a link into the kept base.
			err = os.Link(filepath.Join(next.dir, name), path)
			if errors.Is(err, fs.ErrNotExist) && next.under != nil {
				err = copyFile(filepath.Join(next.under.dir, name), path, brought.mode.Perm())
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func copyFile(src, dst string, mode fs.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Chmod(mode), out.Close())
}

func traceOf(path string) (trace, error) {
	var there unix.Stat_t
	if err := unix.Lstat(path, &there); err != nil {
		return trace{}, err
	}
	t := trace{mode: uint32(there.Mode), inode: there.Ino}
	if there.Mode&unix.S_IFMT != unix.S_IFDIR {
		t.size, t.changed = there.Size, there.Ctim
	}
	return t, nil
}

// scan traces every path in the source directory. It returns nothing if it cannot.
func (s *supervisor) scan() map[string]trace {
	left, latest := map[string]trace{}, int64(0)
	err := filepath.WalkDir(s.root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		t, err := traceOf(path)
		left[path], latest = t, max(latest, t.changed.Nano())
		return err
	})
	// A volume's clock can be coarse, and a change now would then leave a file the change time it has. Once a new file
	// is younger than all of them, it cannot. No other step may write before that, so the wait is here.
	for tries := 0; err == nil && tries < 100; tries++ {
		clock, err := os.CreateTemp(s.beside(), "clock-")
		if err != nil {
			return nil
		}
		now, err := traceOf(clock.Name())
		_, _ = clock.Close(), os.Remove(clock.Name())
		if err == nil && now.changed.Nano() > latest {
			return left
		}
		time.Sleep(time.Millisecond)
	}
	return nil
}

// change names the files and links in which an overlay differs from the one before.
type change struct {
	Changed []string `json:"changed"`
	Removed []string `json:"removed"`
}

// since returns how now differs from before. A directory alone makes no difference.
func since(before, now map[string]entry) change {
	var c change
	for name, brought := range now {
		if !brought.mode.IsDir() && brought != before[name] {
			c.Changed = append(c.Changed, name)
		}
	}
	for name, brought := range before {
		if after, stays := now[name]; !brought.mode.IsDir() && (!stays || after.mode.IsDir()) {
			c.Removed = append(c.Removed, name)
		}
	}
	slices.Sort(c.Changed)
	slices.Sort(c.Removed)
	return c
}

// within reports whether all that changed is one of paths or below one.
func (c change) within(paths []string) bool {
	return !slices.ContainsFunc(slices.Concat(c.Changed, c.Removed), func(name string) bool { return !within(name, paths) })
}

func within(name string, paths []string) bool {
	return slices.ContainsFunc(paths, func(path string) bool { return name == path || strings.HasPrefix(name, path+"/") })
}

// split tells an overlay's project from what the CLI generated beside it. A directory that the generated ones are in is
// the project's only if it holds something else of the project: an install can tell by a directory that is empty.
func split(entries map[string]entry) (project, generated map[string]entry) {
	project, generated = map[string]entry{}, map[string]entry{}
	above := map[string]bool{}
	for name, brought := range entries {
		if within(name, recipe.Generated) {
			generated[name] = brought
			continue
		}
		project[name] = brought
		for at := filepath.Dir(name); at != "."; at = filepath.Dir(at) {
			above[at] = true
		}
	}
	for _, dir := range recipe.Generated {
		for at := filepath.Dir(dir); at != "."; at = filepath.Dir(at) {
			if brought, held := project[at]; held && brought.mode.IsDir() && !above[at] {
				generated[at] = brought
				delete(project, at)
			}
		}
	}
	return project, generated
}

// resume puts the source directory back to how the build before left it after its install, and reports whether next's
// build can go on from there. It can if the project is the same, because no install sees anything else of an overlay,
// and if nothing the install left has changed since. What was made since is removed, and what the CLI generated too.
// Otherwise the directory is left in no particular state.
func (s *supervisor) resume(project map[string]entry) bool {
	if before, _ := split(s.held.entries); s.held.left == nil || !maps.Equal(project, before) {
		return false
	}
	found := 0
	return filepath.WalkDir(s.root, func(path string, there fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		left, held := s.held.left[path]
		if !held {
			if err := remove(path); err != nil || !there.IsDir() {
				return err
			}
			return fs.SkipDir
		}
		found++
		if now, err := traceOf(path); err != nil || now != left {
			return fmt.Errorf("%s changed: %w", path, err)
		}
		return nil
	}) == nil && found == len(s.held.left)
}

// read returns the file or link there is at path as an overlay would hold it, or nothing if it cannot be read.
func read(path string, there fs.FileInfo) entry {
	if there.Mode().Type() == fs.ModeSymlink {
		target, _ := os.Readlink(path)
		return entry{mode: fs.ModeSymlink, held: target}
	}
	file, _ := os.Open(path)
	sum, err := digest.SHA256.FromReader(file)
	_ = file.Close()
	if err != nil {
		return entry{}
	}
	return entry{mode: there.Mode().Perm(), held: sum.Encoded()}
}

// remove deletes the tree at name, also where a directory in it refuses writes.
func remove(name string) error {
	if os.RemoveAll(name) == nil {
		return nil
	}
	_ = filepath.WalkDir(name, func(name string, entry fs.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			_ = os.Chmod(name, 0o700)
		}
		return nil
	})
	return os.RemoveAll(name)
}

// current reports whether install would only repeat the last one, which opened nothing that changes to now. What it
// looked for in vain does not show. It looks at the top of the project, and in the directories where it opened something.
func (t *tree) current(install [][]string, changes change, now map[string]entry) bool {
	return t.installed == fmt.Sprint(install) && !slices.ContainsFunc(slices.Concat(changes.Changed, changes.Removed), func(name string) bool {
		_, was := t.entries[name]
		_, is := now[name]
		if t.opened[name] || was && is || within(name, recipe.Generated) {
			return t.opened[name]
		}
		for name = filepath.Dir(name); name != "." && !t.entries[name].mode.IsDir(); {
			name = filepath.Dir(name)
		}
		return name == "." || t.opened[name]
	})
}

// empty leaves the source directory holding the seed alone.
func (s *supervisor) empty() error {
	s.held = tree{opened: map[string]bool{}}
	return errors.Join(remove(s.root), os.MkdirAll(s.root, 0o700), os.CopyFS(s.root, os.DirFS(os.Getenv(seedEnv))))
}

const appUser = 10001

// opaque marks the app directory in the lower frozen layer as an [opaque whiteout], so nothing of the base image shows
// through there.
//
// [opaque whiteout]: https://github.com/opencontainers/image-spec/blob/main/layer.md#opaque-whiteout
const opaque = ".wh..wh..opq"

// frozenBy is the history entry of a frozen layer, which names the app's source layer to the platform.
const frozenBy = "holon deploy"

// builder names what makes a frozen image besides its source: this program and the tools beside it. The development
// image's build sets it.
var builder string

// freeze pushes to repository the image of the source directory on the runtime image, which this pod's image is built
// on: that image's layers, then what installs and builds added to the directory, then what next's overlay brought. The
// image starts the app as a reload does. An overlay frozen before by the same builder, on the same image and with the same
// labels, has the image it had then: tools do not all write the same bytes twice, and one source is one image.
func (s *supervisor) freeze(ctx context.Context, repository, base *remote.Repository, next *staged, build runtimecontract.Build) (digest.Digest, error) {
	_, pinned, _ := strings.Cut(os.Getenv(runtimecontract.BaseImageEnv), "@")
	labels := build.Freeze.Labels
	asked, _ := json.Marshal([]any{next.overlay.Digest, build.Page, pinned, runtime.GOARCH, labels, builder})
	memo := "holon-frozen-" + digest.FromBytes(asked).Encoded()
	if before, err := repository.Resolve(ctx, memo); err == nil {
		return before.Digest, nil
	} else if !errors.Is(err, errdef.ErrNotFound) {
		return "", err
	}
	var manifest ocispec.Manifest
	var image ocispec.Image
	var own oras.FetchBytesOptions
	own.TargetPlatform = &ocispec.Platform{OS: runtime.GOOS, Architecture: runtime.GOARCH}
	described, document, err := oras.FetchBytes(ctx, base, pinned, own)
	if err == nil {
		err = json.Unmarshal(document, &manifest)
	}
	if err == nil {
		document, err = content.FetchAll(ctx, base, manifest.Config)
	}
	if err == nil {
		err = json.Unmarshal(document, &image)
	}
	if err != nil {
		return "", fmt.Errorf("read the runtime image: %w", err)
	}
	for _, layer := range manifest.Layers {
		if err := repository.Mount(ctx, layer, base.Reference.Repository, nil); err != nil {
			return "", err
		}
	}
	kept := slices.Concat(s.seeded, next.steps.Dependencies)
	for _, upper := range []bool{false, true} {
		var diffID digest.Digest
		layer, err := s.push(ctx, repository, ocispec.MediaTypeImageLayerZstd, func(w io.Writer) (err error) {
			diffID, err = s.layer(w, kept, upper)
			return err
		})
		if err != nil {
			return "", err
		}
		manifest.Layers, image.RootFS.DiffIDs = append(manifest.Layers, layer), append(image.RootFS.DiffIDs, diffID)
		if len(image.History) != 0 {
			image.History = append(image.History, ocispec.History{CreatedBy: frozenBy})
		}
	}
	if image.Config.Labels == nil {
		image.Config.Labels = map[string]string{}
	}
	maps.Copy(image.Config.Labels, labels)
	// The runtime image's entrypoint is its init, under which the app starts, and its environment is the app's.
	image.Config.Entrypoint, image.Config.Cmd, image.Config.WorkingDir = slices.Concat(image.Config.Entrypoint, next.steps.Start), nil, s.root
	if manifest.Config, err = s.push(ctx, repository, manifest.Config.MediaType, func(w io.Writer) error {
		return json.NewEncoder(w).Encode(image)
	}); err != nil {
		return "", err
	}
	document, _ = json.Marshal(manifest)
	pushed, err := oras.TagBytes(ctx, repository, described.MediaType, document, memo)
	return pushed.Digest, err
}

func (s *supervisor) push(ctx context.Context, repository *remote.Repository, mediaType string, write func(io.Writer) error) (ocispec.Descriptor, error) {
	file, err := os.CreateTemp(s.beside(), "blob-")
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	defer func() { _ = file.Close(); _ = os.Remove(file.Name()) }()
	digester := digest.SHA256.Digester()
	if err := write(io.MultiWriter(file, digester.Hash())); err != nil {
		return ocispec.Descriptor{}, err
	}
	size, _ := file.Seek(0, io.SeekCurrent)
	_, _ = file.Seek(0, io.SeekStart)
	blob := ocispec.Descriptor{MediaType: mediaType, Digest: digester.Digest(), Size: size}
	held, err := repository.Exists(ctx, blob)
	if err != nil || held {
		return blob, err
	}
	return blob, repository.Push(ctx, blob, file)
}

func (s *supervisor) repository(record runtimecontract.OverlayRecord, name, token string) *remote.Repository {
	base := record.Location()
	return &remote.Repository{
		Client:    bearerClient{s.client, token},
		Reference: registry.Reference{Registry: base.Host, Repository: name},
		PlainHTTP: base.Scheme == "http",
	}
}

type bearerClient struct {
	*http.Client
	token string
}

func (c bearerClient) Do(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.Header.Set(protocol.HeaderAuthorization, protocol.BearerPrefix+c.token)
	return c.Client.Do(request)
}

// layer writes one of the two parts of the source directory: the lower one, which is the directories named in kept,
// or the upper one, which is the rest. Neither has a socket, which only a running process gives meaning.
func (s *supervisor) layer(w io.Writer, kept []string, upper bool) (digest.Digest, error) {
	uncompressed := digest.SHA256.Digester()
	encoder, _ := zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
	archive := tar.NewWriter(io.MultiWriter(encoder, uncompressed.Hash()))
	prefix := strings.TrimPrefix(s.root, "/")
	buffer := make([]byte, 32<<10)
	err := filepath.WalkDir(s.root, func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, _ := filepath.Rel(s.root, file)
		top, _, _ := strings.Cut(name, string(filepath.Separator))
		switch {
		case name == "." && !upper:
			return archive.WriteHeader(&tar.Header{Name: path.Join(prefix, opaque), Typeflag: tar.TypeReg, Uid: appUser, Gid: appUser})
		case entry.Type() == fs.ModeSocket:
			return nil
		case upper == (name == "." || !slices.Contains(kept, top)):
		case entry.IsDir():
			return fs.SkipDir
		default:
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		header := &tar.Header{Name: path.Join(prefix, name), Mode: int64(info.Mode().Perm()), Uid: appUser, Gid: appUser}
		switch info.Mode().Type() {
		case fs.ModeDir:
			header.Typeflag, header.Name = tar.TypeDir, header.Name+"/"
		case fs.ModeSymlink:
			header.Typeflag = tar.TypeSymlink
			header.Linkname, err = os.Readlink(file)
		case fs.ModeNamedPipe:
			header.Typeflag = tar.TypeFifo
		case 0:
			header.Typeflag, header.Size = tar.TypeReg, info.Size()
		default:
			err = fmt.Errorf("unsupported entry %q", name)
		}
		if err == nil {
			err = archive.WriteHeader(header)
		}
		if err != nil || header.Typeflag != tar.TypeReg {
			return err
		}
		opened, err := os.Open(file)
		if err != nil {
			return err
		}
		_, err = io.CopyBuffer(archive, io.LimitReader(opened, header.Size), buffer)
		return errors.Join(err, opened.Close())
	})
	err = errors.Join(err, archive.Close(), encoder.Close())
	return uncompressed.Digest(), err
}

// record tags next as what this pod runs for reload, which is what the pod starts from next time.
func record(ctx context.Context, repository *remote.Repository, tag string, next *staged, reload runtimecontract.Reload) error {
	layers := []ocispec.Descriptor{next.overlay}
	if reload.Base != "" {
		layers = []ocispec.Descriptor{next.base, next.overlay}
	}
	manifest := ocispec.Manifest{
		SchemaVersion: 2, MediaType: ocispec.MediaTypeImageManifest,
		ArtifactType: runtimecontract.OverlayMediaType, Config: ocispec.DescriptorEmptyJSON, Layers: layers,
		Annotations: map[string]string{ocispec.AnnotationCreated: time.Now().UTC().Format(time.RFC3339)},
	}
	if reload.Page {
		manifest.Annotations[runtimecontract.PageAnnotation] = "true"
	}
	if reload.Mount != "" {
		manifest.Annotations[runtimecontract.MountAnnotation] = reload.Mount
	}
	document, _ := json.Marshal(manifest)
	_, err := oras.TagBytes(ctx, repository, manifest.MediaType, document, tag)
	if err != nil {
		// A registry refuses a manifest that names what it does not hold. An app's first save brings the empty
		// configuration, which every later one finds there.
		if err = repository.Push(ctx, ocispec.DescriptorEmptyJSON, bytes.NewReader(ocispec.DescriptorEmptyJSON.Data)); err == nil {
			_, err = oras.TagBytes(ctx, repository, manifest.MediaType, document, tag)
		}
	}
	return err
}

// recorded reads what is tagged in repository, an overlay or one over another, or nothing if nothing is.
func recorded(ctx context.Context, repository *remote.Repository, tag string) (*runtimecontract.Reload, error) {
	_, document, err := oras.FetchBytes(ctx, repository, tag, oras.DefaultFetchBytesOptions)
	var manifest ocispec.Manifest
	switch {
	case errors.Is(err, errdef.ErrNotFound):
		return nil, nil
	case err != nil:
		return nil, err
	case json.Unmarshal(document, &manifest) != nil || len(manifest.Layers) == 0 || len(manifest.Layers) > 2 ||
		slices.ContainsFunc(manifest.Layers, func(layer ocispec.Descriptor) bool { return !protocol.ValidDigest(layer.Digest.String()) }):
		return nil, errors.New("the tag names no overlay")
	}
	back := &runtimecontract.Reload{
		Page: manifest.Annotations[runtimecontract.PageAnnotation] == "true", Mount: manifest.Annotations[runtimecontract.MountAnnotation],
	}
	if len(manifest.Layers) == 2 {
		back.Base = manifest.Layers[0].Digest.String()
	}
	back.Source = manifest.Layers[len(manifest.Layers)-1].Digest.String()
	return back, nil
}
