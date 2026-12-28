package host

import (
	"archive/tar"
	"bytes"
	"cmp"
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
	"syscall"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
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
	// installed is the key of the install that last ran to its end there.
	installed digest.Digest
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
}

// staged is the overlay of a save or a build, with the recipe of its project.
type staged struct {
	unpacked
	// base is the overlay that a save lies over, if it does. The entries are those of both.
	base    ocispec.Descriptor
	profile recipe.Profile
	steps   recipe.Recipe
	// install is the key of what the overlay's install produces.
	install digest.Digest
}

// beside names the directory where the supervisor keeps its own files, on the source directory's volume.
func (s *supervisor) beside() string { return s.root + ".staging" }

// stage unpacks the overlay of repository that asked names into a directory of its own beside the source directory, and
// reads its recipe there. One that lies over a base makes the directory that a whole overlay of the same files makes, and
// nothing after this can tell them apart. Nothing the app runs from changes and no other request is held up, so an
// overlay that is refused costs nothing. The caller removes the directory.
func (s *supervisor) stage(ctx context.Context, repository *remote.Repository, asked runtimecontract.Reload, profile recipe.Profile) (_ *staged, err error) {
	next := &staged{profile: profile}
	if next.unpacked, err = s.fetch(ctx, repository, "source", asked.Source, asked.Base != ""); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = remove(next.dir)
		}
	}()
	root, err := os.OpenRoot(next.dir)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errUnusable, err)
	}
	defer func() { _ = root.Close() }()
	if asked.Base != "" {
		if err = s.complete(ctx, repository, next, root, asked.Base); err != nil {
			return nil, err
		}
	}
	if next.steps, err = recipe.Read(root.FS(), next.profile); err == nil {
		next.install, err = installKey(root.FS(), next.steps)
	}
	if err != nil {
		return nil, fault{err, http.StatusBadRequest}
	}
	return next, nil
}

// complete adds to next, whose directory is root, what its overlay leaves of the base named. The pod keeps the last base
// that a save lay over for those to come. They copy its files, because the app's tools can write to whatever a save
// brings. A request over another base fetches that one itself, so that none waits for what another fetches.
func (s *supervisor) complete(ctx context.Context, repository *remote.Repository, next *staged, root *os.Root, named string) error {
	s.basing.RLock()
	if s.base.overlay.Digest.String() == named {
		defer s.basing.RUnlock()
		next.base = s.base.overlay
		return next.fill(root, s.base)
	}
	s.basing.RUnlock()
	base, err := s.fetch(ctx, repository, "base", named, false)
	if err != nil {
		return err
	}
	next.base = base.overlay
	err = next.fill(root, base)
	// Nobody copies from the one before by the time this has the lock, nor starts to after.
	s.basing.Lock()
	base, s.base = s.base, base
	s.basing.Unlock()
	_ = remove(base.dir)
	return err
}

// fetch unpacks the overlay named of repository into a directory of its own beside the source directory. What it is to
// the request, a source or a base, tells the errors apart. Only one that lies over another can hold whiteouts.
func (s *supervisor) fetch(ctx context.Context, repository *remote.Repository, what, named string, over bool) (_ unpacked, err error) {
	dir, err := os.MkdirTemp(s.beside(), what+"-")
	if err != nil {
		return unpacked{}, fmt.Errorf("%w: %w", errUnusable, err)
	}
	defer func() {
		if err != nil {
			_ = remove(dir)
		}
	}()
	root, err := os.OpenRoot(dir)
	if err != nil {
		return unpacked{}, fmt.Errorf("%w: %w", errUnusable, err)
	}
	defer func() { _ = root.Close() }()
	described, blob, err := repository.Blobs().FetchReference(ctx, named)
	if errors.Is(err, errdef.ErrNotFound) {
		return unpacked{}, fault{fmt.Errorf("the app's repository holds no such %s", what), http.StatusNotFound}
	}
	if err != nil {
		return unpacked{}, fault{fmt.Errorf("fetch %s: %w", what, err), http.StatusBadGateway}
	}
	defer func() { _ = blob.Close() }()
	described.MediaType = runtimecontract.OverlayMediaType
	next := unpacked{overlay: described, dir: dir, entries: map[string]entry{}, implied: map[string]bool{}, removed: map[string]bool{}}
	// Bytes that are not the ones the digest names say nothing about the overlay: that is the registry's fault, or
	// the network's, and not the caller's.
	verified := content.NewVerifyReader(blob, described)
	refused := next.unpack(root, verified, over)
	if _, err = io.Copy(io.Discard, verified); err == nil {
		err = verified.Verify()
	}
	switch {
	case errors.Is(refused, syscall.ENOSPC):
		return unpacked{}, fmt.Errorf("%w: %w", errUnusable, refused)
	case err != nil:
		return unpacked{}, fault{fmt.Errorf("fetch %s: %w", what, err), http.StatusBadGateway}
	case refused != nil:
		return unpacked{}, fault{fmt.Errorf("unpack %s: %w", what, refused), http.StatusBadRequest}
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

// fill puts into u, whose directory is root, what base holds and u neither replaces nor removes. A directory that base
// does not name comes with what is left in it, and not without.
func (u *unpacked) fill(root *os.Root, base unpacked) error {
	for name, below := range base.entries {
		if base.implied[name] || u.hides(name, below) {
			continue
		}
		var file *os.File
		var err error
		if below.mode.IsRegular() {
			file, err = os.Open(filepath.Join(base.dir, name))
		}
		if err == nil {
			err = u.put(root, name, below, file)
			_ = file.Close()
		}
		if err != nil {
			return fmt.Errorf("%w: copy the base: %w", errUnusable, err)
		}
	}
	return nil
}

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

// apply makes the source directory hold entries, whose files are staged in dir, beside what the app's tools made there.
func (s *supervisor) apply(dir string, entries map[string]entry, install bool) error {
	if err := s.bring(dir, entries, install); err != nil {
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

// bring puts entries, whose files are staged in dir, into the source directory. It looks at what is on disk, because a
// tool can have changed any of it: what a tool removed, or put something else in the place of, is brought again, and
// nothing is changed through a link. A file that is there and that the save does not change stays as it is, with what a
// tool may have written into it, unless exactly asks for the overlay's bytes. An install does: what an earlier one
// wrote into a lockfile is not the save's.
func (s *supervisor) bring(dir string, entries map[string]entry, exactly bool) error {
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
			// The staged file stays, for an apply that starts again.
			err = os.Link(filepath.Join(dir, name), path)
		}
		if err != nil {
			return err
		}
	}
	return nil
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

// installKey names what steps' install starts from: its commands, and the bytes of the files that decide their result.
func installKey(source fs.FS, steps recipe.Recipe) (digest.Digest, error) {
	key := digest.SHA256.Digester()
	_ = json.NewEncoder(key.Hash()).Encode(steps.Install)
	for _, name := range steps.Inputs {
		// A link decides by what it points to in the project, and by its target alone where that is elsewhere.
		target, linked := fs.ReadLink(source, name)
		data, err := fs.ReadFile(source, name)
		if err != nil && linked != nil {
			return "", err
		}
		_, _ = fmt.Fprintf(key.Hash(), "%s\x00%s\x00%d\x00", name, target, len(data))
		_, _ = key.Hash().Write(data)
	}
	return key.Digest(), nil
}

// empty leaves the source directory empty.
func (s *supervisor) empty() error {
	s.held = tree{}
	return errors.Join(remove(s.root), os.MkdirAll(s.root, 0o700))
}

const (
	appUser     = 10001
	basesDirEnv = "HOLON_BASES_DIR"
)

// opaque marks the app directory in the first frozen app layer as an [opaque whiteout], so nothing of the base layers
// shows through there.
//
// [opaque whiteout]: https://github.com/opencontainers/image-spec/blob/main/layer.md#opaque-whiteout
const opaque = ".wh..wh..opq"

// frozenBy is the history entry of a frozen layer, which names the app's source layer to the platform.
const frozenBy = "holon deploy"

// builder names what makes a frozen image besides its source: this program and the tools beside it. The development
// image's build sets it.
var builder string

type baseManifest struct {
	Arch   string               `json:"arch"`
	Layers map[string]baseLayer `json:"layers"`
}

type baseLayer struct {
	Digest digest.Digest `json:"digest"`
	DiffID digest.Digest `json:"diffID"`
	Size   int64         `json:"size"`
}

// freeze pushes to repository the image of the source directory on the embedded production base layers that next's
// recipe needs: the shared OS layer, any required runtime addon layers, then what installs added to Dependencies, then
// the rest of the source directory. An overlay frozen before by the same builder, on the same base layers and with the
// same labels, keeps the image digest it had then.
func (s *supervisor) freeze(ctx context.Context, repository *remote.Repository, next *staged, build runtimecontract.Build) (digest.Digest, error) {
	basesDir := cmp.Or(os.Getenv(basesDirEnv), "/usr/share/holon/bases")
	var bases baseManifest
	data, err := os.ReadFile(filepath.Join(basesDir, "manifest.json"))
	if err == nil {
		err = json.Unmarshal(data, &bases)
	}
	if err != nil {
		return "", fmt.Errorf("read embedded bases: %w", err)
	}
	if bases.Arch != runtime.GOARCH {
		return "", fmt.Errorf("embedded bases arch %q does not match %q", bases.Arch, runtime.GOARCH)
	}
	baseNames := append([]string{"os"}, next.steps.Runtimes...)
	baseDigests := make([]digest.Digest, len(baseNames))
	for i, name := range baseNames {
		bl, ok := bases.Layers[name]
		if !ok || !protocol.ValidDigest(bl.Digest.String()) || !protocol.ValidDigest(bl.DiffID.String()) || bl.Size <= 0 {
			return "", fmt.Errorf("embedded base layer %q missing or invalid", name)
		}
		baseDigests[i] = bl.Digest
	}
	labels := build.Freeze.Labels
	asked, _ := json.Marshal([]any{next.overlay.Digest, build.Page, baseDigests, runtime.GOARCH, labels, builder})
	memo := "holon-frozen-" + digest.FromBytes(asked).Encoded()
	if before, err := repository.Resolve(ctx, memo); err == nil {
		return before.Digest, nil
	} else if !errors.Is(err, errdef.ErrNotFound) {
		return "", err
	}
	manifest := ocispec.Manifest{Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: ocispec.MediaTypeImageManifest}
	image := ocispec.Image{
		Platform: ocispec.Platform{OS: runtime.GOOS, Architecture: runtime.GOARCH},
		Config: ocispec.ImageConfig{
			User:       "10001:10001",
			Env:        []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "HOME=/tmp", "TMPDIR=/tmp", "NODE_ENV=production", "PYTHONUNBUFFERED=1", "PYTHONDONTWRITEBYTECODE=1"},
			Entrypoint: slices.Concat([]string{"tini", "-g", "--"}, next.steps.Start),
			WorkingDir: s.root,
			Labels:     maps.Clone(labels),
		},
		RootFS: ocispec.RootFS{Type: "layers"},
	}
	for _, name := range baseNames {
		bl := bases.Layers[name]
		desc := ocispec.Descriptor{MediaType: ocispec.MediaTypeImageLayerZstd, Digest: bl.Digest, Size: bl.Size}
		held, err := repository.Exists(ctx, desc)
		if err != nil {
			return "", err
		}
		if !held {
			file, err := os.Open(filepath.Join(basesDir, "blobs", "sha256", bl.Digest.Encoded()))
			if err != nil {
				return "", err
			}
			err = repository.Push(ctx, desc, file)
			_ = file.Close()
			if err != nil {
				return "", err
			}
		}
		manifest.Layers = append(manifest.Layers, desc)
		image.RootFS.DiffIDs = append(image.RootFS.DiffIDs, bl.DiffID)
		image.History = append(image.History, ocispec.History{CreatedBy: "holon runtime " + name})
	}
	kept := next.steps.Dependencies
	passes := []bool{true}
	if len(kept) > 0 {
		passes = []bool{false, true}
	}
	for _, upper := range passes {
		var diffID digest.Digest
		layer, err := s.push(ctx, repository, ocispec.MediaTypeImageLayerZstd, func(w io.Writer) (err error) {
			diffID, err = s.layer(w, kept, upper)
			return err
		})
		if err != nil {
			return "", err
		}
		manifest.Layers, image.RootFS.DiffIDs = append(manifest.Layers, layer), append(image.RootFS.DiffIDs, diffID)
		image.History = append(image.History, ocispec.History{CreatedBy: frozenBy})
	}
	if manifest.Config, err = s.push(ctx, repository, ocispec.MediaTypeImageConfig, func(w io.Writer) error {
		return json.NewEncoder(w).Encode(image)
	}); err != nil {
		return "", err
	}
	document, _ := json.Marshal(manifest)
	pushed, err := oras.TagBytes(ctx, repository, manifest.MediaType, document, memo)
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

func (s *supervisor) repository(record runtimecontract.OverlayRecord, token string) *remote.Repository {
	base := record.Location()
	return &remote.Repository{
		Client:    bearerClient{s.client, token},
		Reference: registry.Reference{Registry: base.Host, Repository: record.Repository},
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
	var err error
	if !upper || len(kept) == 0 {
		err = archive.WriteHeader(&tar.Header{Name: path.Join(prefix, opaque), Typeflag: tar.TypeReg, Uid: appUser, Gid: appUser})
	}
	if err == nil {
		err = filepath.WalkDir(s.root, func(file string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			name, _ := filepath.Rel(s.root, file)
			top, _, _ := strings.Cut(name, string(filepath.Separator))
			switch {
			case name == "." && !upper:
				return nil
			case entry.Type() == fs.ModeSocket:
				return nil
			case name != "." && strings.HasPrefix(entry.Name(), runtimecontract.WhiteoutPrefix):
				return fmt.Errorf("disallowed whiteout entry %q", name)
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
			perm := info.Mode().Perm()
			header := &tar.Header{Name: path.Join(prefix, name), Mode: int64(perm), Uid: appUser, Gid: appUser}
			var opened *os.File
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
				opened, err = os.Open(file)
				if errors.Is(err, fs.ErrPermission) && os.Chmod(file, perm|0o400) == nil {
					defer func() { _ = os.Chmod(file, perm) }()
					opened, err = os.Open(file)
				}
			default:
				err = fmt.Errorf("unsupported entry %q", name)
			}
			if opened != nil {
				defer func() { _ = opened.Close() }()
			}
			if err == nil {
				err = archive.WriteHeader(header)
			}
			if err != nil || opened == nil {
				return err
			}
			_, err = io.CopyBuffer(archive, io.LimitReader(opened, header.Size), buffer)
			return err
		})
	}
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
