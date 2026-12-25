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
	"syscall"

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
	// held is the content of a file that changed too shortly before it was traced for a later change to show in its
	// change time.
	held string
}

// entry is what an overlay holds at a path: a directory, a link and where it points, or a file and its bytes' digest.
type entry struct {
	mode fs.FileMode
	held string
}

// staged is an overlay unpacked beside the source directory, with the recipe of its project.
type staged struct {
	overlay ocispec.Descriptor
	profile recipe.Profile
	dir     string
	entries map[string]entry
	steps   recipe.Recipe
	// install is the key of what the overlay's install produces.
	install digest.Digest
}

// installs reports whether next's install is due on what the source directory holds.
func (next *staged) installs(held tree) bool {
	return next.steps.Open || next.install != held.installed
}

// beside names the directory where the supervisor keeps its own files, on the source directory's volume.
func (s *supervisor) beside() string { return s.root + ".staging" }

// stage unpacks overlay source of repository into a directory of its own beside the source directory, and reads its
// recipe there. Nothing the app runs from changes and no other request is held up, so an overlay that is refused
// costs nothing. The caller removes the directory.
func (s *supervisor) stage(ctx context.Context, repository *remote.Repository, source string, profile recipe.Profile) (*staged, error) {
	dir, err := os.MkdirTemp(s.beside(), "next-")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errUnusable, err)
	}
	next := &staged{profile: profile, dir: dir, entries: map[string]entry{}}
	if err := s.fill(ctx, next, repository, source); err != nil {
		_ = remove(dir)
		return nil, err
	}
	return next, nil
}

func (s *supervisor) fill(ctx context.Context, next *staged, repository *remote.Repository, source string) error {
	root, err := os.OpenRoot(next.dir)
	if err != nil {
		return fmt.Errorf("%w: %w", errUnusable, err)
	}
	defer func() { _ = root.Close() }()
	described, blob, err := repository.Blobs().FetchReference(ctx, source)
	if errors.Is(err, errdef.ErrNotFound) {
		return fault{errors.New("the app's repository holds no such source"), http.StatusNotFound}
	}
	if err != nil {
		return fault{fmt.Errorf("fetch source: %w", err), http.StatusBadGateway}
	}
	defer func() { _ = blob.Close() }()
	next.overlay = described
	// Bytes that are not the ones the digest names say nothing about the overlay: that is the registry's fault, or
	// the network's, and not the caller's.
	verified := content.NewVerifyReader(blob, described)
	unpacked := next.unpack(root, verified)
	if _, err = io.Copy(io.Discard, verified); err == nil {
		err = verified.Verify()
	}
	switch {
	case errors.Is(unpacked, syscall.ENOSPC):
		return fmt.Errorf("%w: %w", errUnusable, unpacked)
	case err != nil:
		return fault{fmt.Errorf("fetch source: %w", err), http.StatusBadGateway}
	case unpacked != nil:
		return fault{fmt.Errorf("unpack source: %w", unpacked), http.StatusBadRequest}
	}
	for _, name := range s.seeded {
		if _, held := next.entries[name]; held {
			return fault{fmt.Errorf("the source holds %s, which is where the pod keeps its toolchains", name), http.StatusBadRequest}
		}
	}
	if next.steps, err = recipe.Read(root.FS(), next.profile); err == nil {
		next.install, err = installKey(root.FS(), next.steps, next.profile)
	}
	if err != nil {
		return fault{err, http.StatusBadRequest}
	}
	return nil
}

func (next *staged) unpack(root *os.Root, overlay io.Reader) error {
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
		// A path's directories come with it.
		dir := filepath.Dir(name)
		if header.Typeflag == tar.TypeDir {
			dir = name
		}
		for at := dir; at != "."; at = filepath.Dir(at) {
			there, held := next.entries[at]
			if held && !there.mode.IsDir() {
				return fmt.Errorf("%q is in %s, which is not a directory", header.Name, at)
			}
			if !held {
				next.entries[at] = entry{mode: fs.ModeDir | 0o755}
			}
		}
		if err := root.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		switch header.Typeflag {
		case tar.TypeDir:
			if name != "." {
				next.entries[name] = entry{mode: fs.ModeDir | perm | 0o700}
			}
		case tar.TypeReg:
			file, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
			if err != nil {
				return err
			}
			sum := digest.SHA256.Digester()
			_, err = io.Copy(io.MultiWriter(file, sum.Hash()), archive)
			if err = errors.Join(err, file.Chmod(perm), file.Close()); err != nil {
				return err
			}
			next.entries[name] = entry{mode: perm, held: sum.Digest().Encoded()}
		case tar.TypeSymlink:
			if err := root.Symlink(header.Linkname, name); err != nil {
				return err
			}
			next.entries[name] = entry{mode: fs.ModeSymlink, held: header.Linkname}
		default:
			return fmt.Errorf("unsupported entry %q", header.Name)
		}
	}
}

// apply makes the source directory hold next's overlay, beside what the app's tools made there. It looks at what is
// on disk, because a tool can have changed any of it: what a tool removed, or put something else in the place of, is
// brought again, and nothing is changed through a link. A file that is there, and that neither the save nor a due
// install asks anew, stays as it is, with what a tool may have written into it.
func (s *supervisor) apply(next *staged) error {
	// An install starts from the overlay's files exactly: what an earlier one wrote into a lockfile is not the save's.
	exactly := next.installs(s.held)
	for _, name := range slices.Sorted(maps.Keys(next.entries)) {
		brought, path := next.entries[name], filepath.Join(s.root, name)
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
		case there.Mode().Type() == brought.mode.Type() && (exactly && read(path) == brought || !exactly && s.held.entries[name] == brought):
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
			err = os.Link(filepath.Join(next.dir, name), path)
		}
		if err != nil {
			return err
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
		if _, stays := next.entries[name]; !stays && there[name] {
			// A directory stays if tools put something in it.
			if err := os.Remove(filepath.Join(s.root, name)); err != nil && !errors.Is(err, syscall.ENOTEMPTY) {
				return err
			}
		}
	}
	return nil
}

// traceOf returns the trace of what is at path, with its content if that is asked for and it has any.
func traceOf(path string, content bool) (trace, error) {
	var there unix.Stat_t
	if err := unix.Lstat(path, &there); err != nil {
		return trace{}, err
	}
	t, kind := trace{mode: uint32(there.Mode), inode: there.Ino}, there.Mode&unix.S_IFMT
	if kind != unix.S_IFDIR {
		t.size, t.changed = there.Size, there.Ctim
	}
	if content && (kind == unix.S_IFREG || kind == unix.S_IFLNK) {
		t.held = read(path).held
	}
	return t, nil
}

// scan traces every path in the source directory. It returns nothing if it cannot.
func (s *supervisor) scan() map[string]trace {
	// A file made now has the time that the volume's clock, which is coarse, gives to a change made now.
	clock, err := os.CreateTemp(s.beside(), "clock-")
	if err != nil {
		return nil
	}
	defer func() { _ = clock.Close(); _ = os.Remove(clock.Name()) }()
	now, err := traceOf(clock.Name(), false)
	left := map[string]trace{}
	if err == nil {
		err = filepath.WalkDir(s.root, func(path string, _ fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			t, err := traceOf(path, false)
			if err == nil && t.changed.Nano() >= now.changed.Nano() {
				t, err = traceOf(path, true)
			}
			left[path] = t
			return err
		})
	}
	if err != nil {
		return nil
	}
	return left
}

// madeByCLI are the directories of a project that the CLI fills when it packs an overlay, each time as it needs.
var madeByCLI = []string{".holon", "generated", "holon"}

// resume puts the source directory back to how the build before left it after its install, and reports whether next's
// build can go on from there. It can where a build from the seed would come to the same: the install is the same and
// runs none of the project's scripts, the project's own files are the same, and nothing the install left has changed
// since. What was made since is removed. Otherwise the directory is left in no particular state.
func (s *supervisor) resume(next *staged) bool {
	if s.held.left == nil || next.installs(s.held) {
		return false
	}
	alike := func(one, other map[string]entry) bool {
		for name, brought := range one {
			top, _, _ := strings.Cut(name, "/")
			if there, both := other[name]; both && there != brought || !both && !slices.Contains(madeByCLI, top) {
				return false
			}
		}
		return true
	}
	if !alike(next.entries, s.held.entries) || !alike(s.held.entries, next.entries) {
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
		if now, err := traceOf(path, left.held != ""); err != nil || now != left {
			return fmt.Errorf("%s changed: %w", path, err)
		}
		return nil
	}) == nil && found == len(s.held.left)
}

// read returns the file or link at path as an overlay would hold it, or nothing if it cannot be read.
func read(path string) entry {
	there, err := os.Lstat(path)
	if err != nil {
		return entry{}
	}
	if there.Mode().Type() == fs.ModeSymlink {
		target, _ := os.Readlink(path)
		return entry{mode: fs.ModeSymlink, held: target}
	}
	file, err := os.Open(path)
	if err != nil {
		return entry{}
	}
	defer func() { _ = file.Close() }()
	sum, _ := digest.SHA256.FromReader(file)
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

// installKey names what steps' install starts from: its commands, the profile they are for, and the bytes of the
// files that decide their result.
func installKey(source fs.FS, steps recipe.Recipe, profile recipe.Profile) (digest.Digest, error) {
	key := digest.SHA256.Digester()
	_ = json.NewEncoder(key.Hash()).Encode([]any{profile, steps.Install})
	for _, name := range steps.Inputs {
		data, err := fs.ReadFile(source, name)
		if err != nil {
			return "", err
		}
		_, _ = fmt.Fprintf(key.Hash(), "%s\x00%d\x00", name, len(data))
		_, _ = key.Hash().Write(data)
	}
	return key.Digest(), nil
}

// empty leaves the source directory holding the seed alone.
func (s *supervisor) empty() error {
	s.held = tree{}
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

// freeze pushes to repository the image of the source directory on the runtime image, which this pod's image is built
// on: that image's layers, then what installs and builds added to the directory, then what next's overlay brought. The
// image starts the app as a reload does. An overlay frozen before on the same image, with the same labels, has the
// image it had then: tools do not all write the same bytes twice, and one source is one image.
func (s *supervisor) freeze(ctx context.Context, repository, base *remote.Repository, next *staged, build runtimecontract.Build) (digest.Digest, error) {
	_, pinned, _ := strings.Cut(os.Getenv(runtimecontract.BaseImageEnv), "@")
	labels := build.Freeze.Labels
	asked, _ := json.Marshal([]any{next.overlay.Digest, build.Page, pinned, runtime.GOARCH, labels})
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
	var err error
	if !upper {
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
			case entry.Type() == fs.ModeSocket || name == "." && !upper:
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
	}
	err = errors.Join(err, archive.Close(), encoder.Close())
	return uncompressed.Digest(), err
}

// record tags overlay as the one this pod runs, which is what the pod starts from next time.
func record(ctx context.Context, repository *remote.Repository, tag string, overlay ocispec.Descriptor, page bool) error {
	overlay.MediaType = runtimecontract.OverlayMediaType
	manifest := ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: ocispec.MediaTypeImageManifest,
		ArtifactType: runtimecontract.OverlayMediaType, Config: ocispec.DescriptorEmptyJSON, Layers: []ocispec.Descriptor{overlay},
	}
	if page {
		manifest.Annotations = map[string]string{runtimecontract.PageAnnotation: "true"}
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

// recorded reads the overlay tagged in repository, or nothing if none is.
func recorded(ctx context.Context, repository *remote.Repository, tag string) (*runtimecontract.Reload, error) {
	_, document, err := oras.FetchBytes(ctx, repository, tag, oras.DefaultFetchBytesOptions)
	var manifest ocispec.Manifest
	switch {
	case errors.Is(err, errdef.ErrNotFound):
		return nil, nil
	case err != nil:
		return nil, err
	case json.Unmarshal(document, &manifest) != nil || len(manifest.Layers) != 1 || !protocol.ValidDigest(manifest.Layers[0].Digest.String()):
		return nil, errors.New("the tag names no overlay")
	}
	return &runtimecontract.Reload{Source: manifest.Layers[0].Digest.String(), Page: manifest.Annotations[runtimecontract.PageAnnotation] == "true"}, nil
}
