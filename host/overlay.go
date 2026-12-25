package host

import (
	"archive/tar"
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
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
)

// tree is what the source directory holds: an overlay's files, and beside them what the app's tools made there.
type tree struct {
	source  digest.Digest
	profile recipe.Profile
	// entries are the paths the overlay brought, and what it brought there.
	entries map[string]entry
	// installed is the key of the install that last ran to its end there.
	installed digest.Digest
	// torn says that a tool was cut short there, so what it left is no working directory to go on from.
	torn bool
}

// entry is what an overlay holds at a path: a directory, a link and where it points, or a file and its bytes.
type entry struct {
	mode fs.FileMode
	held string
}

// staged is an overlay unpacked beside the source directory, with the recipe of its project.
type staged struct {
	source  digest.Digest
	profile recipe.Profile
	dir     string
	entries map[string]entry
	steps   recipe.Recipe
	// install is the key of what the overlay's install produces.
	install digest.Digest
}

// stage unpacks overlay source of repository into a directory of its own beside the source directory, and reads its
// recipe there. Nothing the app runs from changes and no other request is held up, so an overlay that is refused
// costs nothing.
func (s *supervisor) stage(ctx context.Context, repository *remote.Repository, source digest.Digest, profile recipe.Profile) (next *staged, status int, err error) {
	next = &staged{source: source, profile: profile, entries: map[string]entry{}}
	if next.dir, err = os.MkdirTemp(filepath.Dir(s.root), ".next-"); err != nil {
		return nil, http.StatusInternalServerError, err
	}
	defer func(dir string) {
		if err != nil {
			_ = remove(dir)
		}
	}(next.dir)
	root, err := os.OpenRoot(next.dir)
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	defer func() { _ = root.Close() }()
	blob, err := repository.Blobs().Resolve(ctx, source.String())
	if errors.Is(err, errdef.ErrNotFound) {
		return nil, http.StatusNotFound, errors.New("the app's repository holds no such source")
	}
	var overlay io.ReadCloser
	if err == nil {
		overlay, err = repository.Blobs().Fetch(ctx, blob)
	}
	if err != nil {
		return nil, http.StatusBadGateway, fmt.Errorf("fetch source: %w", err)
	}
	defer func() { _ = overlay.Close() }()
	// Bytes that are not the ones the digest names say nothing about the overlay: that is the registry's fault, or
	// the network's, and not the caller's.
	verified := content.NewVerifyReader(overlay, blob)
	unpacked := next.unpack(root, verified)
	if _, err := io.Copy(io.Discard, verified); err != nil {
		return nil, http.StatusBadGateway, fmt.Errorf("fetch source: %w", err)
	}
	if err := verified.Verify(); err != nil {
		return nil, http.StatusBadGateway, fmt.Errorf("fetch source: %w", err)
	}
	if unpacked != nil {
		return nil, http.StatusBadRequest, fmt.Errorf("unpack source: %w", unpacked)
	}
	if i := slices.IndexFunc(s.seeded, func(name string) bool { _, held := next.entries[name]; return held }); i >= 0 {
		return nil, http.StatusBadRequest, fmt.Errorf("the source holds %s, which is where the pod keeps its toolchains", s.seeded[i])
	}
	if next.steps, err = recipe.Read(root.FS(), profile); err == nil {
		next.install, err = installKey(root.FS(), next.steps, profile)
	}
	if err != nil {
		return nil, http.StatusBadRequest, err
	}
	return next, http.StatusOK, nil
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
		name := filepath.Clean(header.Name)
		perm := fs.FileMode(header.Mode).Perm()
		var brought entry
		if err = root.MkdirAll(filepath.Dir(name), 0o755); err == nil {
			switch header.Typeflag {
			case tar.TypeDir:
				brought = entry{mode: fs.ModeDir | perm | 0o700}
				if err = root.MkdirAll(name, brought.mode.Perm()); err == nil && name != "." {
					err = root.Chmod(name, brought.mode.Perm())
				}
			case tar.TypeReg:
				var file *os.File
				if file, err = root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm); err == nil {
					bytes := digest.SHA256.Digester()
					_, err = io.Copy(io.MultiWriter(file, bytes.Hash()), archive)
					err = errors.Join(err, file.Chmod(perm), file.Close())
					brought = entry{mode: perm, held: bytes.Digest().Encoded()}
				}
			case tar.TypeSymlink:
				brought = entry{mode: fs.ModeSymlink, held: header.Linkname}
				err = root.Symlink(header.Linkname, name)
			default:
				err = fmt.Errorf("unsupported entry %q", header.Name)
			}
		}
		if err != nil {
			return err
		}
		if name == "." {
			continue
		}
		next.entries[name] = brought
		// A path's directories come with it.
		for parent := filepath.Dir(name); parent != "."; parent = filepath.Dir(parent) {
			if _, held := next.entries[parent]; held {
				break
			}
			next.entries[parent] = entry{mode: fs.ModeDir | 0o755}
		}
	}
}

// apply makes the source directory hold next's overlay. It deletes what the overlay there before brought and next
// does not, and puts in place what next brings that differs: a file a save did not change is not written again.
// Everything else in the directory stays as the app's tools left it, as in a working directory, and gives way only
// where it stands in the place of something next brings.
func (s *supervisor) apply(next *staged) error {
	beside, err := os.OpenRoot(filepath.Dir(s.root))
	if err != nil {
		return err
	}
	defer func() { _ = beside.Close() }()
	at := func(name string) string { return filepath.Join(filepath.Base(s.root), name) }
	// change does to a path what a save asks, also in a directory that a tool left refusing writes.
	change := func(name string, do func() error) error {
		err := do()
		if errors.Is(err, fs.ErrPermission) {
			_ = beside.Chmod(filepath.Dir(at(name)), 0o755)
			err = do()
		}
		return err
	}
	var gone []string
	for name := range s.held.entries {
		if _, stays := next.entries[name]; !stays {
			gone = append(gone, name)
		}
	}
	// What a directory holds goes before the directory, which stays if tools put something there.
	slices.Sort(gone)
	slices.Reverse(gone)
	for _, name := range gone {
		err := change(name, func() error { return beside.Remove(at(name)) })
		if err != nil && !errors.Is(err, fs.ErrNotExist) && !(s.held.entries[name].mode.IsDir() && errors.Is(err, syscall.ENOTEMPTY)) {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(next.entries)) {
		brought := next.entries[name]
		if s.held.entries[name] == brought {
			continue
		}
		there, err := beside.Lstat(at(name))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		switch {
		case brought.mode.IsDir():
			if there != nil && !there.IsDir() {
				if err := change(name, func() error { return beside.Remove(at(name)) }); err != nil {
					return err
				}
				there = nil
			}
			if there == nil {
				err = change(name, func() error { return beside.Mkdir(at(name), brought.mode.Perm()) })
			}
			if err = errors.Join(err, beside.Chmod(at(name), brought.mode.Perm())); err != nil {
				return err
			}
		default:
			if there != nil && there.IsDir() {
				if err := change(name, func() error { return remove(filepath.Join(s.root, name)) }); err != nil {
					return err
				}
			}
			if err := change(name, func() error { return beside.Rename(filepath.Join(filepath.Base(next.dir), name), at(name)) }); err != nil {
				return err
			}
		}
	}
	return nil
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
// on: that image's layers,
// then what installs and builds added to the directory, then what next's overlay brought. The image starts the app as
// a sync does. An overlay frozen before on the same image, with the same labels, has the image it had then: tools do
// not all write the same bytes twice, and one source is one image.
func (s *supervisor) freeze(ctx context.Context, repository, base *remote.Repository, next *staged, build runtimecontract.Build, output io.Writer) (digest.Digest, error) {
	_, pinned, _ := strings.Cut(os.Getenv(runtimecontract.BaseImageEnv), "@")
	labels := build.Freeze.Labels
	asked, _ := json.Marshal([]any{next.source, build.Page, pinned, labels})
	memo := "holon-frozen-" + digest.FromBytes(asked).Encoded()
	if before, err := repository.Resolve(ctx, memo); err == nil {
		return before.Digest, nil
	} else if !errors.Is(err, errdef.ErrNotFound) {
		return "", err
	}
	var manifest ocispec.Manifest
	var image ocispec.Image
	described, document, err := oras.FetchBytes(ctx, base, pinned, oras.DefaultFetchBytesOptions)
	if err == nil && described.MediaType == ocispec.MediaTypeImageIndex {
		var index ocispec.Index
		_ = json.Unmarshal(document, &index)
		i := slices.IndexFunc(index.Manifests, func(m ocispec.Descriptor) bool {
			return m.Platform != nil && m.Platform.OS == runtime.GOOS && m.Platform.Architecture == runtime.GOARCH
		})
		if i < 0 {
			return "", fmt.Errorf("the development image has no %s/%s image", runtime.GOOS, runtime.GOARCH)
		}
		described = index.Manifests[i]
		document, err = content.FetchAll(ctx, base, described)
	}
	if err == nil {
		if err = json.Unmarshal(document, &manifest); err == nil {
			document, err = content.FetchAll(ctx, base, manifest.Config)
		}
	}
	if err == nil {
		err = json.Unmarshal(document, &image)
	}
	if err != nil {
		return "", fmt.Errorf("read the development image: %w", err)
	}
	// Pruning takes the install apart, so a later request installs again.
	if len(next.steps.Prune) != 0 {
		s.held.installed = ""
		err := s.run(ctx, ctx, next.steps.Prune, output, buildEnvironment)
		if s.held.torn = ctx.Err() != nil; err != nil {
			return "", err
		}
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
	if len(labels) != 0 && image.Config.Labels == nil {
		image.Config.Labels = map[string]string{}
	}
	for name, value := range labels {
		image.Config.Labels[name] = value
	}
	// The base image's entrypoint is its init, under which the app starts, and its environment is the app's.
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
	file, err := os.CreateTemp(filepath.Dir(s.root), ".blob-*")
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

// record tags reload's overlay as the one this pod runs, which is what the pod starts from next time. The pod writes
// the tag in its own turn, after the app started, so the tag and the pod name the same overlay in the same order.
func record(ctx context.Context, repository *remote.Repository, tag string, reload runtimecontract.Reload) error {
	layer, err := repository.Blobs().Resolve(ctx, reload.Source)
	if err != nil {
		return err
	}
	layer.MediaType = runtimecontract.OverlayMediaType
	annotations := map[string]string{}
	if reload.Page {
		annotations[runtimecontract.PageAnnotation] = "true"
	}
	manifest, err := oras.PackManifest(ctx, repository, oras.PackManifestVersion1_1, runtimecontract.OverlayMediaType,
		oras.PackManifestOptions{Layers: []ocispec.Descriptor{layer}, ManifestAnnotations: annotations})
	if err != nil {
		return err
	}
	return repository.Tag(ctx, manifest, tag)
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
