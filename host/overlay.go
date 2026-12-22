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
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
)

// boot starts the app from the overlay the platform recorded. It returns errdef.ErrNotFound while the registry does not
// hold it yet.
func (s *supervisor) boot(ctx context.Context) error {
	repository := s.repository(s.record.Token)
	_, document, err := oras.FetchBytes(ctx, repository, s.record.Tag, oras.DefaultFetchBytesOptions)
	if err != nil {
		return err
	}
	var manifest ocispec.Manifest
	if json.Unmarshal(document, &manifest) != nil || len(manifest.Layers) == 0 || !protocol.ValidDigest(manifest.Layers[0].Digest.String()) {
		return errors.New("the tag names no overlay")
	}
	overlay, err := content.FetchAll(ctx, repository, manifest.Layers[0])
	if err != nil {
		return err
	}
	if err := s.unpack(bytes.NewReader(overlay)); err != nil {
		return err
	}
	s.unpacked = manifest.Layers[0].Digest
	var reply runtimecontract.BuildReply
	if _, err := s.launch(ctx, &reply); err != nil {
		fmt.Fprint(os.Stderr, reply.Output)
		fmt.Fprintln(os.Stderr, "application did not start:", err)
	}
	return nil
}

// unpack removes what the previous overlay wrote, keeping what the app made beside it, such as its installed
// dependencies, and writes overlay into the source directory.
func (s *supervisor) unpack(overlay io.Reader) error {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	slices.Sort(s.written)
	for _, name := range slices.Backward(s.written) {
		_ = root.Remove(name)
	}
	s.written = nil
	decoder, err := zstd.NewReader(overlay, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
	if err != nil {
		return fmt.Errorf("unpack source: %w", err)
	}
	defer decoder.Close()
	for archive := tar.NewReader(decoder); ; {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			_, err = io.Copy(io.Discard, overlay)
			return err
		}
		if err == nil {
			name := filepath.Clean(header.Name)
			perm := fs.FileMode(header.Mode).Perm()
			if err = root.MkdirAll(filepath.Dir(name), 0o755); err == nil {
				switch header.Typeflag {
				case tar.TypeDir:
					err = root.MkdirAll(name, perm|0o700)
				case tar.TypeReg:
					var file *os.File
					if file, err = root.OpenFile(name, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, perm); err == nil {
						_, err = io.Copy(file, archive)
						err = errors.Join(err, file.Close())
					}
				case tar.TypeSymlink:
					_ = root.RemoveAll(name)
					err = root.Symlink(header.Linkname, name)
				default:
					err = fmt.Errorf("unsupported entry %q", header.Name)
				}
			}
			if err == nil {
				s.written = append(s.written, name)
				continue
			}
		}
		return fmt.Errorf("unpack source: %w", err)
	}
}

const appUser = 10001

// opaque marks the app directory in the lowest frozen layer as an [opaque whiteout], so nothing of the base image shows
// through there.
//
// [opaque whiteout]: https://github.com/opencontainers/image-spec/blob/main/layer.md#opaque-whiteout
const opaque = ".wh..wh..opq"

func (s *supervisor) freeze(ctx context.Context, token string, dependencies []string) (digest.Digest, error) {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()
	repository := s.repository(token)
	dependencies = append(dependencies, ".toolchain")
	image := ocispec.Image{
		Platform: ocispec.Platform{Architecture: runtime.GOARCH, OS: runtime.GOOS},
		Config:   ocispec.ImageConfig{WorkingDir: s.root},
		RootFS:   ocispec.RootFS{Type: "layers"},
	}
	_, base, _ := strings.Cut(os.Getenv(runtimecontract.BaseImageEnv), "@")
	manifest := ocispec.Manifest{
		MediaType:   ocispec.MediaTypeImageManifest,
		Annotations: map[string]string{ocispec.AnnotationBaseImageDigest: base},
	}
	manifest.SchemaVersion = 2
	for _, selected := range []struct{ starts, excluded []string }{
		{dependencies, nil}, {[]string{"."}, append(dependencies, path.Dir(runtimecontract.PlanFile))},
	} {
		var diffID digest.Digest
		layer, err := s.push(ctx, repository, ocispec.MediaTypeImageLayerZstd, func(w io.Writer) (err error) {
			diffID, err = s.layer(w, root.FS(), selected.starts, selected.excluded, len(manifest.Layers) == 0)
			return err
		})
		if err != nil {
			return "", err
		}
		manifest.Layers = append(manifest.Layers, layer)
		image.RootFS.DiffIDs = append(image.RootFS.DiffIDs, diffID)
	}
	if manifest.Config, err = s.push(ctx, repository, ocispec.MediaTypeImageConfig, func(w io.Writer) error {
		return json.NewEncoder(w).Encode(image)
	}); err != nil {
		return "", err
	}
	document, _ := json.Marshal(manifest)
	pushed, err := oras.PushBytes(ctx, repository, ocispec.MediaTypeImageManifest, document)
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

func (s *supervisor) repository(token string) *remote.Repository {
	base := s.record.Location()
	return &remote.Repository{
		Client:    bearerClient{s.client, token},
		Reference: registry.Reference{Registry: base.Host, Repository: s.record.Repository},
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

func (s *supervisor) layer(w io.Writer, fsys fs.FS, starts, excluded []string, lowest bool) (digest.Digest, error) {
	uncompressed := digest.SHA256.Digester()
	encoder, _ := zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
	archive := tar.NewWriter(io.MultiWriter(encoder, uncompressed.Hash()))
	prefix := strings.TrimPrefix(s.root, "/")
	buffer := make([]byte, 32<<10)
	var err error
	if lowest {
		err = archive.WriteHeader(&tar.Header{Name: path.Join(prefix, opaque), Typeflag: tar.TypeReg, Uid: appUser, Gid: appUser})
	}
	for _, start := range starts {
		if err != nil {
			break
		}
		err = fs.WalkDir(fsys, start, func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if slices.Contains(excluded, name) {
				if entry.IsDir() {
					return fs.SkipDir
				}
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
				header.Linkname, err = fs.ReadLink(fsys, name)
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
			file, err := fsys.Open(name)
			if err != nil {
				return err
			}
			_, err = io.CopyBuffer(archive, io.LimitReader(file, header.Size), buffer)
			return errors.Join(err, file.Close())
		})
	}
	err = errors.Join(err, archive.Close(), encoder.Close())
	return uncompressed.Digest(), err
}
