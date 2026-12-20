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
	"net/url"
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
)

// boot starts the app from the overlay the platform recorded. While the registry does not hold it yet, the app waits
// for the first reload.
func (s *supervisor) boot(ctx context.Context) error {
	base := s.record.Location()
	tagged, err := s.send(registryRequest(ctx, s.record.Token, http.MethodGet, base.JoinPath("manifests", s.record.Tag), nil), http.StatusOK, http.StatusNotFound)
	if err != nil || tagged.StatusCode == http.StatusNotFound {
		return err
	}
	var manifest ocispec.Manifest
	err = json.NewDecoder(tagged.Body).Decode(&manifest)
	_ = tagged.Body.Close()
	if err != nil || len(manifest.Layers) == 0 || !protocol.ValidDigest(manifest.Layers[0].Digest.String()) {
		return errors.New("the tag names no overlay")
	}
	blob, err := s.send(registryRequest(ctx, s.record.Token, http.MethodGet, base.JoinPath("blobs", manifest.Layers[0].Digest.String()), nil), http.StatusOK, http.StatusNotFound)
	if err != nil || blob.StatusCode == http.StatusNotFound {
		return err
	}
	if err = s.unpack(blob.Body); err == nil && s.unpacked != manifest.Layers[0].Digest {
		err = errors.New("digest mismatch")
	}
	_ = blob.Body.Close()
	if err != nil {
		return err
	}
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
	digester := digest.SHA256.Digester()
	stream := io.TeeReader(overlay, digester.Hash())
	decoder, err := zstd.NewReader(stream, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
	if err != nil {
		return fmt.Errorf("unpack source: %w", err)
	}
	defer decoder.Close()
	for archive := tar.NewReader(decoder); ; {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			_, err = io.Copy(io.Discard, stream)
		}
		if err == nil && header != nil {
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
		if err != nil {
			return fmt.Errorf("unpack source: %w", err)
		}
		s.unpacked = digester.Digest()
		return nil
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
		layer, err := s.push(ctx, token, ocispec.MediaTypeImageLayerZstd, func(w io.Writer) (err error) {
			diffID, err = s.layer(w, root.FS(), selected.starts, selected.excluded, len(manifest.Layers) == 0)
			return err
		})
		if err != nil {
			return "", err
		}
		manifest.Layers = append(manifest.Layers, layer)
		image.RootFS.DiffIDs = append(image.RootFS.DiffIDs, diffID)
	}
	if manifest.Config, err = s.push(ctx, token, ocispec.MediaTypeImageConfig, func(w io.Writer) error {
		return json.NewEncoder(w).Encode(image)
	}); err != nil {
		return "", err
	}
	document, _ := json.Marshal(manifest)
	reference := digest.FromBytes(document)
	request := registryRequest(ctx, token, http.MethodPut, s.record.Location().JoinPath("manifests", reference.String()), bytes.NewReader(document))
	request.Header.Set(protocol.HeaderContentType, ocispec.MediaTypeImageManifest)
	_, err = s.send(request, http.StatusCreated)
	return reference, err
}

func (s *supervisor) push(ctx context.Context, token, mediaType string, write func(io.Writer) error) (ocispec.Descriptor, error) {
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
	blobs := s.record.Location().JoinPath("blobs")
	held, err := s.send(registryRequest(ctx, token, http.MethodHead, blobs.JoinPath(blob.Digest.String()), nil), http.StatusOK, http.StatusNotFound)
	if err != nil || held.StatusCode == http.StatusOK {
		return blob, err
	}
	started, err := s.send(registryRequest(ctx, token, http.MethodPost, blobs.JoinPath("uploads/"), nil), http.StatusAccepted)
	var location *url.URL
	if err == nil {
		location, err = started.Location()
	}
	if err != nil {
		return blob, err
	}
	query := location.Query()
	query.Set("digest", blob.Digest.String())
	location.RawQuery = query.Encode()
	upload := registryRequest(ctx, token, http.MethodPut, location, file)
	upload.ContentLength = blob.Size
	upload.Header.Set(protocol.HeaderContentType, "application/octet-stream")
	_, err = s.send(upload, http.StatusCreated)
	return blob, err
}

func registryRequest(ctx context.Context, token, method string, target *url.URL, body io.Reader) *http.Request {
	request, _ := http.NewRequestWithContext(ctx, method, target.String(), body)
	request.Header.Set(protocol.HeaderAuthorization, protocol.BearerPrefix+token)
	if method == http.MethodGet {
		request.Header.Set("Accept", ocispec.MediaTypeImageManifest)
	}
	return request
}

func (s *supervisor) send(request *http.Request, statuses ...int) (*http.Response, error) {
	response, err := s.client.Do(request)
	if err != nil {
		return nil, err
	}
	ok := slices.Contains(statuses, response.StatusCode)
	if !ok || request.Method != http.MethodGet || response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
	}
	if !ok {
		return nil, fmt.Errorf("registry answered %d", response.StatusCode)
	}
	return response, nil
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
