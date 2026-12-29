package cas

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
)

var (
	ErrDigestMismatch      = errors.New("digest mismatch")
	ErrSizeMismatch        = errors.New("size mismatch")
	ErrInsufficientStorage = errors.New("insufficient storage")
)

// Store is an immutable content-addressed blob store backed by <dir>/sha256/<2hex>/<64hex>.
// Blobs are written atomically via <dir>/tmp with 0444 permissions and verified by SHA-256.
type Store struct {
	dir    string
	tmpDir string
}

// NewStore initializes a Store rooted at dir.
func NewStore(dir string) (*Store, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("cas: empty store directory")
	}
	clean := filepath.Clean(dir)
	shaDir := filepath.Join(clean, "sha256")
	tmpDir := filepath.Join(clean, "tmp")
	if err := os.MkdirAll(shaDir, 0o755); err != nil {
		return nil, wrapStorageErr(fmt.Errorf("cas: mkdir sha256: %w", err))
	}
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return nil, wrapStorageErr(fmt.Errorf("cas: mkdir tmp: %w", err))
	}
	return &Store{dir: clean, tmpDir: tmpDir}, nil
}

// BlobPath validates digest ("sha256:<64 lowercase hex>") and returns its on-disk path.
func (s *Store) BlobPath(digest string) (string, error) {
	hexPart, err := parseSHA256Digest(digest)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.dir, "sha256", hexPart[:2], hexPart), nil
}

// Has reports whether a verified regular blob for digest exists in the store.
func (s *Store) Has(digest string) bool {
	p, err := s.BlobPath(digest)
	if err != nil {
		return false
	}
	info, err := os.Stat(p)
	return err == nil && info.Mode().IsRegular()
}

// Open opens the immutable blob for digest for reading.
func (s *Store) Open(digest string) (io.ReadCloser, error) {
	p, err := s.BlobPath(digest)
	if err != nil {
		return nil, err
	}
	return os.Open(p)
}

// Put streams r into the store under digest, verifying its exact SHA-256 digest.
// Even when Has(digest) is already true, Put drains and verifies r so callers
// cannot slip corrupt payloads past Put.
func (s *Store) Put(digest string, r io.Reader) error {
	return s.PutSized(digest, -1, r)
}

// PutSized streams r into the store under digest, enforcing expectedSize (when >= 0)
// and runtimecontract.MaxSyncBlobFrameBytes before completing writes.
func (s *Store) PutSized(digest string, expectedSize int64, r io.Reader) error {
	if r == nil {
		return errors.New("cas: nil reader")
	}
	blobPath, err := s.BlobPath(digest)
	if err != nil {
		return err
	}

	maxBytes := int64(runtimecontract.MaxSyncBlobFrameBytes)
	if expectedSize >= 0 {
		if expectedSize > maxBytes {
			return fmt.Errorf("%w: expected size %d exceeds max frame bytes %d", ErrSizeMismatch, expectedSize, maxBytes)
		}
		maxBytes = expectedSize
	}
	limited := io.LimitReader(r, maxBytes+1)

	if info, statErr := os.Stat(blobPath); statErr == nil && info.Mode().IsRegular() {
		h := sha256.New()
		n, err := io.Copy(h, limited)
		if err != nil {
			return wrapStorageErr(err)
		}
		if n > maxBytes || (expectedSize >= 0 && n != expectedSize) || (expectedSize >= 0 && info.Size() != expectedSize) {
			return fmt.Errorf("%w: expected %d bytes, got %d", ErrSizeMismatch, expectedSize, n)
		}
		got := "sha256:" + hex.EncodeToString(h.Sum(nil))
		if got != digest {
			return fmt.Errorf("%w: expected %s, got %s", ErrDigestMismatch, digest, got)
		}
		return nil
	}

	if err := os.MkdirAll(filepath.Dir(blobPath), 0o755); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: mkdir shard: %w", err))
	}
	tmpFile, err := os.CreateTemp(s.tmpDir, "put-*")
	if err != nil {
		return wrapStorageErr(fmt.Errorf("cas: create temp: %w", err))
	}
	tmpPath := tmpFile.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()

	h := sha256.New()
	n, err := io.Copy(tmpFile, io.TeeReader(limited, h))
	if err != nil {
		_ = tmpFile.Close()
		return wrapStorageErr(fmt.Errorf("cas: write temp: %w", err))
	}
	if err := tmpFile.Close(); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: close temp: %w", err))
	}
	if n > maxBytes || (expectedSize >= 0 && n != expectedSize) {
		return fmt.Errorf("%w: expected %d bytes, got %d", ErrSizeMismatch, expectedSize, n)
	}

	got := "sha256:" + hex.EncodeToString(h.Sum(nil))
	if got != digest {
		return fmt.Errorf("%w: expected %s, got %s", ErrDigestMismatch, digest, got)
	}

	if err := os.Chmod(tmpPath, 0o444); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: chmod blob: %w", err))
	}
	if err := os.Rename(tmpPath, blobPath); err != nil {
		return wrapStorageErr(fmt.Errorf("cas: promote blob: %w", err))
	}
	committed = true
	return nil
}

// PutStream streams r once to a temporary file while computing its SHA-256
// digest and byte length, promoting it atomically if not already stored.
func (s *Store) PutStream(r io.Reader) (string, int64, error) {
	if r == nil {
		return "", 0, errors.New("cas: nil reader")
	}
	tmpFile, err := os.CreateTemp(s.tmpDir, "put-*")
	if err != nil {
		return "", 0, wrapStorageErr(fmt.Errorf("cas: create temp: %w", err))
	}
	tmpPath := tmpFile.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()

	h := sha256.New()
	n, err := io.Copy(tmpFile, io.TeeReader(r, h))
	if err != nil {
		_ = tmpFile.Close()
		return "", 0, wrapStorageErr(fmt.Errorf("cas: write temp: %w", err))
	}
	if err := tmpFile.Close(); err != nil {
		return "", 0, wrapStorageErr(fmt.Errorf("cas: close temp: %w", err))
	}

	digest := "sha256:" + hex.EncodeToString(h.Sum(nil))
	if s.Has(digest) {
		return digest, n, nil
	}

	blobPath, err := s.BlobPath(digest)
	if err != nil {
		return "", 0, err
	}
	if err := os.MkdirAll(filepath.Dir(blobPath), 0o755); err != nil {
		return "", 0, wrapStorageErr(fmt.Errorf("cas: mkdir shard: %w", err))
	}
	if err := os.Chmod(tmpPath, 0o444); err != nil {
		return "", 0, wrapStorageErr(fmt.Errorf("cas: chmod blob: %w", err))
	}
	if err := os.Rename(tmpPath, blobPath); err != nil {
		return "", 0, wrapStorageErr(fmt.Errorf("cas: promote blob: %w", err))
	}
	committed = true
	return digest, n, nil
}

// PutFrame stores a single wire sync blob frame, transparently decompressing zstd frames
// with decompressed output bounded by runtimecontract.MaxSyncBlobFrameBytes.
func (s *Store) PutFrame(frame *runtimecontract.SyncBlobFrame) error {
	return s.PutFrameSized(frame, -1)
}

// PutFrameSized stores a single wire sync blob frame while bounding decompressed
// output to expectedSize (when >= 0) and runtimecontract.MaxSyncBlobFrameBytes.
func (s *Store) PutFrameSized(frame *runtimecontract.SyncBlobFrame, expectedSize int64) error {
	if frame == nil || frame.Body == nil {
		return errors.New("cas: nil sync blob frame")
	}
	switch frame.Encoding {
	case runtimecontract.BlobRaw:
		if expectedSize >= 0 && frame.Length != uint64(expectedSize) {
			return fmt.Errorf("%w: raw frame length %d != expected %d", ErrSizeMismatch, frame.Length, expectedSize)
		}
		return s.PutSized(frame.Digest, expectedSize, frame.Body)
	case runtimecontract.BlobZstd:
		dec, err := zstd.NewReader(frame.Body, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return fmt.Errorf("cas: zstd init: %w", err)
		}
		defer dec.Close()
		return s.PutSized(frame.Digest, expectedSize, dec)
	default:
		return fmt.Errorf("cas: unsupported blob encoding %d", frame.Encoding)
	}
}

// VerifyTreeSizes checks that every KindFile entry's declared Size in tree matches
// the actual byte length of its stored CAS blob.
func (s *Store) VerifyTreeSizes(tree runtimecontract.TreeManifest) error {
	checkMap := func(entries map[string]runtimecontract.FileEntry) error {
		for rel, e := range entries {
			if e.Kind != runtimecontract.KindFile {
				continue
			}
			bp, err := s.BlobPath(e.Digest)
			if err != nil {
				return fmt.Errorf("cas: %s: %w", rel, err)
			}
			info, err := os.Stat(bp)
			if err != nil {
				return fmt.Errorf("cas: stat %s: %w", rel, err)
			}
			if info.Size() != e.Size {
				return fmt.Errorf("cas: %s: %w: declared %d != stored %d", rel, ErrSizeMismatch, e.Size, info.Size())
			}
		}
		return nil
	}
	if err := checkMap(tree.Files); err != nil {
		return err
	}
	return checkMap(tree.Generated)
}

// Missing returns the sorted unique digests required by tree that are not yet stored.
func (s *Store) Missing(tree runtimecontract.TreeManifest) ([]string, error) {
	if err := tree.Validate(); err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	var missing []string
	checkMap := func(entries map[string]runtimecontract.FileEntry) error {
		for _, e := range entries {
			if e.Kind != runtimecontract.KindFile {
				continue
			}
			if _, err := s.BlobPath(e.Digest); err != nil {
				return err
			}
			if _, ok := seen[e.Digest]; ok {
				continue
			}
			seen[e.Digest] = struct{}{}
			if !s.Has(e.Digest) {
				missing = append(missing, e.Digest)
			}
		}
		return nil
	}
	if err := checkMap(tree.Files); err != nil {
		return nil, err
	}
	if err := checkMap(tree.Generated); err != nil {
		return nil, err
	}
	slices.Sort(missing)
	return missing, nil
}

func parseSHA256Digest(digest string) (string, error) {
	if len(digest) != len("sha256:")+64 || !strings.HasPrefix(digest, "sha256:") {
		return "", fmt.Errorf("cas: invalid digest %q", digest)
	}
	hexPart := digest[len("sha256:"):]
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", fmt.Errorf("cas: invalid digest %q", digest)
		}
	}
	return hexPart, nil
}

func wrapStorageErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.ENOSPC) {
		return fmt.Errorf("%w: %w", ErrInsufficientStorage, err)
	}
	return err
}
