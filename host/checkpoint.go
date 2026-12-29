package host

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/holon-sh/runtime/pkg/cas"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/errcode"
)

const (
	checkpointUID            = 10001
	checkpointGID            = 10001
	tokenCacheTTL            = 30 * time.Second
	checkpointAttemptTimeout = 30 * time.Second
	maxPlanJSONBytes         = 4 << 20
)

var checkpointRetryBackoffs = []time.Duration{
	75 * time.Millisecond,
	200 * time.Millisecond,
}

func readCheckpointRecord(filePath string) (runtimecontract.CheckpointRecord, error) {
	var record runtimecontract.CheckpointRecord
	data, err := os.ReadFile(filePath)
	if err != nil {
		return record, fmt.Errorf("read checkpoint file: %w", err)
	}
	if err := protocol.DecodeJSONNonNull(data, &record); err != nil {
		return record, fmt.Errorf("decode checkpoint file: %w", err)
	}
	if record.Location() == nil {
		return record, errors.New("invalid checkpoint record")
	}
	return record, nil
}

type tokenAuthCache struct {
	mu      sync.Mutex
	entries map[[32]byte]time.Time
}

func newTokenAuthCache() *tokenAuthCache {
	return &tokenAuthCache{entries: make(map[[32]byte]time.Time)}
}

func tokenCacheKey(record runtimecontract.CheckpointRecord, token string) [32]byte {
	h := sha256.New()
	_, _ = io.WriteString(h, record.Registry)
	_, _ = h.Write([]byte{0})
	_, _ = io.WriteString(h, record.Repository)
	_, _ = h.Write([]byte{0})
	_, _ = io.WriteString(h, token)
	var key [32]byte
	h.Sum(key[:0])
	return key
}

func (c *tokenAuthCache) get(key [32]byte, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	exp, ok := c.entries[key]
	if !ok {
		return false
	}
	if !now.Before(exp) {
		delete(c.entries, key)
		return false
	}
	return true
}

func (c *tokenAuthCache) put(key [32]byte, exp time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if len(c.entries) >= 64 {
		for k, v := range c.entries {
			if !now.Before(v) {
				delete(c.entries, k)
			}
		}
	}
	c.entries[key] = exp
}

type jwtAccessEntry struct {
	Type    string   `json:"type"`
	Name    string   `json:"name"`
	Actions []string `json:"actions"`
}

func inspectJWTPushAccess(token, repository string) (expTime time.Time, statusCode int, err error) {
	if strings.Count(token, ".") != 2 {
		return time.Time{}, 0, nil
	}
	var raw map[string]json.RawMessage
	if err := runtimecontract.DecodeContextClaims(token, &raw); err != nil {
		return time.Time{}, 0, nil
	}
	if expRaw, ok := raw["exp"]; ok {
		var expSec float64
		if json.Unmarshal(expRaw, &expSec) == nil && expSec > 0 {
			expTime = time.Unix(int64(expSec), 0)
			if !time.Now().Before(expTime) {
				return time.Time{}, http.StatusUnauthorized, errors.New("checkpoint token expired")
			}
		}
	}
	accessRaw, hasAccess := raw["access"]
	if !hasAccess {
		return expTime, 0, nil
	}
	var entries []jwtAccessEntry
	if err := json.Unmarshal(accessRaw, &entries); err != nil {
		return time.Time{}, http.StatusForbidden, errors.New("invalid token access claim")
	}
	for _, entry := range entries {
		if (entry.Type == "" || entry.Type == "repository") &&
			entry.Name == repository &&
			(slices.Contains(entry.Actions, "push") || slices.Contains(entry.Actions, "*")) {
			return expTime, 0, nil
		}
	}
	return time.Time{}, http.StatusForbidden, errors.New("checkpoint token lacks push authorization")
}

// verifySyncToken verifies write/push authorization BEFORE unpacking any blobs
// or running any child command (eliminating read-token RCE).
func (s *Supervisor) verifySyncToken(ctx context.Context, record runtimecontract.CheckpointRecord, token string) (int, error) {
	if token == "" {
		return http.StatusUnauthorized, errors.New("missing checkpoint token")
	}

	expTime, jwtStatus, jwtErr := inspectJWTPushAccess(token, record.Repository)
	if jwtErr != nil {
		return jwtStatus, jwtErr
	}

	key := tokenCacheKey(record, token)
	now := time.Now()
	if s.tokenCache.get(key, now) {
		return 0, nil
	}

	loc := record.Location()
	if loc == nil {
		return http.StatusBadGateway, errors.New("invalid checkpoint location")
	}
	uploadURL := loc.JoinPath("blobs", "uploads").String() + "/"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, nil)
	if err != nil {
		return http.StatusBadGateway, fmt.Errorf("build push probe request: %w", err)
	}
	req.ContentLength = 0
	req.Header.Set(protocol.HeaderAuthorization, protocol.BearerPrefix+token)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return http.StatusBadGateway, fmt.Errorf("probe push authorization: %w", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return http.StatusUnauthorized, errors.New("checkpoint token unauthorized for push")
	case http.StatusForbidden:
		return http.StatusForbidden, errors.New("checkpoint token forbidden for push")
	case http.StatusAccepted, http.StatusCreated, http.StatusOK:
		if uploadLoc := strings.TrimSpace(resp.Header.Get("Location")); uploadLoc != "" {
			s.cancelUploadBestEffort(uploadURL, uploadLoc, token)
		}
		cacheExp := time.Now().Add(tokenCacheTTL)
		if !expTime.IsZero() && expTime.Before(cacheExp) {
			cacheExp = expTime
		}
		s.tokenCache.put(key, cacheExp)
		return 0, nil
	default:
		return http.StatusBadGateway, fmt.Errorf("registry push probe returned %s", resp.Status)
	}
}

func (s *Supervisor) cancelUploadBestEffort(baseURL, location, token string) {
	parsedBase, err := url.Parse(baseURL)
	if err != nil {
		return
	}
	resolved, err := parsedBase.Parse(location)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, resolved.String(), nil)
	if err != nil {
		return
	}
	req.Header.Set(protocol.HeaderAuthorization, protocol.BearerPrefix+token)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

type checkpointKey struct {
	TreeDigest string
	Page       bool
	Mount      string
}

type checkpointTask struct {
	Tree       runtimecontract.TreeManifest
	TreeDigest string
	Page       bool
	Mount      string
	Record     runtimecontract.CheckpointRecord
	Token      string
}

func (t checkpointTask) key() checkpointKey {
	return checkpointKey{
		TreeDigest: t.TreeDigest,
		Page:       t.Page,
		Mount:      t.Mount,
	}
}

// Checkpointer coalesces checkpoint tasks and pushes single-layer tar+zstd
// archives to the OCI registry asynchronously without disturbing live processes.
type Checkpointer struct {
	ctx    context.Context
	stopCh <-chan struct{}
	cas    *cas.Store
	tmpDir string
	client *http.Client

	mu        sync.Mutex
	pending   *checkpointTask
	waiters   []chan error
	inFlight  *checkpointKey
	inWaiters []chan error
	lastOK    checkpointKey
	hasLastOK bool
	notify    chan struct{}
}

func newCheckpointer(ctx context.Context, stopCh <-chan struct{}, casStore *cas.Store, tmpDir string, client *http.Client) *Checkpointer {
	return &Checkpointer{
		ctx:    ctx,
		stopCh: stopCh,
		cas:    casStore,
		tmpDir: tmpDir,
		client: client,
		notify: make(chan struct{}, 1),
	}
}

func (c *Checkpointer) Enqueue(task checkpointTask) func(context.Context) error {
	ch := make(chan error, 1)
	c.mu.Lock()
	c.pending = &task
	c.waiters = append(c.waiters, ch)
	select {
	case c.notify <- struct{}{}:
	default:
	}
	c.mu.Unlock()
	return c.waiterFn(ch)
}

func (c *Checkpointer) EnqueueOrWait(task checkpointTask) func(context.Context) error {
	k := task.key()
	c.mu.Lock()
	if c.pending == nil && c.inFlight == nil && c.hasLastOK && c.lastOK == k {
		c.mu.Unlock()
		return func(context.Context) error { return nil }
	}
	if c.pending == nil && c.inFlight != nil && *c.inFlight == k {
		ch := make(chan error, 1)
		c.inWaiters = append(c.inWaiters, ch)
		c.mu.Unlock()
		return c.waiterFn(ch)
	}
	ch := make(chan error, 1)
	c.pending = &task
	c.waiters = append(c.waiters, ch)
	select {
	case c.notify <- struct{}{}:
	default:
	}
	c.mu.Unlock()
	return c.waiterFn(ch)
}

func (c *Checkpointer) waiterFn(ch <-chan error) func(context.Context) error {
	return func(ctx context.Context) error {
		select {
		case err := <-ch:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-c.stopCh:
			return errors.New("supervisor stopped")
		}
	}
}

func (c *Checkpointer) run() {
	for {
		select {
		case <-c.notify:
		case <-c.stopCh:
			c.failRemaining(errors.New("supervisor stopped"))
			return
		}

		for {
			c.mu.Lock()
			task := c.pending
			waiters := c.waiters
			c.pending = nil
			c.waiters = nil
			if task != nil {
				k := task.key()
				c.inFlight = &k
			}
			c.mu.Unlock()

			if task == nil {
				break
			}

			err := c.pushWithRetry(*task)

			c.mu.Lock()
			inWaiters := c.inWaiters
			c.inWaiters = nil
			c.inFlight = nil
			if err == nil {
				c.lastOK = task.key()
				c.hasLastOK = true
			}
			c.mu.Unlock()

			if err != nil && c.ctx.Err() == nil {
				_, _ = fmt.Fprintf(os.Stderr, "checkpoint %s failed: %v\n", task.TreeDigest, err)
			}
			for _, ch := range waiters {
				ch <- err
			}
			for _, ch := range inWaiters {
				ch <- err
			}

			select {
			case <-c.stopCh:
				c.failRemaining(errors.New("supervisor stopped"))
				return
			default:
			}
		}
	}
}

func (c *Checkpointer) failRemaining(err error) {
	c.mu.Lock()
	waiters := c.waiters
	c.waiters = nil
	c.pending = nil
	c.mu.Unlock()
	for _, ch := range waiters {
		ch <- err
	}
}

func (c *Checkpointer) pushWithRetry(task checkpointTask) error {
	var lastErr error
	for attempt := 0; attempt <= len(checkpointRetryBackoffs); attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(checkpointRetryBackoffs[attempt-1])
			select {
			case <-timer.C:
			case <-c.stopCh:
				timer.Stop()
				return errors.New("supervisor stopped")
			}
		}
		attemptCtx, cancel := context.WithTimeout(c.ctx, checkpointAttemptTimeout)
		err := c.pushOnce(attemptCtx, task)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		if errors.Is(err, context.Canceled) {
			return err
		}
		var errResp *errcode.ErrorResponse
		if errors.As(err, &errResp) && (errResp.StatusCode == http.StatusUnauthorized || errResp.StatusCode == http.StatusForbidden) {
			return err
		}
	}
	return lastErr
}

func (c *Checkpointer) pushOnce(ctx context.Context, task checkpointTask) error {
	repo, err := newRemoteRepository(c.client, task.Record, task.Token)
	if err != nil {
		return err
	}

	tmpFile, err := os.CreateTemp(c.tmpDir, "checkpoint-*.tar.zst")
	if err != nil {
		return fmt.Errorf("create checkpoint temp: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
	}()

	blobDigester := digest.SHA256.Digester()
	if err := packCheckpointLayer(io.MultiWriter(tmpFile, blobDigester.Hash()), c.cas, task.Tree, task.Page, task.Mount); err != nil {
		return err
	}
	size, err := tmpFile.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
		return err
	}

	layerDesc := ocispec.Descriptor{
		MediaType: runtimecontract.CheckpointMediaType,
		Digest:    blobDigester.Digest(),
		Size:      size,
	}

	exists, err := repo.Exists(ctx, layerDesc)
	if err != nil {
		return fmt.Errorf("check checkpoint layer: %w", err)
	}
	if !exists {
		if err := repo.Push(ctx, layerDesc, tmpFile); err != nil {
			return fmt.Errorf("push checkpoint layer: %w", err)
		}
	}

	annotations := map[string]string{
		ocispec.AnnotationCreated:            time.Now().UTC().Format(time.RFC3339),
		runtimecontract.TreeDigestAnnotation: task.TreeDigest,
	}
	if task.Page {
		annotations[runtimecontract.PageAnnotation] = "true"
	}
	if task.Mount != "" {
		annotations[runtimecontract.MountAnnotation] = task.Mount
	}

	manifest := ocispec.Manifest{
		SchemaVersion: 2,
		MediaType:     ocispec.MediaTypeImageManifest,
		ArtifactType:  runtimecontract.CheckpointMediaType,
		Config:        ocispec.DescriptorEmptyJSON,
		Layers:        []ocispec.Descriptor{layerDesc},
		Annotations:   annotations,
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return err
	}

	cfgExists, err := repo.Exists(ctx, ocispec.DescriptorEmptyJSON)
	if err != nil {
		return fmt.Errorf("check empty config: %w", err)
	}
	if !cfgExists {
		if err := repo.Push(ctx, ocispec.DescriptorEmptyJSON, bytes.NewReader(ocispec.DescriptorEmptyJSON.Data)); err != nil {
			return fmt.Errorf("push empty config: %w", err)
		}
	}

	if _, err := oras.TagBytes(ctx, repo, manifest.MediaType, manifestBytes, task.Record.Tag); err != nil {
		return fmt.Errorf("tag checkpoint manifest: %w", err)
	}
	return nil
}

func packCheckpointLayer(w io.Writer, store *cas.Store, tree runtimecontract.TreeManifest, page bool, mount string) (retErr error) {
	enc, err := zstd.NewWriter(w, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return fmt.Errorf("zstd writer: %w", err)
	}
	tw := tar.NewWriter(enc)
	defer func() {
		retErr = errors.Join(retErr, tw.Close(), enc.Close())
	}()

	merged := make(map[string]runtimecontract.FileEntry, len(tree.Files)+len(tree.Generated))
	maps.Copy(merged, tree.Files)
	maps.Copy(merged, tree.Generated)

	plan := runtimecontract.CheckpointPlan{
		Generated: slices.Sorted(maps.Keys(tree.Generated)),
		Page:      page,
		Mount:     mount,
	}
	planBytes, err := json.Marshal(plan)
	if err != nil {
		return err
	}

	paths := make([]string, 0, len(merged)+1)
	paths = append(paths, runtimecontract.CheckpointPlanPath)
	for p := range merged {
		paths = append(paths, p)
	}
	tarKey := func(p string) string {
		if e, ok := merged[p]; ok && e.Kind == runtimecontract.KindDir {
			return p + "/"
		}
		return p
	}
	slices.SortFunc(paths, func(a, b string) int {
		return strings.Compare(tarKey(a), tarKey(b))
	})

	epoch := time.Unix(0, 0).UTC()
	copyBuf := make([]byte, 32<<10)

	for _, p := range paths {
		if p == runtimecontract.CheckpointPlanPath {
			hdr := &tar.Header{
				Name:     runtimecontract.CheckpointPlanPath,
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     int64(len(planBytes)),
				Uid:      checkpointUID,
				Gid:      checkpointGID,
				ModTime:  epoch,
			}
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			if _, err := tw.Write(planBytes); err != nil {
				return err
			}
			continue
		}

		e := merged[p]
		hdr := &tar.Header{
			Name:    p,
			Mode:    int64(e.NormalizedPerm()),
			Uid:     checkpointUID,
			Gid:     checkpointGID,
			ModTime: epoch,
		}
		switch e.Kind {
		case runtimecontract.KindDir:
			hdr.Typeflag = tar.TypeDir
			hdr.Name = p + "/"
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
		case runtimecontract.KindSymlink:
			hdr.Typeflag = tar.TypeSymlink
			hdr.Linkname = e.Target
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
		case runtimecontract.KindFile:
			if err := writeVerifiedBlobToTar(tw, store, p, e, hdr, copyBuf); err != nil {
				return err
			}
		default:
			return fmt.Errorf("checkpoint %s: unsupported entry kind %d", p, e.Kind)
		}
	}
	return nil
}

func writeVerifiedBlobToTar(tw *tar.Writer, store *cas.Store, rel string, e runtimecontract.FileEntry, hdr *tar.Header, copyBuf []byte) error {
	bp, err := store.BlobPath(e.Digest)
	if err != nil {
		return fmt.Errorf("checkpoint %s: %w", rel, err)
	}
	f, err := os.Open(bp)
	if err != nil {
		return fmt.Errorf("open blob %s: %w", rel, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	hdr.Typeflag = tar.TypeReg
	hdr.Size = info.Size()
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.CopyBuffer(tw, io.TeeReader(io.LimitReader(f, hdr.Size), h), copyBuf)
	if err != nil {
		return err
	}
	if n != hdr.Size {
		return fmt.Errorf("checkpoint %s: short read (%d != %d)", rel, n, hdr.Size)
	}
	got := "sha256:" + hex.EncodeToString(h.Sum(nil))
	if got != e.Digest {
		return fmt.Errorf("checkpoint %s: %w (expected %s, got %s)", rel, cas.ErrDigestMismatch, e.Digest, got)
	}
	return nil
}

func (s *Supervisor) restoreFromCheckpoint(ctx context.Context) error {
	record, err := readCheckpointRecord(s.cfg.CheckpointFile)
	if err != nil {
		return err
	}
	repo, err := newRemoteRepository(s.httpClient, record, record.Token)
	if err != nil {
		return err
	}

	_, manifestBytes, err := oras.FetchBytes(ctx, repo, record.Tag, oras.DefaultFetchBytesOptions)
	if errors.Is(err, errdef.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("fetch checkpoint manifest: %w", err)
	}

	var manifest ocispec.Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return fmt.Errorf("parse checkpoint manifest: %w", err)
	}
	if len(manifest.Layers) != 1 {
		return fmt.Errorf("checkpoint manifest has %d layers (want 1)", len(manifest.Layers))
	}

	layerDesc := manifest.Layers[0]
	rc, err := repo.Fetch(ctx, layerDesc)
	if err != nil {
		return fmt.Errorf("fetch checkpoint layer: %w", err)
	}
	defer func() { _ = rc.Close() }()

	verified := content.NewVerifyReader(rc, layerDesc)
	dec, err := zstd.NewReader(verified, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return fmt.Errorf("init checkpoint zstd decoder: %w", err)
	}
	defer dec.Close()

	allEntries := make(map[string]runtimecontract.FileEntry)
	var plan runtimecontract.CheckpointPlan
	tr := tar.NewReader(dec)

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read checkpoint tar: %w", err)
		}
		clean := path.Clean(strings.TrimSuffix(hdr.Name, "/"))
		if clean == "." || clean == "" {
			continue
		}
		if strings.HasPrefix(clean, "/") || clean == ".." || strings.HasPrefix(clean, "../") {
			return fmt.Errorf("checkpoint contains illegal path %q", hdr.Name)
		}

		if clean == runtimecontract.CheckpointPlanPath {
			if hdr.Typeflag != tar.TypeReg {
				return errors.New("checkpoint plan entry must be a regular file")
			}
			planData, err := io.ReadAll(io.LimitReader(tr, maxPlanJSONBytes+1))
			if err != nil {
				return fmt.Errorf("read checkpoint plan: %w", err)
			}
			if len(planData) > maxPlanJSONBytes {
				return errors.New("checkpoint plan exceeds max size")
			}
			if err := json.Unmarshal(planData, &plan); err != nil {
				return fmt.Errorf("parse checkpoint plan: %w", err)
			}
			continue
		}

		mode := fs.FileMode(hdr.Mode).Perm()
		switch hdr.Typeflag {
		case tar.TypeDir:
			allEntries[clean] = runtimecontract.FileEntry{
				Kind: runtimecontract.KindDir,
				Mode: mode,
			}
		case tar.TypeSymlink:
			allEntries[clean] = runtimecontract.FileEntry{
				Kind:   runtimecontract.KindSymlink,
				Mode:   mode,
				Target: hdr.Linkname,
			}
		case tar.TypeReg:
			d, size, err := s.cas.PutStream(io.LimitReader(tr, hdr.Size))
			if err != nil {
				return fmt.Errorf("ingest checkpoint %s: %w", clean, err)
			}
			if size != hdr.Size {
				return fmt.Errorf("ingest checkpoint %s: short read (%d != %d)", clean, size, hdr.Size)
			}
			allEntries[clean] = runtimecontract.FileEntry{
				Kind:   runtimecontract.KindFile,
				Mode:   mode,
				Digest: d,
				Size:   size,
			}
		default:
			return fmt.Errorf("checkpoint %q: unsupported tar type %q", hdr.Name, hdr.Typeflag)
		}
	}

	if _, err := io.Copy(io.Discard, verified); err != nil {
		return fmt.Errorf("drain checkpoint layer: %w", err)
	}
	if err := verified.Verify(); err != nil {
		return fmt.Errorf("verify checkpoint layer digest: %w", err)
	}

	genSet := make(map[string]struct{}, len(plan.Generated))
	for _, p := range plan.Generated {
		genSet[p] = struct{}{}
	}

	tree := runtimecontract.TreeManifest{
		Files: make(map[string]runtimecontract.FileEntry),
	}
	for p, e := range allEntries {
		if _, isGen := genSet[p]; isGen {
			if tree.Generated == nil {
				tree.Generated = make(map[string]runtimecontract.FileEntry)
			}
			tree.Generated[p] = e
		} else {
			tree.Files[p] = e
		}
	}

	treeDigest, err := tree.Digest()
	if err != nil {
		return fmt.Errorf("validate restored tree: %w", err)
	}
	if want := manifest.Annotations[runtimecontract.TreeDigestAnnotation]; want != "" && want != treeDigest {
		return fmt.Errorf("restored tree digest mismatch: got %s, want %s", treeDigest, want)
	}

	recipePlan, err := recipe.PlanTree(tree, s.cas.Open, recipe.Development)
	if err != nil {
		return fmt.Errorf("plan restored tree: %w", err)
	}

	header := runtimecontract.SyncHeader{
		Tree:       tree,
		TreeDigest: treeDigest,
		Page:       plan.Page || manifest.Annotations[runtimecontract.PageAnnotation] == "true",
		Mount:      cmp.Or(plan.Mount, manifest.Annotations[runtimecontract.MountAnnotation]),
	}

	out := s.applySync(ctx, header, recipePlan, record, "", true)
	if out.status != http.StatusOK {
		return fmt.Errorf("apply restored checkpoint (%d): %s", out.status, out.reply.Error)
	}
	return nil
}

func newRemoteRepository(client *http.Client, record runtimecontract.CheckpointRecord, token string) (*remote.Repository, error) {
	base := record.Location()
	if base == nil {
		return nil, errors.New("invalid checkpoint record")
	}
	return &remote.Repository{
		Client:    bearerHTTPClient{client: client, token: token},
		Reference: registry.Reference{Registry: base.Host, Repository: record.Repository},
		PlainHTTP: base.Scheme == "http",
	}, nil
}

type bearerHTTPClient struct {
	client *http.Client
	token  string
}

func (c bearerHTTPClient) Do(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	if c.token != "" {
		clone.Header.Set(protocol.HeaderAuthorization, protocol.BearerPrefix+c.token)
	}
	return c.client.Do(clone)
}
