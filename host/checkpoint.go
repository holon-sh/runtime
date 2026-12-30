package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
)

// fetchCheckpoint reads the checkpoint record, pulls its single-layer tar+zstd
// blob using the pod's read-only pull token, and extracts it into dst.
func fetchCheckpoint(ctx context.Context, transport http.RoundTripper, filePath, dst string) (meta treeMeta, flags syncFlags, found bool, err error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("read checkpoint file: %w", err)
	}
	var rec runtimecontract.CheckpointRecord
	if err := protocol.DecodeJSONNonNull(data, &rec); err != nil {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("decode checkpoint file: %w", err)
	}
	loc := rec.Location()
	if loc == nil {
		return treeMeta{}, syncFlags{}, false, errors.New("invalid checkpoint record")
	}
	checkpointClient := &http.Client{Transport: transport, CheckRedirect: noRedirect}
	doGET := func(u, accept string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		req.Header.Set(protocol.HeaderAuthorization, protocol.BearerPrefix+rec.Token)
		return checkpointClient.Do(req)
	}

	resp, err := doGET(loc.JoinPath("manifests", rec.Tag).String(), "application/vnd.oci.image.manifest.v1+json")
	if err != nil {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("fetch checkpoint manifest: %w", err)
	}
	manifestBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return treeMeta{}, syncFlags{}, false, nil
	}
	if readErr != nil || resp.StatusCode != http.StatusOK {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("fetch checkpoint manifest: HTTP %d", resp.StatusCode)
	}

	var manifest struct {
		Layers      []struct{ Digest string } `json:"layers"`
		Annotations map[string]string         `json:"annotations"`
	}
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("parse checkpoint manifest: %w", err)
	}
	if len(manifest.Layers) != 1 || !strings.HasPrefix(manifest.Layers[0].Digest, "sha256:") {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("invalid checkpoint manifest layers (%d)", len(manifest.Layers))
	}
	wantDigest := manifest.Layers[0].Digest

	blobResp, err := doGET(loc.JoinPath("blobs", wantDigest).String(), "")
	if err != nil {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("fetch checkpoint blob: %w", err)
	}
	defer func() { _ = blobResp.Body.Close() }()
	if blobResp.StatusCode != http.StatusOK {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("fetch checkpoint blob: HTTP %d", blobResp.StatusCode)
	}
	meta, err = extractTarZstd(blobResp.Body, dst)
	if err != nil {
		return treeMeta{}, syncFlags{}, false, err
	}
	if meta.Digest != wantDigest {
		return treeMeta{}, syncFlags{}, false, fmt.Errorf("checkpoint digest mismatch: got %s, want %s", meta.Digest, wantDigest)
	}
	flags = syncFlags{
		page:  manifest.Annotations[runtimecontract.PageAnnotation] == "true",
		mount: manifest.Annotations[runtimecontract.MountAnnotation],
	}
	return meta, flags, true, nil
}
