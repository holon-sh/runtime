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
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
)

func readCheckpointRecord(filePath string) (runtimecontract.CheckpointRecord, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return runtimecontract.CheckpointRecord{}, fmt.Errorf("read checkpoint file: %w", err)
	}
	var rec runtimecontract.CheckpointRecord
	if err := protocol.DecodeJSONNonNull(data, &rec); err != nil {
		return runtimecontract.CheckpointRecord{}, fmt.Errorf("decode checkpoint file: %w", err)
	}
	if rec.Location() == nil {
		return runtimecontract.CheckpointRecord{}, errors.New("invalid checkpoint record")
	}
	return rec, nil
}

const ociManifestAccept = "application/vnd.oci.image.manifest.v1+json"

var claimVerifyTimeout = 30 * time.Second

func doCheckpointRequest(ctx context.Context, client *http.Client, method, rawURL, accept, token string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, nil)
	if err != nil {
		return nil, err
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	req.Header.Set(protocol.HeaderAuthorization, protocol.BearerPrefix+token)
	return (&http.Client{
		Transport:     client.Transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}).Do(req)
}

func verifyCheckpointClaim(ctx context.Context, client *http.Client, rec runtimecontract.CheckpointRecord) error {
	loc := rec.Location()
	if loc == nil {
		return fault{errors.New("invalid checkpoint location"), http.StatusBadRequest}
	}
	ctx, cancel := context.WithTimeout(ctx, claimVerifyTimeout)
	defer cancel()
	resp, err := doCheckpointRequest(ctx, client, http.MethodHead, loc.JoinPath("manifests", rec.Tag).String(), ociManifestAccept, rec.Token)
	if err != nil {
		return fault{fmt.Errorf("verify checkpoint claim: %w", err), http.StatusBadGateway}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK, http.StatusNotFound:
		return nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return fault{fmt.Errorf("verify checkpoint claim: HTTP %d", resp.StatusCode), resp.StatusCode}
	default:
		return fault{fmt.Errorf("verify checkpoint claim: HTTP %d", resp.StatusCode), http.StatusBadGateway}
	}
}

// fetchCheckpoint pulls the single-layer tar+zstd checkpoint using the pod's
// read-only pull token and extracts it into dst.
func fetchCheckpoint(ctx context.Context, client *http.Client, rec runtimecontract.CheckpointRecord, dst string) (meta treeMeta, page bool, mount string, found bool, err error) {
	loc := rec.Location()
	if loc == nil {
		return treeMeta{}, false, "", false, errors.New("invalid checkpoint location")
	}

	resp, err := doCheckpointRequest(ctx, client, http.MethodGet, loc.JoinPath("manifests", rec.Tag).String(), ociManifestAccept, rec.Token)
	if err != nil {
		return treeMeta{}, false, "", false, fmt.Errorf("fetch checkpoint manifest: %w", err)
	}
	manifestBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return treeMeta{}, false, "", false, nil
	}
	if readErr != nil || resp.StatusCode != http.StatusOK {
		return treeMeta{}, false, "", false, fmt.Errorf("fetch checkpoint manifest: HTTP %d", resp.StatusCode)
	}

	var manifest struct {
		Layers      []struct{ Digest string } `json:"layers"`
		Annotations map[string]string         `json:"annotations"`
	}
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return treeMeta{}, false, "", false, fmt.Errorf("parse checkpoint manifest: %w", err)
	}
	if len(manifest.Layers) != 1 || !strings.HasPrefix(manifest.Layers[0].Digest, "sha256:") {
		return treeMeta{}, false, "", false, fmt.Errorf("invalid checkpoint manifest layers (%d)", len(manifest.Layers))
	}
	wantDigest := manifest.Layers[0].Digest

	blobResp, err := doCheckpointRequest(ctx, client, http.MethodGet, loc.JoinPath("blobs", wantDigest).String(), "", rec.Token)
	if err != nil {
		return treeMeta{}, false, "", false, fmt.Errorf("fetch checkpoint blob: %w", err)
	}
	defer blobResp.Body.Close()
	if blobResp.StatusCode != http.StatusOK {
		return treeMeta{}, false, "", false, fmt.Errorf("fetch checkpoint blob: HTTP %d", blobResp.StatusCode)
	}
	meta, err = extractTarZstd(blobResp.Body, dst)
	if err != nil {
		return treeMeta{}, false, "", false, err
	}
	if meta.Digest != wantDigest {
		return treeMeta{}, false, "", false, fmt.Errorf("checkpoint digest mismatch: got %s, want %s", meta.Digest, wantDigest)
	}
	return meta, manifest.Annotations[runtimecontract.PageAnnotation] == "true", manifest.Annotations[runtimecontract.MountAnnotation], true, nil
}
