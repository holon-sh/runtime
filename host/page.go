package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/holon-sh/protocol"
)

const (
	pageBaseEnv      = "HOLON_PAGE_BASE"
	pageSocketEnv    = "HOLON_PAGE_SOCKET"
	pageTellTimeout  = 2 * time.Second
	maxViewBodyBytes = 4 << 20
)

var pagePreserve = map[string]bool{
	"node_modules": true,
	"dist":         true,
	".gen":         true,
	envReadyMarker: true,
	envLocalMarker: true,
}

func newUnixClient(socketPath string) *http.Client {
	return &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return new(net.Dialer).DialContext(ctx, "unix", socketPath)
			},
		},
	}
}

func tellPage(baseCtx context.Context, client *http.Client, changed, removed []string) error {
	if len(changed) == 0 && len(removed) == 0 {
		return nil
	}
	if changed == nil {
		changed = []string{}
	}
	if removed == nil {
		removed = []string{}
	}
	body, _ := json.Marshal(struct {
		Changed []string `json:"changed"`
		Removed []string `json:"removed"`
	}{Changed: changed, Removed: removed})
	ctx, cancel := context.WithTimeout(baseCtx, pageTellTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://page/changed", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("page /changed returned %s", resp.Status)
	}
	return nil
}

// readView intercepts MCP resources/read calls for ui://page?<query> and relays
// them over holon-ui-dev's private Unix control socket.
func readView(w http.ResponseWriter, r *http.Request, page *Service) bool {
	if page == nil || !page.Alive() || page.PageClient == nil || r.Method != http.MethodPost || r.ContentLength > maxViewBodyBytes {
		return false
	}
	if r.URL.Path != protocol.MCPPath && !strings.HasPrefix(r.URL.Path, protocol.MCPPathPrefix) {
		return false
	}
	if ct := r.Header.Get(protocol.HeaderContentType); ct != protocol.MIMEApplicationJSON {
		if mt, _, _ := mime.ParseMediaType(ct); mt != protocol.MIMEApplicationJSON {
			return false
		}
	}
	if vals := r.Header.Values("Mcp-Method"); len(vals) > 1 || (len(vals) == 1 && vals[0] != "resources/read") {
		return false
	}

	origBody := r.Body
	body, err := io.ReadAll(io.LimitReader(origBody, maxViewBodyBytes+1))
	if err != nil || len(body) > maxViewBodyBytes {
		r.Body = bodyReadCloser{io.MultiReader(bytes.NewReader(body), origBody), origBody}
		return false
	}
	var call struct {
		ID     json.RawMessage      `json:"id"`
		Method string               `json:"method"`
		Params struct{ URI string } `json:"params"`
	}
	id := bytes.TrimSpace(call.ID)
	if json.Unmarshal(body, &call) == nil {
		id = bytes.TrimSpace(call.ID)
	}
	rawQuery, ok := strings.CutPrefix(call.Params.URI, "ui://page?")
	if call.Method != "resources/read" || !ok || len(id) == 0 || bytes.Equal(id, []byte("null")) {
		r.Body = bodyReadCloser{bytes.NewReader(body), origBody}
		return false
	}

	qvals, err := url.ParseQuery(rawQuery)
	if err != nil {
		writeJSON(w, http.StatusOK, viewReply{JSONRPC: "2.0", ID: json.RawMessage(id), Error: &viewError{Code: -32602, Message: "invalid view query"}})
		return true
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, "http://page/view?"+qvals.Encode(), nil)
	var resp *http.Response
	if err == nil {
		resp, err = page.PageClient.Do(req)
	}
	if err != nil {
		writeJSON(w, http.StatusOK, viewReply{JSONRPC: "2.0", ID: json.RawMessage(id), Error: &viewError{Code: -32603, Message: "page view unavailable"}})
		return true
	}
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxViewBodyBytes+1))
	_ = resp.Body.Close()
	if readErr != nil || resp.StatusCode != http.StatusOK || len(data) > maxViewBodyBytes {
		writeJSON(w, http.StatusOK, viewReply{JSONRPC: "2.0", ID: json.RawMessage(id), Error: &viewError{Code: -32603, Message: "page view unavailable"}})
		return true
	}
	writeJSON(w, http.StatusOK, viewReply{
		JSONRPC: "2.0",
		ID:      json.RawMessage(id),
		Result: &viewResult{
			ResultType: "complete",
			TTLMs:      0,
			CacheScope: "private",
			Contents:   []viewContents{{URI: call.Params.URI, MIMEType: protocol.MIMEApplicationJSON, Text: string(data)}},
		},
	})
	return true
}

type bodyReadCloser struct {
	io.Reader
	io.Closer
}

type viewReply struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  *viewResult     `json:"result,omitempty"`
	Error   *viewError      `json:"error,omitempty"`
}

type viewResult struct {
	ResultType string         `json:"resultType"`
	TTLMs      int            `json:"ttlMs"`
	CacheScope string         `json:"cacheScope"`
	Contents   []viewContents `json:"contents"`
}

type viewContents struct {
	URI      string `json:"uri"`
	MIMEType string `json:"mimeType"`
	Text     string `json:"text"`
}

type viewError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (s *Supervisor) startPage(ctx context.Context, workDir, socketPath string, argv []string, mount string, baseEnv []string, output *outputTail) (*Service, error) {
	_ = os.Remove(socketPath)
	pageEnv := prependPath(setEnvMap(baseEnv, map[string]string{
		pageBaseEnv: mount, pageSocketEnv: socketPath,
	}, nil), filepath.Join(workDir, "node_modules", ".bin"))
	proc, addr, err := s.spawnService(ctx, workDir, "", "", argv, pageEnv, socketPath, output)
	if err != nil {
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("page server: %w", err)
	}
	svc := &Service{Name: "page", Addr: addr, Mount: mount, WorkDir: workDir, Socket: socketPath, PageClient: newUnixClient(socketPath), Proc: proc}
	svc.alive.Store(true)
	return svc, nil
}

// syncDistMCP copies regular files from <pageDir>/dist/mcp into <genDir>/dist/mcp
// (never escaping symlinks) so Go //go:embed and sdk-go os.OpenRoot("dist") both work.
func syncDistMCP(pageDir, genDir string) error {
	if pageDir == "" || genDir == "" {
		return nil
	}
	entries, err := os.ReadDir(filepath.Join(pageDir, "dist", "mcp"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	dstDir := filepath.Join(genDir, "dist", "mcp")
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	for _, ent := range entries {
		if !ent.Type().IsRegular() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(pageDir, "dist", "mcp", ent.Name()))
		if err != nil {
			return err
		}
		dst := filepath.Join(dstDir, ent.Name())
		tmp := dst + ".tmp"
		if err := os.WriteFile(tmp, data, 0o644); err != nil {
			return err
		}
		if err := os.Rename(tmp, dst); err != nil {
			_ = os.Remove(tmp)
			return err
		}
	}
	return nil
}
