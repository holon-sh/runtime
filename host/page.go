package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/holon-sh/runtime/pkg/reaper"
)

const pageTellTimeout = 2 * time.Second

func pagePreserveSet(members []string) map[string]bool {
	out := map[string]bool{
		"node_modules": true,
		"dist":         true,
	}
	for _, m := range members {
		m = strings.Trim(strings.TrimSpace(m), "/")
		if m != "" && m != "." {
			out[m+"/node_modules"] = true
		}
	}
	return out
}

// PageController talks to the running page development server over its Unix control socket.
type PageController struct {
	baseCtx    context.Context
	socketPath string
	client     *http.Client
}

func newPageController(baseCtx context.Context, socketPath string) *PageController {
	return &PageController{
		baseCtx:    baseCtx,
		socketPath: socketPath,
		client: &http.Client{
			Transport: &http.Transport{
				DisableKeepAlives: true,
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return new(net.Dialer).DialContext(ctx, "unix", socketPath)
				},
			},
		},
	}
}

type pageChangePayload struct {
	Changed []string `json:"changed"`
	Removed []string `json:"removed"`
}

// Tell notifies the page development server of modified and removed files using
// a supervisor-owned 2-second timeout context so caller cancellation cannot
// disturb or kill the page server.
func (c *PageController) Tell(changed, removed []string) error {
	if len(changed) == 0 && len(removed) == 0 {
		return nil
	}
	if changed == nil {
		changed = []string{}
	}
	if removed == nil {
		removed = []string{}
	}
	body, err := json.Marshal(pageChangePayload{Changed: changed, Removed: removed})
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(c.baseCtx, pageTellTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://page/changed", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	resp, err := c.client.Do(req)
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

func (s *Supervisor) startPage(
	ctx context.Context,
	argv []string,
	mount string,
	baseEnv []string,
	output *outputTail,
) (*Service, error) {
	if err := os.Remove(s.pageSocket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("remove stale page socket: %w", err)
	}

	addr, err := loopbackAddress()
	if err != nil {
		return nil, fmt.Errorf("allocate page port: %w", err)
	}
	host, port, _ := net.SplitHostPort(addr)

	pageEnv := setEnvMap(baseEnv, map[string]string{
		"HOST":                        host,
		"PORT":                        port,
		"PWD":                         s.pageDir,
		"TMPDIR":                      s.tmpDir,
		"HOME":                        s.homeDir,
		runtimecontract.PageBaseEnv:   mount,
		runtimecontract.PageSocketEnv: s.pageSocket,
	}, nil)
	pageEnv = prependPath(pageEnv, filepath.Join(s.pageDir, "node_modules", ".bin"))

	var startBuf outputTail
	outCap := &startupCapture{capture: &startBuf, passthrough: os.Stdout}
	errCap := &startupCapture{capture: &startBuf, passthrough: os.Stderr}

	proc, err := reaper.StartProcess(s.ctx, s.cfg.ReaperExe, s.pageDir, resolveArgv(s.pageDir, argv), pageEnv, outCap, errCap, s.cfg.StopGrace)
	if err != nil {
		return nil, fmt.Errorf("start page server: %w", err)
	}

	readyErr := waitReady(ctx, "tcp", addr, proc.Done())
	if readyErr == nil {
		readyErr = waitReady(ctx, "unix", s.pageSocket, proc.Done())
	}
	if readyErr != nil {
		_ = proc.Stop()
		outCap.detach()
		errCap.detach()
		_, _ = io.WriteString(output, startBuf.String())
		return nil, fmt.Errorf("page server exited before ready: %w", readyErr)
	}
	outCap.detach()
	errCap.detach()

	svc := &Service{
		Name:  "page",
		Addr:  addr,
		Mount: mount,
		Proc:  proc,
	}
	svc.alive.Store(true)
	return svc, nil
}

func pageBinaryExists(pageDir, cmd string) bool {
	if strings.ContainsRune(cmd, '/') && !filepath.IsAbs(cmd) {
		_, err := os.Stat(filepath.Join(pageDir, filepath.FromSlash(cmd)))
		return err == nil
	}
	return true
}

func partitionTouched(touched []string, tree runtimecontract.TreeManifest) (changed, removed []string) {
	for _, p := range touched {
		_, inFiles := tree.Files[p]
		_, inGen := tree.Generated[p]
		if inFiles || inGen {
			changed = append(changed, p)
		} else {
			removed = append(removed, p)
		}
	}
	return changed, removed
}

// syncDistMCP materializes real regular files from <pageDir>/dist/mcp into
// <genDir>/dist/mcp (without escaping symlinks) so both Go //go:embed and
// sdk-go os.OpenRoot("dist") can read mcp/index.html inside genDir.
func syncDistMCP(pageDir, genDir string) error {
	if pageDir == "" || genDir == "" {
		return nil
	}
	srcDir := filepath.Join(pageDir, "dist", "mcp")
	dstDir := filepath.Join(genDir, "dist", "mcp")
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	for _, ent := range entries {
		if !ent.Type().IsRegular() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(srcDir, ent.Name()))
		if err != nil {
			return err
		}
		dstFile := filepath.Join(dstDir, ent.Name())
		tmpFile := dstFile + ".tmp"
		if err := os.WriteFile(tmpFile, data, 0o644); err != nil {
			return err
		}
		if err := os.Rename(tmpFile, dstFile); err != nil {
			_ = os.Remove(tmpFile)
			return err
		}
	}
	return nil
}
