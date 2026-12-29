package host_test

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/holon-sh/runtime/host"
	"github.com/holon-sh/runtime/pkg/reaper"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "reap":
			os.Exit(reaper.Main(os.Args[2:]))
		case "fake-npm":
			os.Exit(runFakeNPM(os.Args[2:]))
		case "fake-app":
			os.Exit(runFakeApp(os.Args[2:]))
		case "fake-page":
			os.Exit(runFakePage(os.Args[2:]))
		}
	}

	exe, err := os.Executable()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "resolve test executable: %v\n", err)
		os.Exit(1)
	}
	fakeBin, err := os.MkdirTemp("", "holon-host-testbin-*")
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "create fake bin dir: %v\n", err)
		os.Exit(1)
	}
	npmScript := fmt.Sprintf("#!/bin/sh\nexec '%s' fake-npm \"$@\"\n", strings.ReplaceAll(exe, "'", "'\"'\"'"))
	if err := os.WriteFile(filepath.Join(fakeBin, "npm"), []byte(npmScript), 0o755); err != nil {
		_ = os.RemoveAll(fakeBin)
		_, _ = fmt.Fprintf(os.Stderr, "write fake npm: %v\n", err)
		os.Exit(1)
	}
	_ = os.Setenv("PATH", fakeBin+string(os.PathListSeparator)+os.Getenv("PATH"))

	code := m.Run()
	_ = os.RemoveAll(fakeBin)
	os.Exit(code)
}

// --- Fake npm / app / page subprocesses dispatched via TestMain ---

type fakeAppSpec struct {
	Version           string `json:"version"`
	StartDelayMs      int    `json:"startDelayMs,omitempty"`
	ExitCode          int    `json:"exitCode,omitempty"`
	ExitMsg           string `json:"exitMsg,omitempty"`
	SpawnDaemonMarker string `json:"spawnDaemonMarker,omitempty"`
	StartMarkerFile   string `json:"startMarkerFile,omitempty"`
	PIDFile           string `json:"pidFile,omitempty"`
}

type fakePageSpec struct {
	TellDelayMs   int    `json:"tellDelayMs,omitempty"`
	CreateDistMCP bool   `json:"createDistMCP,omitempty"`
	PIDFile       string `json:"pidFile,omitempty"`
}

func runFakeNPM(args []string) int {
	if len(args) == 0 {
		return 0
	}
	switch args[0] {
	case "install", "ci":
		if markerPath, err := os.ReadFile("install-marker.txt"); err == nil {
			_ = os.WriteFile(strings.TrimSpace(string(markerPath)), []byte("INSTALLED"), 0o644)
		}
		if failMsg, err := os.ReadFile("install-fail.txt"); err == nil {
			_ = os.WriteFile("poison.txt", []byte("POISON"), 0o644)
			_, _ = fmt.Fprintln(os.Stderr, strings.TrimSpace(string(failMsg)))
			return 3
		}
		exe, err := os.Executable()
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "fake-npm exe: %v\n", err)
			return 1
		}
		binDir := filepath.Join("node_modules", ".bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "fake-npm mkdir: %v\n", err)
			return 1
		}
		quoted := strings.ReplaceAll(exe, "'", "'\"'\"'")
		serve := fmt.Sprintf("#!/bin/sh\nexec '%s' fake-app \"$@\"\n", quoted)
		if err := os.WriteFile(filepath.Join(binDir, "holon-serve"), []byte(serve), 0o755); err != nil {
			return 1
		}
		uiDev := fmt.Sprintf("#!/bin/sh\nexec '%s' fake-page \"$@\"\n", quoted)
		if err := os.WriteFile(filepath.Join(binDir, "holon-ui-dev"), []byte(uiDev), 0o755); err != nil {
			return 1
		}
		return 0

	case "run":
		if len(args) >= 2 && args[1] == "build" {
			if marker, err := os.ReadFile("build-daemon-marker.txt"); err == nil {
				spawnDetachedDaemon(strings.TrimSpace(string(marker)))
			}
			if failMsg, err := os.ReadFile("build-fail.txt"); err == nil {
				_ = os.WriteFile("poison.txt", []byte("BUILD_POISON"), 0o644)
				_, _ = fmt.Fprintln(os.Stderr, strings.TrimSpace(string(failMsg)))
				_, _ = fmt.Fprintf(os.Stderr, "EXIT_NS=%d\n", time.Now().UnixNano())
				return 3
			}
			_ = os.MkdirAll("dist", 0o755)
			_ = os.WriteFile(filepath.Join("dist", "built.txt"), []byte("ok"), 0o644)
			return 0
		}
		return 0
	default:
		return 0
	}
}

func spawnDetachedDaemon(marker string) {
	if marker == "" {
		return
	}
	if runtime.GOOS == "linux" {
		if py, err := exec.LookPath("python3"); err == nil {
			script := `
import ctypes, os, signal, time
libc = ctypes.CDLL("libc.so.6")
PR_SET_NAME = 15
p = os.fork()
if p == 0:
    os.setsid()
    p2 = os.fork()
    if p2 == 0:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        libc.prctl(PR_SET_NAME, ctypes.c_char_p(b""), 0, 0, 0)
        time.sleep(60)
        os._exit(0)
    os._exit(0)
os.waitpid(p, 0)
`
			cmd := exec.Command(py, "-c", script)
			cmd.Env = append(os.Environ(), "SUP_TEST_MARKER="+marker)
			_ = cmd.Run()
			return
		}
	}
	cmd := exec.Command("sh", "-c", "trap '' TERM; sleep 60 &")
	cmd.Env = append(os.Environ(), "SUP_TEST_MARKER="+marker)
	_ = cmd.Run()
}

func runFakeApp(args []string) int {
	if len(args) < 1 {
		_, _ = fmt.Fprintln(os.Stderr, "fake-app: missing entry")
		return 2
	}
	raw, err := os.ReadFile(args[0])
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "fake-app read %s: %v\n", args[0], err)
		return 2
	}
	var spec fakeAppSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "fake-app parse: %v\n", err)
		return 2
	}
	if spec.StartMarkerFile != "" {
		_ = os.WriteFile(spec.StartMarkerFile, []byte("STARTED"), 0o644)
	}
	if spec.PIDFile != "" {
		_ = os.WriteFile(spec.PIDFile, []byte(strconv.Itoa(os.Getpid())), 0o644)
	}
	if spec.SpawnDaemonMarker != "" {
		spawnDetachedDaemon(spec.SpawnDaemonMarker)
	}
	if spec.StartDelayMs > 0 {
		time.Sleep(time.Duration(spec.StartDelayMs) * time.Millisecond)
	}
	if spec.ExitCode != 0 {
		if spec.ExitMsg != "" {
			_, _ = fmt.Fprintln(os.Stderr, spec.ExitMsg)
		}
		return spec.ExitCode
	}

	addr := net.JoinHostPort(os.Getenv("HOST"), os.Getenv("PORT"))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "fake-app listen %s: %v\n", addr, err)
		return 1
	}

	cwd, _ := os.Getwd()
	pidStr := strconv.Itoa(os.Getpid())

	mux := http.NewServeMux()
	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, spec.Version)
	})
	mux.HandleFunc("/pid", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, pidStr)
	})
	mux.HandleFunc("/cwd", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, cwd)
	})
	mux.HandleFunc("/slow", func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(60 * time.Millisecond)
		_, _ = io.WriteString(w, spec.Version)
	})
	mux.HandleFunc("/env", func(w http.ResponseWriter, _ *http.Request) {
		fileExists := func(p string) bool {
			_, err := os.Stat(p)
			return err == nil
		}
		info := map[string]any{
			"version":           spec.Version,
			"pid":               os.Getpid(),
			"cwd":               cwd,
			"pageDevURL":        os.Getenv(runtimecontract.PageDevURLEnv),
			"pageSocket":        os.Getenv(runtimecontract.PageSocketEnv),
			"pageBase":          os.Getenv(runtimecontract.PageBaseEnv),
			"npmConfigCache":    os.Getenv("NPM_CONFIG_CACHE"),
			"npmConfigCacheLow": os.Getenv("npm_config_cache"),
			"pnpmStoreDir":      os.Getenv("PNPM_STORE_DIR"),
			"pnpmStoreDirLow":   os.Getenv("npm_config_store_dir"),
			"hasDistMCP":        fileExists(filepath.Join("dist", "mcp", "index.html")),
			"hasHolonConfig":    fileExists(filepath.Join("holon", "config.py")),
			"hasGenerated":      fileExists(filepath.Join("generated", "holon-ui", "client.ts")),
			"hasPoison":         fileExists("poison.txt"),
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(info)
	})
	mux.HandleFunc("/items", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, _ = io.WriteString(w, "app-items:"+string(body))
	})
	mux.HandleFunc("/api-route", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "app-api-route:"+spec.Version)
	})
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"version":   spec.Version,
			"len":       len(body),
			"mcpMethod": r.Header.Get("Mcp-Method"),
		})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "app:"+spec.Version+":"+r.URL.Path)
	})

	srv := &http.Server{Handler: mux}
	_ = srv.Serve(ln)
	return 0
}

func runFakePage(_ []string) int {
	var spec fakePageSpec
	if data, err := os.ReadFile("page-config.json"); err == nil {
		_ = json.Unmarshal(data, &spec)
	}
	if spec.PIDFile != "" {
		_ = os.WriteFile(spec.PIDFile, []byte(strconv.Itoa(os.Getpid())), 0o644)
	}
	if spec.CreateDistMCP {
		_ = os.MkdirAll(filepath.Join("dist", "mcp"), 0o755)
		_ = os.WriteFile(filepath.Join("dist", "mcp", "index.html"), []byte("<html>mcp</html>"), 0o644)
	}

	sockPath := os.Getenv(runtimecontract.PageSocketEnv)
	mount := os.Getenv(runtimecontract.PageBaseEnv)
	addr := net.JoinHostPort(os.Getenv("HOST"), os.Getenv("PORT"))

	tcpLn, err := net.Listen("tcp", addr)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "fake-page listen tcp: %v\n", err)
		return 1
	}
	unixLn, err := net.Listen("unix", sockPath)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "fake-page listen unix: %v\n", err)
		return 1
	}

	var mu sync.Mutex
	var recorded []json.RawMessage

	ctrlMux := http.NewServeMux()
	ctrlMux.HandleFunc("/changed", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if spec.TellDelayMs > 0 {
			time.Sleep(time.Duration(spec.TellDelayMs) * time.Millisecond)
		}
		mu.Lock()
		recorded = append(recorded, append(json.RawMessage(nil), body...))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	go func() { _ = (&http.Server{Handler: ctrlMux}).Serve(unixLn) }()

	pidStr := strconv.Itoa(os.Getpid())
	pageMux := http.NewServeMux()
	pageMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		rel := r.URL.Path
		if mount != "" && mount != "/" {
			rel = strings.TrimPrefix(rel, strings.TrimSuffix(mount, "/"))
			if rel == "" {
				rel = "/"
			}
		}
		switch rel {
		case "/api-route", "/version", "/pid", "/cwd", "/slow", "/env":
			http.NotFound(w, r)
		case "/page-pid":
			_, _ = io.WriteString(w, pidStr)
		case "/ws":
			hj, ok := w.(http.Hijacker)
			if !ok {
				http.Error(w, "no hijacker", http.StatusInternalServerError)
				return
			}
			conn, rw, err := hj.Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
			_ = rw.Flush()
			_, _ = io.Copy(rw, conn)
		case "/page-changes":
			mu.Lock()
			out := slices.Clone(recorded)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(out)
		default:
			data, err := os.ReadFile(filepath.Join("ui", "App.tsx"))
			if err != nil {
				http.NotFound(w, r)
				return
			}
			_, _ = io.WriteString(w, "page:"+string(data))
		}
	})

	_ = (&http.Server{Handler: pageMux}).Serve(tcpLn)
	return 0
}

// --- Test helpers & mock OCI registry ---

type blobSpec struct {
	content []byte
	mode    os.FileMode
}

func makeManifest(files, generated map[string]blobSpec) (runtimecontract.TreeManifest, string, map[string][]byte) {
	blobs := make(map[string][]byte)
	build := func(src map[string]blobSpec) map[string]runtimecontract.FileEntry {
		if len(src) == 0 {
			return nil
		}
		out := make(map[string]runtimecontract.FileEntry, len(src))
		for p, spec := range src {
			mode := spec.mode
			if mode == 0 {
				mode = 0o644
			}
			sum := sha256.Sum256(spec.content)
			d := "sha256:" + hex.EncodeToString(sum[:])
			blobs[d] = spec.content
			out[p] = runtimecontract.FileEntry{
				Kind:   runtimecontract.KindFile,
				Mode:   mode,
				Digest: d,
				Size:   int64(len(spec.content)),
			}
		}
		return out
	}

	tree := runtimecontract.TreeManifest{
		Files:     build(files),
		Generated: build(generated),
	}
	if tree.Files == nil {
		tree.Files = map[string]runtimecontract.FileEntry{}
	}
	treeDigest, err := tree.Digest()
	if err != nil {
		panic(err)
	}
	return tree, treeDigest, blobs
}

func encodeSyncStream(t *testing.T, hdr runtimecontract.SyncHeader, blobs map[string][]byte, useZstd bool) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := runtimecontract.WriteSyncHeader(&buf, hdr); err != nil {
		t.Fatalf("WriteSyncHeader: %v", err)
	}
	var enc *zstd.Encoder
	if useZstd {
		var err error
		enc, err = zstd.NewWriter(nil)
		if err != nil {
			t.Fatal(err)
		}
		defer enc.Close()
	}
	keys := make([]string, 0, len(blobs))
	for d := range blobs {
		keys = append(keys, d)
	}
	slices.Sort(keys)
	for _, d := range keys {
		payload := blobs[d]
		encoding := runtimecontract.BlobRaw
		if useZstd {
			payload = enc.EncodeAll(payload, nil)
			encoding = runtimecontract.BlobZstd
		}
		if err := runtimecontract.WriteSyncBlobFrame(&buf, encoding, d, payload); err != nil {
			t.Fatalf("WriteSyncBlobFrame %s: %v", d, err)
		}
	}
	return buf.Bytes()
}

func postSync(t *testing.T, baseURL string, body []byte, token string) (int, runtimecontract.SyncReply) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+runtimecontract.SyncPath, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", runtimecontract.SyncMediaType)
	if token != "" {
		req.Header.Set(runtimecontract.CheckpointTokenHeader, token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /.holon/sync: %v", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var reply runtimecontract.SyncReply
	_ = json.Unmarshal(raw, &reply)
	return resp.StatusCode, reply
}

func getText(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

func getStatus(t *testing.T, baseURL string) runtimecontract.StatusReply {
	t.Helper()
	resp, err := http.Get(baseURL + runtimecontract.StatusPath)
	if err != nil {
		t.Fatalf("GET /.holon/status: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status HTTP %d", resp.StatusCode)
	}
	var out runtimecontract.StatusReply
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "hs-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func startTestSupervisor(t *testing.T, cfg host.Config) (*host.Supervisor, *httptest.Server) {
	t.Helper()
	if cfg.RootDir == "" {
		cfg.RootDir = shortTempDir(t)
	}
	if cfg.StepGrace == 0 {
		cfg.StepGrace = 2 * time.Second
	}
	if cfg.StopGrace == 0 {
		cfg.StopGrace = 2 * time.Second
	}
	sup, err := host.NewSupervisor(cfg)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	if err := sup.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srv := httptest.NewServer(sup)
	t.Cleanup(func() {
		srv.Close()
		_ = sup.Close()
	})
	return sup, srv
}

func makeJWT(claims map[string]any) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payloadBytes, _ := json.Marshal(claims)
	payload := base64.RawURLEncoding.EncodeToString(payloadBytes)
	sig := base64.RawURLEncoding.EncodeToString([]byte("sig"))
	return hdr + "." + payload + "." + sig
}

func nodeAppFiles(spec fakeAppSpec, extra map[string]blobSpec) map[string]blobSpec {
	serverJSON, _ := json.Marshal(spec)
	files := map[string]blobSpec{
		"package.json": {content: []byte(`{"name":"demo","version":"1.0.0"}`)},
		"server.js":    {content: serverJSON},
	}
	for k, v := range extra {
		files[k] = v
	}
	return files
}

func nodePageAppFiles(appSpec fakeAppSpec, pageSpec fakePageSpec, uiCode string, extra map[string]blobSpec) map[string]blobSpec {
	serverJSON, _ := json.Marshal(appSpec)
	pageJSON, _ := json.Marshal(pageSpec)
	files := map[string]blobSpec{
		"package.json":     {content: []byte(`{"name":"demo","version":"1.0.0","scripts":{"build":"vite build"}}`)},
		"vite.config.ts":   {content: []byte(`import { holonUI } from "holon-ui/vite"; export default { plugins: [holonUI()] };`)},
		"server.js":        {content: serverJSON},
		"page-config.json": {content: pageJSON},
		"ui/App.tsx":       {content: []byte(uiCode)},
	}
	for k, v := range extra {
		files[k] = v
	}
	return files
}

// mockRegistry implements an in-memory OCI Distribution registry for checkpoint & auth tests.
type mockRegistry struct {
	server *httptest.Server

	mu              sync.Mutex
	pullTokens      map[string]bool
	pushTokens      map[string]bool
	failWrites503   bool
	failManifest503 bool
	blockReadsCh    chan struct{}
	readStartedCh   chan struct{}
	readStartedOnce sync.Once

	blobs     map[string][]byte
	uploads   map[string][]byte
	manifests map[string][]byte // tag -> bytes
	uploadSeq int

	probeCount     atomic.Int64
	cancelCount    atomic.Int64
	manifestPushes atomic.Int64
}

func newMockRegistry(t *testing.T, pullTokens, pushTokens []string) *mockRegistry {
	t.Helper()
	r := &mockRegistry{
		pullTokens: make(map[string]bool),
		pushTokens: make(map[string]bool),
		blobs:      make(map[string][]byte),
		uploads:    make(map[string][]byte),
		manifests:  make(map[string][]byte),
	}
	for _, tok := range pullTokens {
		r.pullTokens[tok] = true
	}
	for _, tok := range pushTokens {
		r.pushTokens[tok] = true
	}
	r.server = httptest.NewServer(r)
	t.Cleanup(r.server.Close)
	return r
}

func (r *mockRegistry) writeCheckpointFile(t *testing.T, repo, tag, token string) string {
	t.Helper()
	rec := runtimecontract.CheckpointRecord{
		Registry:   r.server.URL,
		Repository: repo,
		Tag:        tag,
		Token:      token,
	}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "checkpoint.json")
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func (r *mockRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	isWrite := req.Method == http.MethodPost || req.Method == http.MethodPut || req.Method == http.MethodPatch || req.Method == http.MethodDelete
	auth := req.Header.Get(protocol.HeaderAuthorization)
	token, ok := strings.CutPrefix(auth, protocol.BearerPrefix)
	if !ok || token == "" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	r.mu.Lock()
	canPush := r.pushTokens[token]
	canPull := canPush || r.pullTokens[token]
	failWrites503 := r.failWrites503
	failManifest503 := r.failManifest503
	blockCh := r.blockReadsCh
	startedCh := r.readStartedCh
	r.mu.Unlock()

	if !canPull {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if isWrite && !canPush {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	if !isWrite && blockCh != nil {
		if startedCh != nil {
			r.readStartedOnce.Do(func() { close(startedCh) })
		}
		select {
		case <-blockCh:
		case <-req.Context().Done():
			return
		}
	}

	path := req.URL.Path
	switch {
	case strings.HasSuffix(path, "/blobs/uploads/") && req.Method == http.MethodPost:
		if failWrites503 {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		r.probeCount.Add(1)
		r.mu.Lock()
		r.uploadSeq++
		id := strconv.Itoa(r.uploadSeq)
		r.uploads[id] = nil
		r.mu.Unlock()
		w.Header().Set("Location", path+id)
		w.WriteHeader(http.StatusAccepted)

	case strings.Contains(path, "/blobs/uploads/"):
		idx := strings.LastIndex(path, "/")
		id := path[idx+1:]
		switch req.Method {
		case http.MethodDelete:
			r.cancelCount.Add(1)
			r.mu.Lock()
			delete(r.uploads, id)
			r.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case http.MethodPatch, http.MethodPut:
			if failWrites503 {
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}
			chunk, _ := io.ReadAll(req.Body)
			r.mu.Lock()
			r.uploads[id] = append(r.uploads[id], chunk...)
			if req.Method == http.MethodPut {
				d := req.URL.Query().Get("digest")
				data := r.uploads[id]
				delete(r.uploads, id)
				r.blobs[d] = data
				r.mu.Unlock()
				w.Header().Set("Docker-Content-Digest", d)
				w.WriteHeader(http.StatusCreated)
				return
			}
			r.mu.Unlock()
			w.Header().Set("Location", path)
			w.WriteHeader(http.StatusAccepted)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}

	case strings.Contains(path, "/blobs/"):
		idx := strings.LastIndex(path, "/blobs/")
		d := path[idx+len("/blobs/"):]
		r.mu.Lock()
		data, exists := r.blobs[d]
		r.mu.Unlock()
		if !exists {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Docker-Content-Digest", d)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		if req.Method != http.MethodHead {
			_, _ = w.Write(data)
		}

	case strings.Contains(path, "/manifests/"):
		idx := strings.LastIndex(path, "/manifests/")
		ref := path[idx+len("/manifests/"):]
		switch req.Method {
		case http.MethodPut:
			if failWrites503 || failManifest503 {
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}
			data, _ := io.ReadAll(req.Body)
			d := digest.FromBytes(data).String()
			r.mu.Lock()
			r.manifests[ref] = data
			r.manifests[d] = data
			r.mu.Unlock()
			r.manifestPushes.Add(1)
			w.Header().Set("Docker-Content-Digest", d)
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet, http.MethodHead:
			r.mu.Lock()
			data, exists := r.manifests[ref]
			r.mu.Unlock()
			if !exists {
				http.NotFound(w, req)
				return
			}
			d := digest.FromBytes(data).String()
			w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
			w.Header().Set("Docker-Content-Digest", d)
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			if req.Method != http.MethodHead {
				_, _ = w.Write(data)
			}
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}

	default:
		http.NotFound(w, req)
	}
}

func countCASBlobs(t *testing.T, root string) int {
	t.Helper()
	count := 0
	shaRoot := filepath.Join(root, "cas", "sha256")
	_ = filepath.WalkDir(shaRoot, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			count++
		}
		return nil
	})
	return count
}

func findTaggedProcs(marker string) []int {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	myPID := os.Getpid()
	needle := []byte("SUP_TEST_MARKER=" + marker)
	var found []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 || pid == myPID {
			continue
		}
		data, err := os.ReadFile(filepath.Join("/proc", e.Name(), "environ"))
		if err == nil && bytes.Contains(data, needle) {
			found = append(found, pid)
		}
	}
	return found
}

// --- Verification Suite ---

func TestStartupSweepAndRootDirs(t *testing.T) {
	root := t.TempDir()
	mustMkdir := func(p string) {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite := func(p, body string) {
		mustMkdir(filepath.Dir(p))
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	mustWrite(filepath.Join(root, "gen", "99", "old.txt"), "stale")
	mustWrite(filepath.Join(root, "envs", ".stage-py-123", "tmp.txt"), "stale")
	mustWrite(filepath.Join(root, "run", "page.sock"), "stale")
	mustWrite(filepath.Join(root, "cas", "sha256", "aa", strings.Repeat("a", 64)), "keep-cas")
	mustWrite(filepath.Join(root, "envs", "py-abc", ".venv", "pyvenv.cfg"), "keep-env")
	mustWrite(filepath.Join(root, "cache", "uv", "keep.bin"), "keep-cache")

	sup, err := host.NewSupervisor(host.Config{RootDir: root})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer func() { _ = sup.Close() }()

	for _, swept := range []string{
		filepath.Join(root, "gen", "99"),
		filepath.Join(root, "envs", ".stage-py-123"),
		filepath.Join(root, "run", "page.sock"),
	} {
		if _, err := os.Stat(swept); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s to be swept, stat err=%v", swept, err)
		}
	}
	for _, kept := range []string{
		filepath.Join(root, "cas", "sha256", "aa", strings.Repeat("a", 64)),
		filepath.Join(root, "envs", "py-abc", ".venv", "pyvenv.cfg"),
		filepath.Join(root, "cache", "uv", "keep.bin"),
	} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("expected %s to be kept: %v", kept, err)
		}
	}
	for _, sub := range []string{"cas", "envs", "gen", "page", "cache", "run", "tmp", "home"} {
		if info, err := os.Stat(filepath.Join(root, sub)); err != nil || !info.IsDir() {
			t.Fatalf("expected subdir %s to exist: %v", sub, err)
		}
	}
}

func TestSecurityPullTokenRejectedAndCorruptFrame400(t *testing.T) {
	pullOpaque := "pull-only-opaque-token"
	pullJWT := makeJWT(map[string]any{
		"access": []map[string]any{
			{"type": "repository", "name": "tenant/app", "actions": []string{"pull"}},
		},
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	pushJWT := makeJWT(map[string]any{
		"access": []map[string]any{
			{"type": "repository", "name": "tenant/app", "actions": []string{"pull", "push"}},
		},
		"exp": time.Now().Add(time.Hour).Unix(),
	})

	reg := newMockRegistry(t, []string{pullOpaque, pullJWT}, []string{pushJWT})
	cpFile := reg.writeCheckpointFile(t, "tenant/app", "sess-1", pullOpaque)

	root := t.TempDir()
	_, srv := startTestSupervisor(t, host.Config{
		RootDir:        root,
		CheckpointFile: cpFile,
	})

	// Wait for idle boot restore (no checkpoint tagged yet -> idle).
	deadline := time.Now().Add(2 * time.Second)
	for getStatus(t, srv.URL).Busy && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	installMarker := filepath.Join(t.TempDir(), "install-ran")
	startMarker := filepath.Join(t.TempDir(), "start-ran")
	tree, digestStr, blobs := makeManifest(nodeAppFiles(
		fakeAppSpec{Version: "rce", StartMarkerFile: startMarker},
		map[string]blobSpec{
			"install-marker.txt": {content: []byte(installMarker)},
		},
	), nil)
	body := encodeSyncStream(t, runtimecontract.SyncHeader{Tree: tree, TreeDigest: digestStr}, blobs, false)

	// 1. Missing token -> 401.
	code, _ := postSync(t, srv.URL, body, "")
	if code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", code)
	}
	// 2. Pull-only JWT -> 403 (rejected before probe/unpack/exec).
	code, _ = postSync(t, srv.URL, body, pullJWT)
	if code != http.StatusForbidden {
		t.Fatalf("pull-only JWT status = %d, want 403", code)
	}
	// 3. Pull-only opaque token -> 403 (rejected by POST /blobs/uploads/ write probe).
	code, _ = postSync(t, srv.URL, body, pullOpaque)
	if code != http.StatusForbidden {
		t.Fatalf("pull-only opaque token status = %d, want 403", code)
	}
	// 4. Unknown token -> 401.
	code, _ = postSync(t, srv.URL, body, "unknown-token")
	if code != http.StatusUnauthorized {
		t.Fatalf("unknown token status = %d, want 401", code)
	}

	// Prove 0 blobs were stored and 0 install/start commands ran!
	if got := countCASBlobs(t, root); got != 0 {
		t.Fatalf("unauthorized sync wrote %d blobs to CAS, want 0", got)
	}
	if _, err := os.Stat(installMarker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("SECURITY VIOLATION: install executed under pull-only token")
	}
	if _, err := os.Stat(startMarker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("SECURITY VIOLATION: app started under pull-only token")
	}

	// 5. Valid push token with corrupt inline blob SHA-256 -> 400 Bad Request (NOT 502!).
	var corruptBuf bytes.Buffer
	if err := runtimecontract.WriteSyncHeader(&corruptBuf, runtimecontract.SyncHeader{Tree: tree, TreeDigest: digestStr}); err != nil {
		t.Fatal(err)
	}
	targetDigest := tree.Files["server.js"].Digest
	if err := runtimecontract.WriteSyncBlobFrame(&corruptBuf, runtimecontract.BlobRaw, targetDigest, []byte("CORRUPTED_BYTES")); err != nil {
		t.Fatal(err)
	}
	code, reply := postSync(t, srv.URL, corruptBuf.Bytes(), pushJWT)
	if code != http.StatusBadRequest {
		t.Fatalf("corrupt blob frame status = %d (reply=%+v), want 400", code, reply)
	}
	if reg.cancelCount.Load() == 0 {
		t.Fatal("expected write probe upload session to be cancelled via DELETE")
	}

	// 6. Valid push token with valid payload succeeds and boots App!
	code, reply = postSync(t, srv.URL, body, pushJWT)
	if code != http.StatusOK {
		t.Fatalf("valid push sync status = %d (reply=%+v), want 200", code, reply)
	}
	if _, err := os.Stat(startMarker); err != nil {
		t.Fatalf("expected valid sync to start app: %v", err)
	}

	// 7. Invalid recipe (two server entries) -> 422 without killing healthy running App!
	badTree, badDigest, badBlobs := makeManifest(map[string]blobSpec{
		"package.json": {content: []byte(`{"name":"bad"}`)},
		"server.js":    {content: []byte(`{}`)},
		"server.ts":    {content: []byte(`{}`)},
	}, nil)
	badBody := encodeSyncStream(t, runtimecontract.SyncHeader{Tree: badTree, TreeDigest: badDigest}, badBlobs, false)
	code, _ = postSync(t, srv.URL, badBody, pushJWT)
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid recipe status = %d, want 422", code)
	}
	if statusCode, ver := getText(t, srv.URL+"/version"); statusCode != http.StatusOK || ver != "rce" {
		t.Fatalf("healthy app disturbed by invalid recipe: status=%d ver=%q", statusCode, ver)
	}
}

func TestSyncMissingBlobs409ThenDeltaRetry(t *testing.T) {
	_, srv := startTestSupervisor(t, host.Config{})

	tree, treeDigest, blobs := makeManifest(nodeAppFiles(fakeAppSpec{Version: "v1"}, nil), nil)
	pkgDigest := tree.Files["package.json"].Digest
	srvDigest := tree.Files["server.js"].Digest

	// Supply only package.json; omit server.js.
	partial := encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       tree,
		TreeDigest: treeDigest,
	}, map[string][]byte{pkgDigest: blobs[pkgDigest]}, false)

	code, reply := postSync(t, srv.URL, partial, "")
	if code != http.StatusConflict {
		t.Fatalf("missing blob status = %d (reply=%+v), want 409", code, reply)
	}
	if !slices.Equal(reply.Missing, []string{srvDigest}) {
		t.Fatalf("Missing = %v, want [%s]", reply.Missing, srvDigest)
	}

	// Immediate retry supplying ONLY the missing blob (zstd-compressed!).
	retryBody := encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       tree,
		TreeDigest: treeDigest,
	}, map[string][]byte{srvDigest: blobs[srvDigest]}, true)

	code, reply = postSync(t, srv.URL, retryBody, "")
	if code != http.StatusOK {
		t.Fatalf("retry sync status = %d (reply=%+v), want 200", code, reply)
	}

	st := getStatus(t, srv.URL)
	if !st.AppReady || st.Seq != 1 || st.TreeDigest != treeDigest || st.Busy {
		t.Fatalf("unexpected status after boot: %+v", st)
	}

	_, pid1 := getText(t, srv.URL+"/pid")

	// Idempotent no-op sync with 0 blob frames keeps the exact same App PID.
	noopBody := encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       tree,
		TreeDigest: treeDigest,
	}, nil, false)
	code, _ = postSync(t, srv.URL, noopBody, "")
	if code != http.StatusOK {
		t.Fatalf("noop sync status = %d, want 200", code)
	}
	_, pid2 := getText(t, srv.URL+"/pid")
	if pid2 != pid1 {
		t.Fatalf("noop sync restarted app: pid %s -> %s", pid1, pid2)
	}
}

func TestBlueGreenZeroDowntimeAndCrashRollback(t *testing.T) {
	root := t.TempDir()
	_, srv := startTestSupervisor(t, host.Config{RootDir: root})

	// Boot v1.
	t1, d1, b1 := makeManifest(nodeAppFiles(fakeAppSpec{Version: "v1"}, nil), nil)
	code, reply := postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{Tree: t1, TreeDigest: d1}, b1, false), "")
	if code != http.StatusOK {
		t.Fatalf("v1 sync failed (%d): %+v", code, reply)
	}

	// Hammer v1 concurrently (/version and /slow) while v2 boots with 150ms startup delay.
	stopHammer := make(chan struct{})
	var errCount atomic.Int64
	var okCount atomic.Int64
	var sawV1, sawV2 atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		endpoint := "/version"
		if i%2 == 0 {
			endpoint = "/slow"
		}
		go func(ep string) {
			defer wg.Done()
			client := &http.Client{Timeout: 5 * time.Second}
			for {
				select {
				case <-stopHammer:
					return
				default:
				}
				resp, err := client.Get(srv.URL + ep)
				if err != nil {
					errCount.Add(1)
					continue
				}
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					errCount.Add(1)
					continue
				}
				switch string(body) {
				case "v1":
					sawV1.Store(true)
					okCount.Add(1)
				case "v2":
					sawV2.Store(true)
					okCount.Add(1)
				default:
					errCount.Add(1)
				}
			}
		}(endpoint)
	}

	time.Sleep(40 * time.Millisecond)

	// Sync v2 (overlapped boot while v1 continues serving).
	t2, d2, b2 := makeManifest(nodeAppFiles(fakeAppSpec{Version: "v2", StartDelayMs: 150}, nil), nil)
	code, reply = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{Tree: t2, TreeDigest: d2}, b2, false), "")
	if code != http.StatusOK {
		close(stopHammer)
		wg.Wait()
		t.Fatalf("v2 sync failed (%d): %+v", code, reply)
	}
	time.Sleep(60 * time.Millisecond)
	close(stopHammer)
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("expected 0 errors during blue-green cutover, got %d (ok=%d)", errCount.Load(), okCount.Load())
	}
	if !sawV1.Load() || !sawV2.Load() {
		t.Fatalf("expected traffic across both v1 and v2 (sawV1=%v sawV2=%v)", sawV1.Load(), sawV2.Load())
	}

	_, v2PID := getText(t, srv.URL+"/pid")

	// Broken v3 (exits 1 before ready) -> 422 with output tail; v2 stays 100% alive!
	t3, d3, b3 := makeManifest(nodeAppFiles(fakeAppSpec{
		Version:  "v3",
		ExitCode: 1,
		ExitMsg:  "BOOM_V3_DIAGNOSTIC",
	}, nil), nil)
	code, reply = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{Tree: t3, TreeDigest: d3}, b3, false), "")
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("broken v3 status = %d (reply=%+v), want 422", code, reply)
	}
	if !strings.Contains(reply.Output, "BOOM_V3_DIAGNOSTIC") {
		t.Fatalf("broken v3 reply missing diagnostic tail: %q", reply.Output)
	}

	// Broken v4 (install fails after writing poison.txt, with changed package.json dep key) -> 422; v2 stays untouched!
	t4, d4, b4 := makeManifest(map[string]blobSpec{
		"package.json":     {content: []byte(`{"name":"demo","version":"4.0.0"}`)},
		"server.js":        {content: []byte(`{"version":"v4"}`)},
		"install-fail.txt": {content: []byte("INSTALL_EXPLODED_V4")},
	}, nil)
	code, reply = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{Tree: t4, TreeDigest: d4}, b4, false), "")
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("broken install v4 status = %d (reply=%+v), want 422", code, reply)
	}
	if !strings.Contains(reply.Output, "INSTALL_EXPLODED_V4") {
		t.Fatalf("broken install v4 missing diagnostic tail: %q", reply.Output)
	}

	// Verify v2 stayed running with identical PID and ZERO poison.txt leaked!
	statusCode, envJSON := getText(t, srv.URL+"/env")
	if statusCode != http.StatusOK {
		t.Fatalf("GET /env after v3/v4 failures: status=%d", statusCode)
	}
	var envInfo struct {
		Version   string `json:"version"`
		PID       int    `json:"pid"`
		HasPoison bool   `json:"hasPoison"`
	}
	if err := json.Unmarshal([]byte(envJSON), &envInfo); err != nil {
		t.Fatal(err)
	}
	if envInfo.Version != "v2" || strconv.Itoa(envInfo.PID) != v2PID || envInfo.HasPoison {
		t.Fatalf("v2 corrupted after failed reloads: %+v (want pid=%s)", envInfo, v2PID)
	}

	// Failed gen directories must be cleaned up (only v2's gen dir should remain).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		entries, _ := os.ReadDir(filepath.Join(root, "gen"))
		if len(entries) == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	entries, _ := os.ReadDir(filepath.Join(root, "gen"))
	if len(entries) != 1 {
		t.Fatalf("expected exactly 1 active gen dir, got %d", len(entries))
	}
}

func TestNoPremature503DuringSlowSync(t *testing.T) {
	_, srv := startTestSupervisor(t, host.Config{})

	tree, treeDigest, blobs := makeManifest(nodeAppFiles(fakeAppSpec{Version: "slow-boot"}, nil), nil)

	pr, pw := io.Pipe()
	headerSent := make(chan struct{})
	syncDone := make(chan int, 1)

	go func() {
		req, err := http.NewRequest(http.MethodPost, srv.URL+runtimecontract.SyncPath, pr)
		if err != nil {
			syncDone <- 0
			return
		}
		req.Header.Set("Content-Type", runtimecontract.SyncMediaType)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			syncDone <- 0
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		syncDone <- resp.StatusCode
	}()

	go func() {
		defer pw.Close()
		_ = runtimecontract.WriteSyncHeader(pw, runtimecontract.SyncHeader{
			Tree:       tree,
			TreeDigest: treeDigest,
		})
		close(headerSent)
		// Hold the stream open for 200ms BEFORE sending blobs so concurrent HTTP
		// requests arrive during blob staging (Defect 2-1D!).
		time.Sleep(200 * time.Millisecond)
		for d, content := range blobs {
			_ = runtimecontract.WriteSyncBlobFrame(pw, runtimecontract.BlobRaw, d, content)
		}
	}()

	<-headerSent
	// Wait until Supervisor enters HandleSync and sets Busy = true.
	deadline := time.Now().Add(2 * time.Second)
	for !getStatus(t, srv.URL).Busy && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !getStatus(t, srv.URL).Busy {
		t.Fatal("expected Busy=true during slow blob streaming")
	}

	// Fire concurrent GET / and POST /mcp while blobs are still streaming!
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	wg.Add(2)
	go func() {
		defer wg.Done()
		code, body := getText(t, srv.URL+"/version")
		if code != http.StatusOK || body != "slow-boot" {
			errs <- fmt.Errorf("concurrent GET /version = %d %q, want 200 slow-boot", code, body)
		}
	}()
	go func() {
		defer wg.Done()
		resp, err := http.Post(srv.URL+"/mcp", "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1}`))
		if err != nil {
			errs <- err
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			errs <- fmt.Errorf("concurrent POST /mcp = %d, want 200", resp.StatusCode)
		}
	}()

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if code := <-syncDone; code != http.StatusOK {
		t.Fatalf("slow sync status = %d, want 200", code)
	}
}

func TestRegistry503Resilience(t *testing.T) {
	pushTok := "valid-push-token"
	reg := newMockRegistry(t, nil, []string{pushTok})
	cpFile := reg.writeCheckpointFile(t, "tenant/app", "sess-503", pushTok)

	_, srv := startTestSupervisor(t, host.Config{CheckpointFile: cpFile})

	// Sync v1 + Page with WaitCheckpoint=false; registry returns 503 on manifest PUT.
	reg.mu.Lock()
	reg.failManifest503 = true
	reg.mu.Unlock()

	t1, d1, b1 := makeManifest(nodePageAppFiles(
		fakeAppSpec{Version: "v1"},
		fakePageSpec{},
		"export const App = () => 'page-v1';",
		nil,
	), nil)
	code, reply := postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       t1,
		TreeDigest: d1,
		Page:       true,
		Mount:      "/chat",
	}, b1, false), pushTok)
	if code != http.StatusOK {
		t.Fatalf("background 503 sync status = %d (reply=%+v), want 200", code, reply)
	}

	// Give background checkpointer retries time to exhaust; App and Page MUST stay alive!
	time.Sleep(450 * time.Millisecond)
	st := getStatus(t, srv.URL)
	if !st.AppReady || !st.PageReady {
		t.Fatalf("background registry 503 killed live services: %+v", st)
	}
	if c, body := getText(t, srv.URL+"/version"); c != http.StatusOK || body != "v1" {
		t.Fatalf("App unhealthy after background 503: %d %q", c, body)
	}
	if c, body := getText(t, srv.URL+"/"); c != http.StatusOK || !strings.Contains(body, "page-v1") {
		t.Fatalf("Page unhealthy after background 503: %d %q", c, body)
	}

	// Now flip ALL registry writes to 503 (pushTok is cached for 30s!) and send v2 with WaitCheckpoint=true.
	reg.mu.Lock()
	reg.failWrites503 = true
	reg.mu.Unlock()

	t2, d2, b2 := makeManifest(nodePageAppFiles(
		fakeAppSpec{Version: "v2"},
		fakePageSpec{},
		"export const App = () => 'page-v2';",
		nil,
	), nil)
	code, reply = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:           t2,
		TreeDigest:     d2,
		Page:           true,
		Mount:          "/chat",
		WaitCheckpoint: true,
	}, b2, false), pushTok)
	if code != http.StatusBadGateway {
		t.Fatalf("WaitCheckpoint with registry 503 status = %d (reply=%+v), want 502", code, reply)
	}

	// Even after WaitCheckpoint 502, live App v2 and Page MUST stay healthy and serving 200 OK!
	st = getStatus(t, srv.URL)
	if !st.AppReady || !st.PageReady {
		t.Fatalf("WaitCheckpoint 503 killed live App or Page: %+v", st)
	}
	if c, body := getText(t, srv.URL+"/version"); c != http.StatusOK || body != "v2" {
		t.Fatalf("App v2 unhealthy after WaitCheckpoint 503: %d %q", c, body)
	}
	if c, body := getText(t, srv.URL+"/"); c != http.StatusOK || !strings.Contains(body, "page-v2") {
		t.Fatalf("Page v2 unhealthy after WaitCheckpoint 503: %d %q", c, body)
	}
}

func TestCheckpointRoundTripAndRestore(t *testing.T) {
	pullTok := "restore-pull-token"
	pushTok := "sync-push-token"
	reg := newMockRegistry(t, []string{pullTok}, []string{pushTok})
	cpFile := reg.writeCheckpointFile(t, "tenant/app", "sess-rt", pullTok)

	// Supervisor 1: sync Files (including user holon/config.py!) + Generated (generated/holon-ui/client.ts).
	_, srv1 := startTestSupervisor(t, host.Config{CheckpointFile: cpFile})

	files := nodePageAppFiles(
		fakeAppSpec{Version: "checkpoint-v1"},
		fakePageSpec{CreateDistMCP: true},
		"export const App = () => 'restored-ui';",
		map[string]blobSpec{
			"holon/config.py": {content: []byte("USER_OWNED = True\n")},
		},
	)
	generated := map[string]blobSpec{
		"generated/holon-ui/client.ts": {content: []byte("export const generated = true;\n")},
	}
	tree, treeDigest, blobs := makeManifest(files, generated)

	code, reply := postSync(t, srv1.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:           tree,
		TreeDigest:     treeDigest,
		Page:           true,
		Mount:          "/chat",
		WaitCheckpoint: true,
	}, blobs, true), pushTok)
	if code != http.StatusOK {
		t.Fatalf("sync with WaitCheckpoint failed (%d): %+v", code, reply)
	}

	// Inspect OCI manifest and single flat tar+zstd layer directly in registry!
	reg.mu.Lock()
	manifestBytes, ok := reg.manifests["sess-rt"]
	reg.mu.Unlock()
	if !ok {
		t.Fatal("expected checkpoint manifest tagged sess-rt")
	}
	var manifest ocispec.Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.ArtifactType != runtimecontract.CheckpointMediaType {
		t.Fatalf("ArtifactType = %q, want %q", manifest.ArtifactType, runtimecontract.CheckpointMediaType)
	}
	if len(manifest.Layers) != 1 {
		t.Fatalf("expected 1 flat checkpoint layer, got %d", len(manifest.Layers))
	}
	if manifest.Annotations[runtimecontract.TreeDigestAnnotation] != treeDigest ||
		manifest.Annotations[runtimecontract.PageAnnotation] != "true" ||
		manifest.Annotations[runtimecontract.MountAnnotation] != "/chat" {
		t.Fatalf("unexpected checkpoint annotations: %+v", manifest.Annotations)
	}

	reg.mu.Lock()
	layerBytes := reg.blobs[manifest.Layers[0].Digest.String()]
	reg.mu.Unlock()
	dec, err := zstd.NewReader(bytes.NewReader(layerBytes))
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	tr := tar.NewReader(dec)
	var names []string
	var plan runtimecontract.CheckpointPlan
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Uid != 10001 || hdr.Gid != 10001 || !hdr.ModTime.Equal(time.Unix(0, 0).UTC()) {
			t.Fatalf("non-deterministic tar header for %s: uid=%d gid=%d mtime=%v", hdr.Name, hdr.Uid, hdr.Gid, hdr.ModTime)
		}
		names = append(names, hdr.Name)
		if hdr.Name == runtimecontract.CheckpointPlanPath {
			data, _ := io.ReadAll(tr)
			if err := json.Unmarshal(data, &plan); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !slices.IsSorted(names) {
		t.Fatalf("checkpoint tar entries not sorted: %v", names)
	}
	if !slices.Equal(plan.Generated, []string{"generated/holon-ui/client.ts"}) || !plan.Page || plan.Mount != "/chat" {
		t.Fatalf("unexpected CheckpointPlan: %+v", plan)
	}

	// Supervisor 2: fresh empty RootDir, restores automatically using read-only pullTok!
	root2 := shortTempDir(t)
	_, srv2 := startTestSupervisor(t, host.Config{RootDir: root2, CheckpointFile: cpFile})

	// GET /env waits cleanly while boot Restore runs, then returns 200 OK from restored App!
	statusCode, envJSON := getText(t, srv2.URL+"/env")
	if statusCode != http.StatusOK {
		t.Fatalf("restored supervisor GET /env status = %d, want 200", statusCode)
	}
	var envInfo struct {
		Version           string `json:"version"`
		NPMConfigCache    string `json:"npmConfigCache"`
		NPMConfigCacheLow string `json:"npmConfigCacheLow"`
		PNPMStoreDir      string `json:"pnpmStoreDir"`
		PNPMStoreDirLow   string `json:"pnpmStoreDirLow"`
		HasHolonConfig    bool   `json:"hasHolonConfig"`
		HasGenerated      bool   `json:"hasGenerated"`
		HasDistMCP        bool   `json:"hasDistMCP"`
	}
	if err := json.Unmarshal([]byte(envJSON), &envInfo); err != nil {
		t.Fatal(err)
	}
	if envInfo.Version != "checkpoint-v1" || !envInfo.HasHolonConfig || !envInfo.HasGenerated || !envInfo.HasDistMCP {
		t.Fatalf("restored env mismatch: %+v", envInfo)
	}
	wantNPMCache := filepath.Join(root2, "cache", "npm")
	wantPNPMStore := filepath.Join(root2, "cache", "pnpm")
	if envInfo.NPMConfigCache != wantNPMCache || envInfo.NPMConfigCacheLow != wantNPMCache ||
		envInfo.PNPMStoreDir != wantPNPMStore || envInfo.PNPMStoreDirLow != wantPNPMStore {
		t.Fatalf("cache env vars mismatch: got npm=(%q,%q) pnpm=(%q,%q), want (%q,%q)",
			envInfo.NPMConfigCache, envInfo.NPMConfigCacheLow, envInfo.PNPMStoreDir, envInfo.PNPMStoreDirLow,
			wantNPMCache, wantPNPMStore)
	}
	st2 := getStatus(t, srv2.URL)
	if !st2.AppReady || !st2.PageReady || st2.TreeDigest != treeDigest {
		t.Fatalf("restored status mismatch: %+v (want digest=%s)", st2, treeDigest)
	}
	if c, body := getText(t, srv2.URL+"/"); c != http.StatusOK || !strings.Contains(body, "restored-ui") {
		t.Fatalf("restored Page GET / = %d %q", c, body)
	}

	// Supervisor 3: prove boot Restore is preempted cleanly if a live POST /.holon/sync arrives!
	reg.mu.Lock()
	reg.blockReadsCh = make(chan struct{})
	reg.readStartedCh = make(chan struct{})
	reg.readStartedOnce = sync.Once{}
	reg.mu.Unlock()

	_, srv3 := startTestSupervisor(t, host.Config{CheckpointFile: cpFile})
	select {
	case <-reg.readStartedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("boot restore did not begin reading from registry")
	}

	liveTree, liveDigest, liveBlobs := makeManifest(nodeAppFiles(fakeAppSpec{Version: "preempt-live"}, nil), nil)
	code, reply = postSync(t, srv3.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       liveTree,
		TreeDigest: liveDigest,
	}, liveBlobs, false), pushTok)
	close(reg.blockReadsCh)
	if code != http.StatusOK {
		t.Fatalf("preempting live sync failed (%d): %+v", code, reply)
	}
	if c, ver := getText(t, srv3.URL+"/version"); c != http.StatusOK || ver != "preempt-live" {
		t.Fatalf("expected preempt-live app, got %d %q", c, ver)
	}
}

func TestCanonicalRoutingPageFallbackAndHMR(t *testing.T) {
	root := shortTempDir(t)
	_, srv := startTestSupervisor(t, host.Config{RootDir: root})

	pagePIDFile := filepath.Join(t.TempDir(), "page.pid")
	files := nodePageAppFiles(
		fakeAppSpec{Version: "hmr-v1"},
		fakePageSpec{CreateDistMCP: true, PIDFile: pagePIDFile},
		"export const App = () => 'ui-v1';",
		nil,
	)
	t1, d1, b1 := makeManifest(files, nil)
	code, reply := postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       t1,
		TreeDigest: d1,
		Page:       true,
		Mount:      "/chat",
	}, b1, false), "")
	if code != http.StatusOK {
		t.Fatalf("initial sync failed (%d): %+v", code, reply)
	}

	// 1. Verify HOLON_PAGE_DEV_URL, HOLON_PAGE_SOCKET, HOLON_PAGE_BASE, and dist/mcp symlink.
	_, envJSON := getText(t, srv.URL+"/env")
	var envInfo struct {
		PID        int    `json:"pid"`
		PageDevURL string `json:"pageDevURL"`
		PageSocket string `json:"pageSocket"`
		PageBase   string `json:"pageBase"`
		HasDistMCP bool   `json:"hasDistMCP"`
	}
	if err := json.Unmarshal([]byte(envJSON), &envInfo); err != nil {
		t.Fatal(err)
	}
	wantSock := filepath.Join(root, "run", "page.sock")
	if envInfo.PageDevURL != "http://unix" || envInfo.PageSocket != wantSock || envInfo.PageBase != "/chat" || !envInfo.HasDistMCP {
		t.Fatalf("unexpected App page env/dist: %+v (wantSock=%s)", envInfo, wantSock)
	}

	// 2. Canonical URL validation (2-2C) via raw TCP HTTP/1.1 requests.
	parsedURL, _ := url.Parse(srv.URL)
	badRequests := []struct {
		method string
		target string
	}{
		{"GET", "//mcp"},
		{"POST", "//mcp"},
		{"GET", "/./mcp"},
		{"GET", "/../secret"},
		{"GET", "/chat/../secret"},
		{"GET", "/%2e%2e/secret"},
		{"GET", "/foo%2fbar"},
		{"GET", "/foo%5cbar"},
		{"GET", "/foo%00bar"},
	}
	for _, tc := range badRequests {
		conn, err := net.Dial("tcp", parsedURL.Host)
		if err != nil {
			t.Fatalf("dial %s: %v", parsedURL.Host, err)
		}
		_, _ = fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", tc.method, tc.target, parsedURL.Host)
		resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: tc.method})
		_ = conn.Close()
		if err != nil {
			t.Fatalf("raw %s %s read response: %v", tc.method, tc.target, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("raw %s %s status = %d, want 400", tc.method, tc.target, resp.StatusCode)
		}
	}

	// 3. Body-bearing GET /items routes directly to App with intact body (2-2B).
	getReq, err := http.NewRequest(http.MethodGet, srv.URL+"/items", strings.NewReader("payload-12345"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	getBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(getBody) != "app-items:payload-12345" {
		t.Fatalf("body-bearing GET /items = %d %q, want 200 app-items:payload-12345", resp.StatusCode, string(getBody))
	}

	// 4. Large (>64KiB) POST /mcp with Mcp-Method: resources/read passes straight to App (readView deleted!).
	largePayload := `{"jsonrpc":"2.0","id":1,"method":"resources/read","params":{"uri":"ui://page?a=1","pad":"` + strings.Repeat("x", 80<<10) + `"}}`
	mcpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/mcp", strings.NewReader(largePayload))
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpReq.Header.Set("Mcp-Method", "resources/read")
	mcpResp, err := http.DefaultClient.Do(mcpReq)
	if err != nil {
		t.Fatal(err)
	}
	var mcpOut struct {
		Len int `json:"len"`
	}
	_ = json.NewDecoder(mcpResp.Body).Decode(&mcpOut)
	_ = mcpResp.Body.Close()
	if mcpResp.StatusCode != http.StatusOK || mcpOut.Len != len(largePayload) {
		t.Fatalf("POST /mcp >64KiB = %d len=%d (want %d)", mcpResp.StatusCode, mcpOut.Len, len(largePayload))
	}

	// 5. Body-less GET / hits Page (200), GET /api-route returns 404 from Page and falls back cleanly to App (200).
	if c, body := getText(t, srv.URL+"/"); c != http.StatusOK || body != "page:export const App = () => 'ui-v1';" {
		t.Fatalf("GET / from Page = %d %q", c, body)
	}
	if c, body := getText(t, srv.URL+"/api-route"); c != http.StatusOK || body != "app-api-route:hmr-v1" {
		t.Fatalf("GET /api-route fallback = %d %q", c, body)
	}

	// 6. Page-only edit (ui/App.tsx) -> notifies Page via POST /changed WITHOUT restarting App!
	_, appPIDBefore := getText(t, srv.URL+"/pid")
	_, pagePIDBefore := getText(t, srv.URL+"/page-pid")

	files2 := nodePageAppFiles(
		fakeAppSpec{Version: "hmr-v1"},
		fakePageSpec{CreateDistMCP: true, PIDFile: pagePIDFile},
		"export const App = () => 'ui-v2-hmr';",
		nil,
	)
	t2, d2, b2 := makeManifest(files2, nil)
	code, reply = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       t2,
		TreeDigest: d2,
		Page:       true,
		Mount:      "/chat",
	}, b2, false), "")
	if code != http.StatusOK {
		t.Fatalf("page-only HMR sync failed (%d): %+v", code, reply)
	}

	_, appPIDAfter := getText(t, srv.URL+"/pid")
	_, pagePIDAfter := getText(t, srv.URL+"/page-pid")
	if appPIDAfter != appPIDBefore {
		t.Fatalf("page-only edit restarted App! pid %s -> %s", appPIDBefore, appPIDAfter)
	}
	if pagePIDAfter != pagePIDBefore {
		t.Fatalf("page-only edit restarted Page! pid %s -> %s", pagePIDBefore, pagePIDAfter)
	}
	if diskUI, err := os.ReadFile(filepath.Join(root, "page", "ui", "App.tsx")); err != nil || string(diskUI) != "export const App = () => 'ui-v2-hmr';" {
		t.Fatalf("/app/page/ui/App.tsx = %q (%v)", string(diskUI), err)
	}
	if c, body := getText(t, srv.URL+"/"); c != http.StatusOK || body != "page:export const App = () => 'ui-v2-hmr';" {
		t.Fatalf("GET / after HMR = %d %q", c, body)
	}
	if c, changesJSON := getText(t, srv.URL+"/page-changes"); c != http.StatusOK || !strings.Contains(changesJSON, `"ui/App.tsx"`) {
		t.Fatalf("Page did not receive /changed for ui/App.tsx: %d %s", c, changesJSON)
	}

	// 7. Caller-cancel resilience during Page.Tell (2-2D):
	// First restart Page with TellDelayMs=180ms, then send a page-only edit whose caller cancels at 30ms.
	files3 := nodePageAppFiles(
		fakeAppSpec{Version: "hmr-v1-slow-tell"},
		fakePageSpec{TellDelayMs: 180, PIDFile: pagePIDFile},
		"export const App = () => 'ui-v3';",
		nil,
	)
	t3, d3, b3 := makeManifest(files3, nil)
	code, _ = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       t3,
		TreeDigest: d3,
		Page:       true,
		Mount:      "/chat",
	}, b3, false), "")
	if code != http.StatusOK {
		t.Fatalf("setup slow-tell failed: %d", code)
	}
	_, appPID3 := getText(t, srv.URL+"/pid")
	_, pagePID3 := getText(t, srv.URL+"/page-pid")

	files4 := nodePageAppFiles(
		fakeAppSpec{Version: "hmr-v1-slow-tell"},
		fakePageSpec{TellDelayMs: 180, PIDFile: pagePIDFile},
		"export const App = () => 'ui-v4-after-cancel';",
		nil,
	)
	t4, d4, b4 := makeManifest(files4, nil)
	cancelCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	req4, _ := http.NewRequestWithContext(cancelCtx, http.MethodPost, srv.URL+runtimecontract.SyncPath, bytes.NewReader(
		encodeSyncStream(t, runtimecontract.SyncHeader{
			Tree:       t4,
			TreeDigest: d4,
			Page:       true,
			Mount:      "/chat",
		}, b4, false),
	))
	_, _ = http.DefaultClient.Do(req4)

	// Wait for supervisor-owned Tell(2s) to finish cleanly.
	time.Sleep(300 * time.Millisecond)
	_, appPID4 := getText(t, srv.URL+"/pid")
	_, pagePID4 := getText(t, srv.URL+"/page-pid")
	if appPID4 != appPID3 || pagePID4 != pagePID3 {
		t.Fatalf("caller cancel killed App or Page! app %s->%s, page %s->%s", appPID3, appPID4, pagePID3, pagePID4)
	}
	if c, body := getText(t, srv.URL+"/"); c != http.StatusOK || body != "page:export const App = () => 'ui-v4-after-cancel';" {
		t.Fatalf("Page unhealthy after caller cancel: %d %q", c, body)
	}

	// 8. SIGKILL Page -> RouterSnapshot clears Page so body-less GET / and HEAD / fall back to App (2-2A)!
	pidRaw, err := os.ReadFile(pagePIDFile)
	if err != nil {
		t.Fatalf("read page pid: %v", err)
	}
	pagePID, err := strconv.Atoi(strings.TrimSpace(string(pidRaw)))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pagePID, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL page %d: %v", pagePID, err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := getStatus(t, srv.URL)
		if st.AppReady && !st.PageReady {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	st := getStatus(t, srv.URL)
	if !st.AppReady || st.PageReady {
		t.Fatalf("expected AppReady=true, PageReady=false after Page SIGKILL, got %+v", st)
	}

	if c, body := getText(t, srv.URL+"/"); c != http.StatusOK || body != "app:hmr-v1-slow-tell:/" {
		t.Fatalf("GET / after Page SIGKILL = %d %q, want 200 fallback to App", c, body)
	}
	headResp, err := http.Head(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD / after Page SIGKILL = %d, want 200 fallback to App", headResp.StatusCode)
	}
}

func TestSubreaperProcessTreeIsolation(t *testing.T) {
	root := shortTempDir(t)
	_, srv := startTestSupervisor(t, host.Config{
		RootDir:   root,
		StepGrace: 10 * time.Second,
		StopGrace: 200 * time.Millisecond,
	})

	sharedPkgJSON := []byte(`{"name":"demo","version":"1.0.0","scripts":{"build":"build-step"}}`)

	// 1. App v1 spawns a double-fork setsid() empty-comm daemon ignoring SIGTERM (2-4A, 2-4B).
	v1Marker := fmt.Sprintf("APP_V1_%d", time.Now().UnixNano())
	v1Files := nodeAppFiles(fakeAppSpec{
		Version:           "daemon-v1",
		SpawnDaemonMarker: v1Marker,
	}, nil)
	v1Files["package.json"] = blobSpec{content: sharedPkgJSON}
	t1, d1, b1 := makeManifest(v1Files, nil)
	code, reply := postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{Tree: t1, TreeDigest: d1}, b1, false), "")
	if code != http.StatusOK {
		t.Fatalf("daemon-v1 sync failed (%d): %+v", code, reply)
	}
	if runtime.GOOS == "linux" {
		deadline := time.Now().Add(time.Second)
		for len(findTaggedProcs(v1Marker)) == 0 && time.Now().Before(deadline) {
			time.Sleep(15 * time.Millisecond)
		}
		if procs := findTaggedProcs(v1Marker); len(procs) == 0 {
			t.Fatalf("expected v1 setsid daemon running before reload")
		}
	}

	// Reload to App v2 -> v1 and its entire detached daemon tree MUST be reaped!
	v2Files := nodeAppFiles(fakeAppSpec{Version: "clean-v2"}, nil)
	v2Files["package.json"] = blobSpec{content: sharedPkgJSON}
	t2, d2, b2 := makeManifest(v2Files, nil)
	code, reply = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{Tree: t2, TreeDigest: d2}, b2, false), "")
	if code != http.StatusOK {
		t.Fatalf("clean-v2 sync failed (%d): %+v", code, reply)
	}
	if runtime.GOOS == "linux" {
		deadline := time.Now().Add(2 * time.Second)
		for len(findTaggedProcs(v1Marker)) > 0 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if survivors := findTaggedProcs(v1Marker); len(survivors) != 0 {
			t.Fatalf("v1 setsid daemon survived reload: %v", survivors)
		}
	}

	// 2. Failing build step (exit 3) that spawns a setsid() empty-comm daemon MUST be
	// reaped with 0ms grace (NOT stalling for StepGrace=10s!) while clean-v2 stays 200 OK (2-4C).
	buildMarker := fmt.Sprintf("BUILD_FAIL_%d", time.Now().UnixNano())
	t3, d3, b3 := makeManifest(map[string]blobSpec{
		"package.json":            {content: sharedPkgJSON},
		"server.js":               {content: []byte(`{"version":"v3"}`)},
		"build-daemon-marker.txt": {content: []byte(buildMarker)},
		"build-fail.txt":          {content: []byte("BUILD_STEP_FAILED_FAST")},
	}, nil)
	t0 := time.Now()
	code, reply = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       t3,
		TreeDigest: d3,
		Page:       true, // Mount="" so static plan.Build runs!
	}, b3, false), "")
	endNS := time.Now().UnixNano()
	elapsed := time.Since(t0)

	if code != http.StatusUnprocessableEntity {
		t.Fatalf("failed build status = %d (reply=%+v), want 422", code, reply)
	}
	if !strings.Contains(reply.Output, "BUILD_STEP_FAILED_FAST") {
		t.Fatalf("failed build missing diagnostic output: %q", reply.Output)
	}
	if elapsed >= 4*time.Second {
		t.Fatalf("failed build with setsid daemon stalled for %v (StepGrace=10s)", elapsed)
	}
	var exitNS int64
	for _, line := range strings.Split(reply.Output, "\n") {
		if val, ok := strings.CutPrefix(strings.TrimSpace(line), "EXIT_NS="); ok {
			exitNS, _ = strconv.ParseInt(val, 10, 64)
		}
	}
	if exitNS == 0 {
		t.Fatalf("missing EXIT_NS in build output: %q", reply.Output)
	}
	teardown := time.Duration(endNS - exitNS)
	if teardown >= 500*time.Millisecond {
		t.Fatalf("post-exit teardown with setsid daemon took %v (want <500ms, StepGrace=10s)", teardown)
	}
	t.Logf("failed build (exit 3) reaped setsid daemon in %.1fms (total sync %v, StepGrace=10s)", float64(teardown)/1e6, elapsed.Round(time.Millisecond))
	if runtime.GOOS == "linux" {
		if survivors := findTaggedProcs(buildMarker); len(survivors) != 0 {
			t.Fatalf("failed build setsid daemon survived: %v", survivors)
		}
	}
	if c, ver := getText(t, srv.URL+"/version"); c != http.StatusOK || ver != "clean-v2" {
		t.Fatalf("clean-v2 disturbed after failed build: %d %q", c, ver)
	}
}

func TestPreDeployHookStopsOldAppFirst(t *testing.T) {
	_, srv := startTestSupervisor(t, host.Config{})

	// Boot v1.
	t1, d1, b1 := makeManifest(nodeAppFiles(fakeAppSpec{Version: "hook-v1"}, nil), nil)
	code, reply := postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{Tree: t1, TreeDigest: d1}, b1, false), "")
	if code != http.StatusOK {
		t.Fatalf("v1 sync failed (%d): %+v", code, reply)
	}
	_, oldPID := getText(t, srv.URL+"/pid")

	// Sync v2 with Hook=true and an executable hooks/pre-deploy script that asserts
	// oldPID is already stopped before writing hookOutFile!
	hookOut := filepath.Join(t.TempDir(), "hook-ran.txt")
	hookScript := fmt.Sprintf("#!/bin/sh\nif kill -0 %s 2>/dev/null; then\n  echo OLD_APP_STILL_ALIVE >&2\n  exit 1\nfi\necho HOOK_OK > '%s'\n", oldPID, hookOut)
	t2, d2, b2 := makeManifest(nodeAppFiles(fakeAppSpec{Version: "hook-v2"}, map[string]blobSpec{
		"hooks/pre-deploy": {content: []byte(hookScript), mode: 0o755},
	}), nil)
	code, reply = postSync(t, srv.URL, encodeSyncStream(t, runtimecontract.SyncHeader{
		Tree:       t2,
		TreeDigest: d2,
		Hook:       true,
	}, b2, false), "")
	if code != http.StatusOK {
		t.Fatalf("hook sync failed (%d): %+v", code, reply)
	}
	data, err := os.ReadFile(hookOut)
	if err != nil || strings.TrimSpace(string(data)) != "HOOK_OK" {
		t.Fatalf("hook output = %q (%v), want HOOK_OK", string(data), err)
	}
	if c, ver := getText(t, srv.URL+"/version"); c != http.StatusOK || ver != "hook-v2" {
		t.Fatalf("expected hook-v2 after hook sync, got %d %q", c, ver)
	}
}
