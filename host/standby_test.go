package host

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
)

type cancelOnEOF struct {
	r      io.Reader
	cancel context.CancelFunc
}

func (c cancelOnEOF) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if errors.Is(err, io.EOF) {
		c.cancel()
	}
	return n, err
}

func standbyArchive(t *testing.T, msg string) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, _ := zstd.NewWriter(&buf, zstd.WithEncoderConcurrency(1))
	tw := tar.NewWriter(enc)
	code := `import os
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers()
        self.wfile.write("|".join(["` + msg + `", *(os.environ.get(k, "") for k in ("HOLON_SESSION", "OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES"))]).encode())
HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), H).serve_forever()
`
	for name, content := range map[string]string{"pyproject.toml": "[project]\nname='a'\n", "uv.lock": "version = 1\n", "server.py": code} {
		_ = tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(content))})
		_, _ = tw.Write([]byte(content))
	}
	if err := errors.Join(tw.Close(), enc.Close()); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func startStandbyTestSup(t *testing.T, cfg Config) (*Supervisor, string) {
	t.Helper()
	cfg.RootDir, cfg.StepGrace, cfg.StopGrace = t.TempDir(), 200*time.Millisecond, 200*time.Millisecond
	sup, err := NewSupervisor(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(sup)
	t.Cleanup(func() { srv.Close(); sup.Close() })
	return sup, srv.URL
}

func TestStandby(t *testing.T) {
	binDir := t.TempDir()
	uv := "#!/bin/sh\nmkdir -p \"$UV_PROJECT_ENVIRONMENT/bin\"\nprintf '#!/bin/sh\\nexec python3 \"$3\"\\n' > \"$UV_PROJECT_ENVIRONMENT/bin/python\"\nchmod +x \"$UV_PROJECT_ENVIRONMENT/bin/python\"\n"
	if err := os.WriteFile(filepath.Join(binDir, "uv"), []byte(uv), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, tc := range []struct{ file, registry, want string }{
		{"/tmp/cp.json", "http://127.0.0.1:5000", runtimecontract.CheckpointFileEnv},
		{"", "http://registry.example:5000/v2", "invalid " + runtimecontract.CheckpointRegistryEnv},
	} {
		if _, err := NewSupervisor(t.Context(), Config{RootDir: t.TempDir(), CheckpointFile: tc.file, CheckpointRegistry: tc.registry}); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("NewSupervisor(%q, %q) = %v, want %q", tc.file, tc.registry, err, tc.want)
		}
	}

	enc := func(c runtimecontract.CheckpointClaim) string {
		s, err := runtimecontract.EncodeCheckpointClaim(c)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	gate, entered, sentB := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var firstHead sync.Once
	var hits, bHits, rogueHits atomic.Int32
	var validToken atomic.Value
	validToken.Store("pull-1")
	rogue := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { rogueHits.Add(1) }))
	t.Cleanup(rogue.Close)
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if strings.HasSuffix(r.URL.Path, "/manifests/session-b") {
			bHits.Add(1)
		}
		if r.Header.Get(protocol.HeaderAuthorization) != protocol.BearerPrefix+validToken.Load().(string) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/manifests/session-500"):
			w.WriteHeader(http.StatusInternalServerError)
		case strings.HasSuffix(r.URL.Path, "/manifests/session-302"):
			http.Redirect(w, r, rogue.URL, http.StatusFound)
		case strings.HasSuffix(r.URL.Path, "/manifests/session-hang"):
			<-r.Context().Done()
		default:
			if strings.HasSuffix(r.URL.Path, "/manifests/session-a") {
				firstHead.Do(func() { close(entered); <-gate })
			}
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(reg.Close)

	sup, url := startStandbyTestSup(t, Config{CheckpointRegistry: reg.URL})
	if resp, err := http.Get(url + "/"); err != nil || resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" || hits.Load() != 0 {
		t.Fatalf("idle = %+v (%v), hits=%d", resp, err, hits.Load())
	} else {
		_ = resp.Body.Close()
	}

	post := func(ctx context.Context, baseURL string, body []byte, claims ...string) int {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+runtimecontract.SyncPath, bytes.NewReader(body))
		req.Header.Set(protocol.HeaderContentType, runtimecontract.SourceMediaType)
		req.Header[runtimecontract.CheckpointClaimHeader] = claims
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	getBody := func(baseURL string) string {
		resp, err := http.Get(baseURL + "/")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}

	first, second := standbyArchive(t, "first"), standbyArchive(t, "second")
	const attrs = "service.namespace=holon-s-0123456789abcdef0123,holon.session=demo-a"
	recA := runtimecontract.CheckpointRecord{Registry: reg.URL, Repository: "holon/u/a/app", Tag: "session-a", Token: "pull-1"}
	claimA := runtimecontract.CheckpointClaim{
		Checkpoint: recA,
		Env:        map[string]string{runtimecontract.SessionEnv: "demo-a", protocol.OTELServiceNameEnv: "alpha", protocol.OTELResourceAttributesEnv: attrs},
	}
	rogueC, badTokC, errRegC, redirC, conflictC, renewedC := claimA, claimA, claimA, claimA, claimA, claimA
	rogueC.Checkpoint.Registry, badTokC.Checkpoint.Token, errRegC.Checkpoint.Tag = rogue.URL, "wrong", "session-500"
	redirC.Checkpoint.Tag, conflictC.Checkpoint.Tag, renewedC.Checkpoint.Token = "session-302", "session-b", "pull-2"
	rawA, rawConflict := enc(claimA), enc(conflictC)

	for _, tc := range []struct {
		body   []byte
		claims []string
		want   int
	}{
		{first, nil, http.StatusConflict},
		{first, []string{"***"}, http.StatusBadRequest},
		{first, []string{rawA, rawA}, http.StatusBadRequest},
		{first, []string{enc(rogueC)}, http.StatusForbidden},
		{first, []string{enc(badTokC)}, http.StatusUnauthorized},
		{first, []string{enc(errRegC)}, http.StatusBadGateway},
		{first, []string{enc(redirC)}, http.StatusBadGateway},
		{[]byte("not-zstd"), []string{rawConflict}, http.StatusBadRequest},
	} {
		if got := post(t.Context(), url, tc.body, tc.claims...); got != tc.want {
			t.Fatalf("pre-claim got %d, want %d", got, tc.want)
		}
	}

	bHits.Store(0)
	resA, resB := make(chan int, 1), make(chan int, 1)
	go func() { resA <- post(t.Context(), url, first, rawA) }()
	<-entered
	go func() {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { close(sentB) }})
		resB <- post(ctx, url, second, rawConflict)
	}()
	<-sentB
	close(gate)
	if stA, stB := <-resA, <-resB; stA != http.StatusOK || stB != http.StatusConflict || bHits.Load() != 0 || rogueHits.Load() != 0 {
		t.Fatalf("concurrent: A=%d B=%d bHits=%d rogue=%d", stA, stB, bHits.Load(), rogueHits.Load())
	}
	if got := getBody(url); got != "first|demo-a|alpha|"+attrs {
		t.Fatalf("app = %q", got)
	}

	hitsBefore := hits.Load()
	if got := post(t.Context(), url, second); got != http.StatusOK || hits.Load() != hitsBefore {
		t.Fatalf("claim-free sync = %d, delta hits = %d", got, hits.Load()-hitsBefore)
	}
	if got := getBody(url); got != "second|demo-a|alpha|"+attrs {
		t.Fatalf("app after claim-free = %q", got)
	}
	validToken.Store("pull-2")
	if got := post(t.Context(), url, first, rawA); got != http.StatusUnauthorized {
		t.Fatalf("expired renewal = %d, want 401", got)
	}
	if got := post(t.Context(), url, first, enc(renewedC)); got != http.StatusOK || sup.standby.latched.Load().Checkpoint.Token != "pull-2" {
		t.Fatalf("renewed sync = %d, token = %q", got, sup.standby.latched.Load().Checkpoint.Token)
	}
	if got := post(t.Context(), url, second, rawConflict); got != http.StatusConflict {
		t.Fatalf("post-claim conflict = %d, want 409", got)
	}

	t.Setenv(runtimecontract.SessionEnv, "demo-file")
	cpFile := filepath.Join(t.TempDir(), "cp.json")
	fileRec := recA
	fileRec.Tag, fileRec.Token = "session-file", "pull-2"
	b, _ := json.Marshal(fileRec)
	_ = os.WriteFile(cpFile, b, 0o600)
	_, furl := startStandbyTestSup(t, Config{CheckpointFile: cpFile})
	fileClaim := runtimecontract.CheckpointClaim{Checkpoint: fileRec, Env: map[string]string{runtimecontract.SessionEnv: "demo-file"}}
	if got := post(t.Context(), furl, first, enc(fileClaim)); got != http.StatusOK {
		t.Fatalf("file-backed matching claim = %d, want 200", got)
	}
	fileClaim.Env = map[string]string{runtimecontract.SessionEnv: "demo-other"}
	if got := post(t.Context(), furl, first, enc(fileClaim)); got != http.StatusConflict {
		t.Fatalf("file-backed conflict = %d, want 409", got)
	}
	_, surl := startStandbyTestSup(t, Config{})
	if got := post(t.Context(), surl, first, rawA); got != http.StatusConflict {
		t.Fatalf("standalone claim = %d, want 409", got)
	}

	csup, curl := startStandbyTestSup(t, Config{CheckpointRegistry: reg.URL})
	origVerify, origRead := claimVerifyTimeout, syncReadTimeout
	claimVerifyTimeout, syncReadTimeout = 50*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { claimVerifyTimeout, syncReadTimeout = origVerify, origRead })
	hangC := renewedC
	hangC.Checkpoint.Tag = "session-hang"
	if got := post(t.Context(), curl, first, enc(hangC)); got != http.StatusBadGateway {
		t.Fatalf("hung verify = %d, want 502", got)
	}
	pr, pw := io.Pipe()
	stallReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, curl+runtimecontract.SyncPath, pr)
	stallReq.Header.Set(protocol.HeaderContentType, runtimecontract.SourceMediaType)
	stallReq.Header.Set(runtimecontract.CheckpointClaimHeader, enc(renewedC))
	stallResp, err := http.DefaultClient.Do(stallReq)
	_ = pw.Close()
	if err != nil {
		t.Fatal(err)
	}
	_ = stallResp.Body.Close()
	if left := readDir(csup.dir("gen")); stallResp.StatusCode != http.StatusRequestTimeout || csup.standby.latched.Load().Checkpoint.Registry != "" || len(left) != 0 {
		t.Fatalf("stalled body = %d, rec = %+v, staged = %d", stallResp.StatusCode, csup.standby.latched.Load().Checkpoint, len(left))
	}
	claimVerifyTimeout, syncReadTimeout = origVerify, origRead

	ctx, cancel := context.WithCancel(t.Context())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://pod"+runtimecontract.SyncPath, io.NopCloser(cancelOnEOF{bytes.NewReader(first), cancel}))
	req.Header.Set(protocol.HeaderContentType, runtimecontract.SourceMediaType)
	req.Header.Set(runtimecontract.CheckpointClaimHeader, enc(renewedC))
	w := httptest.NewRecorder()
	csup.HandleSync(w, req)
	if left := readDir(csup.dir("gen")); w.Code != http.StatusServiceUnavailable || csup.standby.latched.Load().Checkpoint.Registry != "" || len(left) != 0 {
		t.Fatalf("canceled sync = %d, rec = %+v, staged = %d", w.Code, csup.standby.latched.Load().Checkpoint, len(left))
	}

	reqTok := func(tok string) *http.Request {
		c := claimA
		c.Checkpoint.Token = tok
		r := httptest.NewRequest(http.MethodPost, runtimecontract.SyncPath, nil)
		r.Header.Set(runtimecontract.CheckpointClaimHeader, enc(c))
		return r
	}
	noop := func(runtimecontract.CheckpointRecord) error { return nil }
	err1 := csup.standby.claim(reqTok("pull-1"), noop)
	t3InVerify, t2Done, t3Done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		t3Done <- csup.standby.claim(reqTok("pull-3"), func(runtimecontract.CheckpointRecord) error {
			close(t3InVerify)
			<-t2Done
			return nil
		})
	}()
	<-t3InVerify
	err2 := csup.standby.claim(reqTok("pull-2"), noop)
	close(t2Done)
	if err := errors.Join(err1, err2, <-t3Done); err != nil || csup.standby.latched.Load().Checkpoint.Token != "pull-3" {
		t.Fatalf("concurrent renewal = %q (%v), want pull-3", csup.standby.latched.Load().Checkpoint.Token, err)
	}
}
