package host

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
)

type eofCancel func()

func (f eofCancel) Read([]byte) (int, error) { f(); return 0, io.EOF }

func standbyArchive(t *testing.T, msg string) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, _ := zstd.NewWriter(&buf, zstd.WithEncoderConcurrency(1))
	tw := tar.NewWriter(enc)
	code := "import os, http.server\nclass H(http.server.BaseHTTPRequestHandler):\n    def do_GET(self):\n        self.send_response(200); self.end_headers()\n        self.wfile.write('|'.join(['" + msg + "', *(os.environ.get(k, '') for k in ('HOLON_SESSION', 'OTEL_SERVICE_NAME', 'OTEL_RESOURCE_ATTRIBUTES'))]).encode())\nhttp.server.HTTPServer((os.environ['HOST'], int(os.environ['PORT'])), H).serve_forever()\n"
	for name, content := range map[string]string{"pyproject.toml": "[project]\nname='a'\n", "uv.lock": "version = 1\n", "server.py": code} {
		_ = tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(content))})
		_, _ = tw.Write([]byte(content))
	}
	if err := errors.Join(tw.Close(), enc.Close()); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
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

	gate, entered, sentB := make(chan struct{}), make(chan struct{}), make(chan struct{})
	t2InHead, t3Done := make(chan struct{}), make(chan struct{})
	var firstHead, renewHead sync.Once
	var hits, bHits, rogueHits atomic.Int32
	var validTokens atomic.Value
	validTokens.Store("pull-1")
	rogue := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { rogueHits.Add(1) }))
	t.Cleanup(rogue.Close)
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		tag := path.Base(r.URL.Path)
		if tag == "session-b" {
			bHits.Add(1)
		}
		tok, ok := strings.CutPrefix(r.Header.Get(protocol.HeaderAuthorization), protocol.BearerPrefix)
		if !ok || !slices.Contains(strings.Fields(validTokens.Load().(string)), tok) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if tok == "pull-2" {
			renewHead.Do(func() { close(t2InHead); <-t3Done })
		}
		switch tag {
		case "session-500":
			w.WriteHeader(http.StatusInternalServerError)
		case "session-302":
			http.Redirect(w, r, rogue.URL, http.StatusFound)
		case "session-hang":
			<-r.Context().Done()
		case "session-a":
			firstHead.Do(func() { close(entered); <-gate })
			fallthrough
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(reg.Close)

	startSup := func(cfg Config) (*Supervisor, string) {
		cfg.RootDir, cfg.StepGrace, cfg.StopGrace = t.TempDir(), 200*time.Millisecond, 200*time.Millisecond
		sup, err := NewSupervisor(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(sup)
		t.Cleanup(func() { srv.Close(); sup.Close() })
		return sup, srv.URL
	}
	syncReq := func(ctx context.Context, baseURL string, body io.Reader, claims ...string) *http.Request {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+runtimecontract.SyncPath, body)
		req.Header.Set(protocol.HeaderContentType, runtimecontract.SourceMediaType)
		req.Header[runtimecontract.CheckpointClaimHeader] = claims
		return req
	}
	post := func(ctx context.Context, baseURL string, body io.Reader, claims ...string) int {
		resp, err := http.DefaultClient.Do(syncReq(ctx, baseURL, body, claims...))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	assertSync := func(baseURL string, body []byte, want int, claims ...string) {
		t.Helper()
		if got := post(t.Context(), baseURL, bytes.NewReader(body), claims...); got != want {
			t.Fatalf("POST %s sync = %d, want %d", baseURL, got, want)
		}
	}
	get := func(baseURL string) (int, string) {
		resp, err := http.Get(baseURL + "/")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	const attrs = "service.namespace=holon-s-0123456789abcdef0123,holon.session=demo-a"
	recA := runtimecontract.CheckpointRecord{Registry: reg.URL, Repository: "holon/u/a/app", Tag: "session-a", Token: "pull-1"}
	claimA := runtimecontract.CheckpointClaim{
		Checkpoint: recA,
		Env:        map[string]string{runtimecontract.SessionEnv: "demo-a", protocol.OTELServiceNameEnv: "alpha", protocol.OTELResourceAttributesEnv: attrs},
	}
	claim := func(regURL, tag, tok string, env map[string]string) string {
		c := claimA
		c.Checkpoint.Registry, c.Checkpoint.Tag, c.Checkpoint.Token = cmp.Or(regURL, c.Checkpoint.Registry), cmp.Or(tag, c.Checkpoint.Tag), cmp.Or(tok, c.Checkpoint.Token)
		if env != nil {
			c.Env = env
		}
		s, err := runtimecontract.EncodeCheckpointClaim(c)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	sup, url := startSup(Config{CheckpointRegistry: reg.URL})
	if st, _ := get(url); st != http.StatusServiceUnavailable || hits.Load() != 0 {
		t.Fatalf("idle = %d hits=%d", st, hits.Load())
	}

	first, second := standbyArchive(t, "first"), standbyArchive(t, "second")
	rawA, rawConflict, rawRenewed := claim("", "", "", nil), claim("", "session-b", "", nil), claim("", "", "pull-2", nil)
	for _, tc := range []struct {
		body   []byte
		claims []string
		want   int
	}{
		{first, nil, http.StatusConflict},
		{first, []string{"***"}, http.StatusBadRequest},
		{first, []string{rawA, rawA}, http.StatusBadRequest},
		{first, []string{claim(rogue.URL, "", "", nil)}, http.StatusForbidden},
		{first, []string{claim("", "", "wrong", nil)}, http.StatusUnauthorized},
		{first, []string{claim("", "session-500", "", nil)}, http.StatusBadGateway},
		{first, []string{claim("", "session-302", "", nil)}, http.StatusBadGateway},
		{[]byte("not-zstd"), []string{rawConflict}, http.StatusBadRequest},
	} {
		assertSync(url, tc.body, tc.want, tc.claims...)
	}

	bHits.Store(0)
	resA, resB := make(chan int, 1), make(chan int, 1)
	go func() { resA <- post(t.Context(), url, bytes.NewReader(first), rawA) }()
	<-entered
	go func() {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { close(sentB) }})
		resB <- post(ctx, url, bytes.NewReader(second), rawConflict)
	}()
	<-sentB
	waiting, sentGet := make(chan int, 1), make(chan struct{})
	go func() {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { close(sentGet) }})
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url+"/", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			waiting <- 0
			return
		}
		_ = resp.Body.Close()
		waiting <- resp.StatusCode
	}()
	<-sentGet
	close(gate)
	if stA, stB := <-resA, <-resB; stA != http.StatusOK || stB != http.StatusConflict || bHits.Load() != 0 || rogueHits.Load() != 0 {
		t.Fatalf("concurrent: A=%d B=%d bHits=%d rogue=%d", stA, stB, bHits.Load(), rogueHits.Load())
	}
	if st := <-waiting; st != http.StatusOK {
		t.Fatalf("request during the first upload = %d, want it to wait for the app", st)
	}
	if _, got := get(url); got != "first|demo-a|alpha|"+attrs {
		t.Fatalf("app = %q", got)
	}

	hitsBefore := hits.Load()
	assertSync(url, second, http.StatusOK)
	if _, got := get(url); hits.Load() != hitsBefore || got != "second|demo-a|alpha|"+attrs {
		t.Fatalf("claim-free hits delta=%d app=%q", hits.Load()-hitsBefore, got)
	}

	rawRenew3 := claim("", "", "pull-3", nil)
	validTokens.Store("pull-2 pull-3")
	assertSync(url, first, http.StatusUnauthorized, rawA)
	resRenew2 := make(chan int, 1)
	go func() { resRenew2 <- post(t.Context(), url, bytes.NewReader(first), rawRenewed) }()
	<-t2InHead
	assertSync(url, first, http.StatusOK, rawRenew3)
	close(t3Done)
	st2 := <-resRenew2
	if tok := sup.standby.latched.Load().Checkpoint.Token; st2 != http.StatusOK || tok != "pull-3" {
		t.Fatalf("concurrent renewal: pull-2=%d latched=%q, want 200 / pull-3", st2, tok)
	}

	t.Setenv(runtimecontract.SessionEnv, "demo-file")
	cpFile := filepath.Join(t.TempDir(), "cp.json")
	fileRec := recA
	fileRec.Tag, fileRec.Token = "session-file", "pull-3"
	b, _ := json.Marshal(fileRec)
	_ = os.WriteFile(cpFile, b, 0o600)
	_, furl := startSup(Config{CheckpointFile: cpFile})
	_, surl := startSup(Config{})
	assertSync(furl, first, http.StatusOK, claim("", "session-file", "pull-3", map[string]string{runtimecontract.SessionEnv: "demo-file"}))
	assertSync(furl, first, http.StatusConflict, claim("", "session-file", "pull-3", map[string]string{runtimecontract.SessionEnv: "demo-other"}))
	assertSync(surl, first, http.StatusConflict, rawA)

	csup, curl := startSup(Config{CheckpointRegistry: reg.URL})
	checkFailedClaim := func(label string, got, want int) {
		t.Helper()
		if left := readDir(csup.dir("gen")); got != want || csup.standby.latched.Load().Checkpoint.Registry != "" || len(left) != 0 {
			t.Fatalf("%s = %d (want %d), rec = %+v, staged = %d", label, got, want, csup.standby.latched.Load().Checkpoint, len(left))
		}
	}
	origVerify, origRead := claimVerifyTimeout, syncReadTimeout
	claimVerifyTimeout, syncReadTimeout = 50*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { claimVerifyTimeout, syncReadTimeout = origVerify, origRead })
	assertSync(curl, first, http.StatusBadGateway, claim("", "session-hang", "pull-3", nil))
	pr, pw := io.Pipe()
	go func() {
		zw, _ := zstd.NewWriter(pw, zstd.WithEncoderConcurrency(1))
		_ = tar.NewWriter(zw).WriteHeader(&tar.Header{Name: runtimecontract.SourcePlanPath, Typeflag: tar.TypeReg, Mode: 0o644, Size: 64})
		_ = zw.Flush()
	}()
	stalled := post(t.Context(), curl, pr, rawRenew3)
	_ = pw.Close()
	checkFailedClaim("stalled plan body", stalled, http.StatusRequestTimeout)
	claimVerifyTimeout, syncReadTimeout = origVerify, origRead

	ctx, cancel := context.WithCancel(t.Context())
	w := httptest.NewRecorder()
	csup.HandleSync(w, syncReq(ctx, "http://pod", io.NopCloser(io.MultiReader(bytes.NewReader(first), eofCancel(cancel))), rawRenew3))
	checkFailedClaim("canceled sync", w.Code, http.StatusServiceUnavailable)
}
