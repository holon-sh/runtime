package host

import (
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
)

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c cancelOnClose) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err == nil {
		resp.Body = cancelOnClose{resp.Body, c.cancel}
	}
	return resp, err
}

func (c cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

func (r *running) postClaim(path string, body []byte, tok string, want int, claims ...string) string {
	r.t.Helper()
	h := http.Header{runtimecontract.OverlayClaimHeader: claims}
	if tok != "" {
		h.Set(runtimecontract.RegistryTokenHeader, tok)
	}
	status, data, err := r.doHeaders(r.t.Context(), http.MethodPost, path, body, h)
	if err != nil || status != want {
		r.t.Fatalf("%s: got %d %q (%v), want %d", path, status, data, err, want)
	}
	return data
}

func envApp(msg string) string {
	return `import os
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers()
        self.wfile.write("|".join(["` + msg + `", *(os.environ.get(k, "") for k in ("HOLON_SESSION", "OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES"))]).encode())
HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), H).serve_forever()
`
}

func TestStandby(t *testing.T) {
	t.Setenv(reloadDirEnv, t.TempDir())
	t.Setenv(seedEnv, t.TempDir())
	for _, tc := range []struct{ file, registry, want string }{
		{"", "", runtimecontract.OverlayFileEnv},
		{"/tmp/overlay", "http://127.0.0.1:5000", runtimecontract.OverlayFileEnv},
		{"", "http://registry.example:5000/v2", "invalid " + runtimecontract.OverlayRegistryEnv},
	} {
		t.Setenv(runtimecontract.OverlayFileEnv, tc.file)
		t.Setenv(runtimecontract.OverlayRegistryEnv, tc.registry)
		if err := Run(t.Context()); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("Run(%q, %q) = %v, want %q", tc.file, tc.registry, err, tc.want)
		}
	}

	enc := func(c runtimecontract.OverlayClaim) string {
		s, err := runtimecontract.EncodeOverlayClaim(c)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	held := map[string][]byte{}
	saveCode := func(code string) string { return save(held, overlay(source("one", code, false))) }
	first, srcB := saveCode(envApp("first")), "sha256:"+strings.Repeat("b", 64)
	repo := repository(t, held)
	gate, entered, sentB := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var firstFetch sync.Once
	var hits, bHits, rogueHits atomic.Int32
	var pullToken atomic.Value
	pullToken.Store("pull-1")
	rec := behind(t, repo("session-a"), func(w http.ResponseWriter, r *http.Request, reg http.Handler) {
		hits.Add(1)
		if strings.HasSuffix(r.URL.Path, "/blobs/"+srcB) {
			bHits.Add(1)
		}
		if r.Header.Get("Authorization") == "Bearer push" && strings.HasSuffix(r.URL.Path, "/blobs/"+first) {
			firstFetch.Do(func() { close(entered); <-gate })
		}
		if r.Header.Get("Authorization") == "Bearer "+pullToken.Load().(string) {
			r = r.Clone(r.Context())
			r.Header.Set("Authorization", "Bearer pull")
		}
		reg.ServeHTTP(w, r)
	})
	rec.Token = "pull-1"
	rogue := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { rogueHits.Add(1) }))
	t.Cleanup(rogue.Close)

	r := run(t, runtimecontract.OverlayRecord{Registry: rec.Registry})
	if resp, err := http.Get("http://" + r.address); err != nil || resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" || hits.Load() != 0 {
		t.Fatalf("idle = %+v, %v, hits=%d", resp, err, hits.Load())
	} else {
		_ = resp.Body.Close()
	}

	body := reload(first, false)
	const attrs = "service.namespace=holon-s-0123456789abcdef0123,holon.session=demo-a"
	claimA := runtimecontract.OverlayClaim{
		Overlay: rec,
		Env:     map[string]string{runtimecontract.SessionEnv: "demo-a", protocol.OTELServiceNameEnv: "alpha", protocol.OTELResourceAttributesEnv: attrs},
	}
	rogueClaim, renewed, conflict := claimA, claimA, claimA
	rogueClaim.Overlay.Registry, renewed.Overlay.Token, conflict.Overlay.Tag = rogue.URL, "pull-2", "session-b"
	rawA, rawRogue, rawConflict := enc(claimA), enc(rogueClaim), enc(conflict)
	for _, tc := range []struct {
		tok    string
		want   int
		claims []string
	}{
		{"", http.StatusUnauthorized, []string{rawA}},
		{"push", http.StatusConflict, nil},
		{"push", http.StatusBadRequest, []string{"***"}},
		{"push", http.StatusBadRequest, []string{rawA, rawA}},
		{"push", http.StatusForbidden, []string{rawRogue}},
		{"wrong", http.StatusBadGateway, []string{rawA}},
	} {
		r.postClaim(runtimecontract.ReloadPath, body, tc.tok, tc.want, tc.claims...)
	}

	resA, resB := make(chan int, 1), make(chan int, 1)
	go func() {
		st, _, _ := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, body, http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {rawA}})
		resA <- st
	}()
	<-entered
	go func() {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { close(sentB) }})
		st, _, _ := r.doHeaders(ctx, http.MethodPost, runtimecontract.ReloadPath, reload(srcB, false), http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {rawConflict}})
		resB <- st
	}()
	<-sentB
	close(gate)
	if stA, stB := <-resA, <-resB; stA != http.StatusOK || stB != http.StatusConflict || bHits.Load() != 0 || rogueHits.Load() != 0 {
		t.Fatalf("concurrent claims: A=%d B=%d bHits=%d rogue=%d", stA, stB, bHits.Load(), rogueHits.Load())
	}
	r.gets(http.MethodGet, "/", "first|demo-a|alpha|"+attrs)
	if src, _, _ := recordedFor(held, "session-a"); src != first {
		t.Fatalf("recorded = %q, want %q", src, first)
	}

	pullToken.Store("pull-2")
	r.postClaim(runtimecontract.ReloadPath, reload(saveCode(envApp("second")), false), "push", http.StatusOK, enc(renewed))
	r.poll("second|demo-a|alpha|" + attrs)
	r.post(runtimecontract.ReloadPath, reload(saveCode("raise SystemExit(1)"), false), http.StatusInternalServerError, "")
	r.poll("second|demo-a|alpha|" + attrs)
	r.postClaim(runtimecontract.ReloadPath, body, "push", http.StatusConflict, rawConflict)
	r.poll("second|demo-a|alpha|" + attrs)

	builtRec := repo("session-build")
	br := run(t, runtimecontract.OverlayRecord{Registry: builtRec.Registry})
	data := br.postClaim(runtimecontract.BuildPath, build(first, runtimecontract.Build{Run: []string{"sh", "-c", "printf %s \"$HOLON_SESSION\""}}), "push", http.StatusOK, enc(runtimecontract.OverlayClaim{Overlay: builtRec, Env: map[string]string{runtimecontract.SessionEnv: "demo-build"}}))
	var reply runtimecontract.BuildReply
	if err := json.Unmarshal([]byte(data), &reply); err != nil || reply.Ran == nil || reply.Ran.Stdout != "demo-build" {
		t.Fatalf("build reply = %+v (%v)", reply, err)
	}

	t.Setenv(runtimecontract.SessionEnv, "demo-file")
	fileRec := repo("session-file")
	fr := run(t, fileRec)
	fileClaim := runtimecontract.OverlayClaim{Overlay: fileRec, Env: map[string]string{runtimecontract.SessionEnv: "demo-file"}}
	fr.postClaim(runtimecontract.ReloadPath, body, "push", http.StatusOK, enc(fileClaim))
	fileClaim.Env = map[string]string{runtimecontract.SessionEnv: "demo-other"}
	fr.postClaim(runtimecontract.ReloadPath, body, "push", http.StatusConflict, enc(fileClaim))
	fr.gets(http.MethodGet, "/", "first|demo-file||")

	cancelRec := repo("session-cancel")
	s := &supervisor{root: filepath.Join(t.TempDir(), "source"), staging: make(chan struct{}, 4), asked: make(chan *job)}
	t.Setenv(runtimecontract.OverlayFileEnv, "")
	t.Setenv(runtimecontract.OverlayRegistryEnv, cancelRec.Registry)
	if err := s.standby.configure(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(s.beside(), 0o700); err != nil {
		t.Fatal(err)
	}
	reqFor := func(ctx context.Context, tok string, payload []byte) *http.Request {
		c := runtimecontract.OverlayClaim{Overlay: cancelRec, Env: map[string]string{runtimecontract.SessionEnv: "demo-cancel"}}
		c.Overlay.Token = tok
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://pod"+runtimecontract.ReloadPath, bytes.NewReader(payload))
		req.Header.Set(runtimecontract.RegistryTokenHeader, "push")
		req.Header.Set(runtimecontract.OverlayClaimHeader, enc(c))
		return req
	}
	ctx, cancel := context.WithCancel(t.Context())
	s.client = &http.Client{Transport: cancelOnClose{cancel: cancel}}
	if a := s.ask(reqFor(ctx, "pull-1", body)); status(a.err) != http.StatusServiceUnavailable {
		t.Fatalf("canceled ask = %v, want 503", a.err)
	}
	if place, err := s.standby.restorePlace(); err != nil || place.Registry != "" {
		t.Fatalf("canceled claim latched %+v (%v)", place, err)
	}
	if left, _ := filepath.Glob(filepath.Join(s.beside(), "*")); len(left) != 0 {
		t.Fatalf("canceled claim leaked staged dirs: %v", left)
	}
	noop := func(runtimecontract.OverlayRecord) error { return nil }
	if _, err := s.standby.claim(reqFor(t.Context(), "pull-1", nil), noop); err != nil {
		t.Fatalf("initial latch: %v", err)
	}
	t3InVerify, t2Done, t3Done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := s.standby.claim(reqFor(t.Context(), "pull-3", nil), func(runtimecontract.OverlayRecord) error {
			close(t3InVerify)
			<-t2Done
			return nil
		})
		t3Done <- err
	}()
	<-t3InVerify
	if _, err := s.standby.claim(reqFor(t.Context(), "pull-2", nil), noop); err != nil {
		t.Fatalf("T2 renewal: %v", err)
	}
	close(t2Done)
	if err := <-t3Done; err != nil {
		t.Fatalf("T3 renewal: %v", err)
	}
	if place, err := s.standby.restorePlace(); err != nil || place.Token != "pull-3" {
		t.Fatalf("latched = %+v (%v), want pull-3", place, err)
	}
}
