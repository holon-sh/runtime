package host

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
)

func (r *running) sendClaim(path string, body []byte, headers http.Header, want int) string {
	r.t.Helper()
	status, data, err := r.doHeaders(r.t.Context(), http.MethodPost, path, body, headers)
	if err != nil || status != want {
		r.t.Fatalf("%s: got %d %q (%v), want %d", path, status, data, err, want)
	}
	return data
}

func claimHeader(t *testing.T, c runtimecontract.OverlayClaim) http.Header {
	t.Helper()
	encoded, err := runtimecontract.EncodeOverlayClaim(c)
	if err != nil {
		t.Fatal(err)
	}
	return http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {encoded}}
}

func saveOne(held map[string][]byte, code string) string {
	return save(held, overlay(source("one", code, false)))
}

func envApp(message string) string {
	return `import os
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers()
        self.wfile.write("|".join(["` + message + `", *(os.environ.get(k, "") for k in ("HOLON_SESSION", "OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES"))]).encode())
HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), H).serve_forever()
`
}

func TestStandbyBootErrors(t *testing.T) {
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
			t.Fatalf("Run(file=%q, registry=%q) = %v, want %q", tc.file, tc.registry, err, tc.want)
		}
	}
}

func TestStandbyClaimAndLatch(t *testing.T) {
	held := map[string][]byte{}
	var hits, rogueHits atomic.Int32
	var pullToken atomic.Value
	pullToken.Store("pull-1")
	rec := behind(t, repository(t, held)("session-a"), func(w http.ResponseWriter, r *http.Request, reg http.Handler) {
		hits.Add(1)
		if r.Header.Get("Authorization") == "Bearer "+pullToken.Load().(string) {
			r = r.Clone(r.Context())
			r.Header.Set("Authorization", "Bearer pull")
		}
		reg.ServeHTTP(w, r)
	})
	rec.Token = "pull-1"
	rogue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { rogueHits.Add(1) }))
	t.Cleanup(rogue.Close)

	r := run(t, runtimecontract.OverlayRecord{Registry: rec.Registry})
	resp, err := http.Get("http://" + r.address)
	if err != nil || resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" || hits.Load() != 0 {
		t.Fatalf("idle standby = %+v, %v, hits=%d", resp, err, hits.Load())
	}
	_ = resp.Body.Close()

	first := saveOne(held, envApp("first"))
	body := reload(first, false)
	const attrs = "service.namespace=holon-s-0123456789abcdef0123,holon.session=demo-a"
	claimA := runtimecontract.OverlayClaim{
		Overlay: rec,
		Env:     map[string]string{runtimecontract.SessionEnv: "demo-a", protocol.OTELServiceNameEnv: "alpha", protocol.OTELResourceAttributesEnv: attrs},
	}
	rogueClaim := claimA
	rogueClaim.Overlay.Registry = rogue.URL
	validH := claimHeader(t, claimA)
	rawA := validH.Get(runtimecontract.OverlayClaimHeader)
	for _, tc := range []struct {
		h    http.Header
		want int
	}{
		{http.Header{runtimecontract.OverlayClaimHeader: {rawA}}, http.StatusUnauthorized},
		{http.Header{runtimecontract.RegistryTokenHeader: {"push"}}, http.StatusConflict},
		{http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {"***"}}, http.StatusBadRequest},
		{http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {rawA, rawA}}, http.StatusBadRequest},
		{claimHeader(t, rogueClaim), http.StatusForbidden},
		{http.Header{runtimecontract.RegistryTokenHeader: {"wrong"}, runtimecontract.OverlayClaimHeader: {rawA}}, http.StatusBadGateway},
	} {
		r.sendClaim(runtimecontract.ReloadPath, body, tc.h, tc.want)
	}
	if rogueHits.Load() != 0 {
		t.Fatalf("rogue registry hits = %d, want 0", rogueHits.Load())
	}

	r.sendClaim(runtimecontract.ReloadPath, body, validH, http.StatusOK)
	r.gets(http.MethodGet, "/", "first|demo-a|alpha|"+attrs)
	if src, _, _ := recordedFor(held, "session-a"); src != first {
		t.Fatalf("recorded = %q, want %q", src, first)
	}

	renewed := claimA
	renewed.Overlay.Token = "pull-2"
	pullToken.Store("pull-2")
	r.sendClaim(runtimecontract.ReloadPath, reload(saveOne(held, envApp("second")), false), claimHeader(t, renewed), http.StatusOK)
	r.poll("second|demo-a|alpha|" + attrs)

	r.post(runtimecontract.ReloadPath, reload(saveOne(held, "raise SystemExit(1)"), false), http.StatusInternalServerError, "")
	r.poll("second|demo-a|alpha|" + attrs)

	conflict := claimA
	conflict.Overlay.Tag = "session-b"
	r.sendClaim(runtimecontract.ReloadPath, body, claimHeader(t, conflict), http.StatusConflict)
	r.poll("second|demo-a|alpha|" + attrs)
}

func TestStandbyConcurrentClaim(t *testing.T) {
	held := map[string][]byte{}
	srcA, srcB := saveOne(held, envApp("from-a")), "sha256:"+strings.Repeat("b", 64)
	gate, entered, sentB := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var firstFetch sync.Once
	var bHits atomic.Int32
	rec := behind(t, repository(t, held)("session-a"), func(w http.ResponseWriter, r *http.Request, reg http.Handler) {
		if strings.HasSuffix(r.URL.Path, "/blobs/"+srcB) {
			bHits.Add(1)
		}
		if strings.Contains(r.URL.Path, "/blobs/sha256:") {
			firstFetch.Do(func() { close(entered); <-gate })
		}
		reg.ServeHTTP(w, r)
	})
	r := run(t, runtimecontract.OverlayRecord{Registry: rec.Registry})
	claimA := runtimecontract.OverlayClaim{Overlay: rec, Env: map[string]string{runtimecontract.SessionEnv: "demo-a"}}
	claimB := claimA
	claimB.Overlay.Tag = "session-b"
	resA, resB := make(chan int, 1), make(chan int, 1)
	go func() {
		st, _, _ := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(srcA, false), claimHeader(t, claimA))
		resA <- st
	}()
	<-entered
	go func() {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { close(sentB) }})
		st, _, _ := r.doHeaders(ctx, http.MethodPost, runtimecontract.ReloadPath, reload(srcB, false), claimHeader(t, claimB))
		resB <- st
	}()
	<-sentB
	close(gate)
	if stA, stB := <-resA, <-resB; stA != http.StatusOK || stB != http.StatusConflict || bHits.Load() != 0 {
		t.Fatalf("concurrent claims: A=%d B=%d bHits=%d, want 200, 409, 0", stA, stB, bHits.Load())
	}
	r.poll("from-a|demo-a||")
}

func TestStandbyBuildAndFileBackedConflict(t *testing.T) {
	held := map[string][]byte{}
	src := saveOne(held, app("file-app"))
	rec := repository(t, held)("session-build")
	r := run(t, runtimecontract.OverlayRecord{Registry: rec.Registry})
	claim := runtimecontract.OverlayClaim{Overlay: rec, Env: map[string]string{runtimecontract.SessionEnv: "demo-build"}}
	data := r.sendClaim(runtimecontract.BuildPath, build(src, runtimecontract.Build{Run: []string{"sh", "-c", "printf %s \"$HOLON_SESSION\""}}), claimHeader(t, claim), http.StatusOK)
	var reply runtimecontract.BuildReply
	if err := json.Unmarshal([]byte(data), &reply); err != nil || reply.Ran == nil || reply.Ran.Stdout != "demo-build" {
		t.Fatalf("build reply = %+v (%v)", reply, err)
	}

	t.Setenv(runtimecontract.SessionEnv, "demo-file")
	fileRec := repository(t, held)("session-file")
	fr := run(t, fileRec)
	fileClaim := runtimecontract.OverlayClaim{Overlay: fileRec, Env: map[string]string{runtimecontract.SessionEnv: "demo-file"}}
	fr.sendClaim(runtimecontract.ReloadPath, reload(src, false), claimHeader(t, fileClaim), http.StatusOK)
	fileClaim.Env = map[string]string{runtimecontract.SessionEnv: "demo-other"}
	fr.sendClaim(runtimecontract.ReloadPath, reload(src, false), claimHeader(t, fileClaim), http.StatusConflict)
	fr.serves("file-app")
}
