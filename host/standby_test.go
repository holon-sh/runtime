package host

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
)

func setupStandby(t *testing.T, registryURL string) *running {
	t.Helper()
	r := setup(t, runtimecontract.OverlayRecord{})
	t.Setenv(runtimecontract.OverlayFileEnv, "")
	t.Setenv(runtimecontract.OverlayRegistryEnv, registryURL)
	return r
}

func (r *running) sendHeaders(path string, body []byte, headers http.Header, want int) string {
	r.t.Helper()
	status, data, err := r.doHeaders(r.t.Context(), http.MethodPost, path, body, headers)
	if err != nil || status != want {
		r.t.Fatalf("%s: got %d %q (%v), want %d", path, status, data, err, want)
	}
	return data
}

func claimHeaders(t *testing.T, token string, claim *runtimecontract.OverlayClaim) http.Header {
	t.Helper()
	h := http.Header{}
	if token != "" {
		h.Set(runtimecontract.RegistryTokenHeader, token)
	}
	if claim != nil {
		encoded, err := runtimecontract.EncodeOverlayClaim(*claim)
		if err != nil {
			t.Fatal(err)
		}
		h.Set(runtimecontract.OverlayClaimHeader, encoded)
	}
	return h
}

func envApp(message string) string {
	return `import os
from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers()
        self.wfile.write("|".join(["` + message + `", os.environ.get("HOLON_SESSION", ""), os.environ.get("OTEL_SERVICE_NAME", ""), os.environ.get("OTEL_RESOURCE_ATTRIBUTES", "")]).encode())
HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), H).serve_forever()
`
}

func TestStandbyBoot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*testing.T)
	}{
		{"neither overlay file nor registry", func(t *testing.T) { setupStandby(t, "") }},
		{"both overlay file and registry", func(t *testing.T) {
			rec := repository(t, map[string][]byte{})("session")
			setup(t, rec)
			t.Setenv(runtimecontract.OverlayRegistryEnv, rec.Registry)
		}},
		{"invalid registry origin", func(t *testing.T) { setupStandby(t, "http://registry.example:5000/v2") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := Run(ctx); err == nil || ctx.Err() != nil {
				t.Fatalf("Run = %v, want boot error", err)
			}
		})
	}

	var hits atomic.Int32
	rec := behind(t, repository(t, map[string][]byte{})("session"), func(w http.ResponseWriter, r *http.Request, reg http.Handler) {
		hits.Add(1)
		reg.ServeHTTP(w, r)
	})
	r := startSupervisor(t, setupStandby(t, rec.Registry))
	resp, err := http.Get("http://" + r.address)
	if err != nil || resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" || hits.Load() != 0 {
		t.Fatalf("idle standby = %+v, %v, hits=%d", resp, err, hits.Load())
	}
	_ = resp.Body.Close()
}

func TestStandbyClaimAndLatch(t *testing.T) {
	held := map[string][]byte{}
	var pullToken atomic.Value
	pullToken.Store("pull-1")
	rec := behind(t, repository(t, held)("session-a"), func(w http.ResponseWriter, r *http.Request, reg http.Handler) {
		if r.Header.Get("Authorization") == "Bearer "+pullToken.Load().(string) {
			r = r.Clone(r.Context())
			r.Header.Set("Authorization", "Bearer pull")
		}
		reg.ServeHTTP(w, r)
	})
	rec.Token = "pull-1"

	var rogueHits atomic.Int32
	rogue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { rogueHits.Add(1); w.WriteHeader(http.StatusOK) }))
	t.Cleanup(rogue.Close)

	r := startSupervisor(t, setupStandby(t, rec.Registry))
	first := save(held, overlay(source("one", envApp("first"), false)))
	body := reload(first, false)
	const attrs = "service.namespace=holon-s-0123456789abcdef0123,holon.session=demo-a"
	claimA := runtimecontract.OverlayClaim{
		Overlay: rec,
		Env:     map[string]string{runtimecontract.SessionEnv: "demo-a", protocol.OTELServiceNameEnv: "alpha", protocol.OTELResourceAttributesEnv: attrs},
	}
	rogueClaim := claimA
	rogueClaim.Overlay.Registry = rogue.URL
	validH := claimHeaders(t, "push", &claimA)
	rawA := validH.Get(runtimecontract.OverlayClaimHeader)

	for _, tc := range []struct {
		headers http.Header
		want    int
	}{
		{claimHeaders(t, "", &claimA), http.StatusUnauthorized},
		{claimHeaders(t, "push", nil), http.StatusConflict},
		{http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {"***"}}, http.StatusBadRequest},
		{http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {rawA, rawA}}, http.StatusBadRequest},
		{claimHeaders(t, "push", &rogueClaim), http.StatusForbidden},
		{claimHeaders(t, "wrong", &claimA), http.StatusBadGateway},
	} {
		r.sendHeaders(runtimecontract.ReloadPath, body, tc.headers, tc.want)
	}
	if rogueHits.Load() != 0 {
		t.Fatalf("rogue registry hits = %d, want 0", rogueHits.Load())
	}

	r.sendHeaders(runtimecontract.ReloadPath, body, validH, http.StatusOK)
	r.gets(http.MethodGet, "/", "first|demo-a|alpha|"+attrs)
	if src, _, _ := recordedFor(held, "session-a"); src != first {
		t.Fatalf("recorded = %q, want %q", src, first)
	}

	r.sendHeaders(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", envApp("second"), false))), false), claimHeaders(t, "push", nil), http.StatusOK)
	r.poll("second|demo-a|alpha|" + attrs)

	renewed := claimA
	renewed.Overlay.Token = "pull-2"
	pullToken.Store("pull-2")
	r.sendHeaders(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", envApp("third"), false))), false), claimHeaders(t, "push", &renewed), http.StatusOK)
	r.poll("third|demo-a|alpha|" + attrs)

	r.sendHeaders(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", "raise SystemExit(1)", false))), false), claimHeaders(t, "push", nil), http.StatusInternalServerError)
	r.poll("third|demo-a|alpha|" + attrs)

	for _, mutate := range []func(*runtimecontract.OverlayClaim){
		func(c *runtimecontract.OverlayClaim) { c.Overlay.Tag = "session-b" },
		func(c *runtimecontract.OverlayClaim) { c.Env = map[string]string{runtimecontract.SessionEnv: "demo-b"} },
	} {
		conflict := claimA
		conflict.Env = maps.Clone(claimA.Env)
		mutate(&conflict)
		r.sendHeaders(runtimecontract.ReloadPath, body, claimHeaders(t, "push", &conflict), http.StatusConflict)
	}
	r.poll("third|demo-a|alpha|" + attrs)
}

func TestStandbyConcurrentClaim(t *testing.T) {
	held := map[string][]byte{}
	srcA, srcB := save(held, overlay(source("one", envApp("from-a"), false))), save(held, overlay(source("one", envApp("from-b"), false)))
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
	r := startSupervisor(t, setupStandby(t, rec.Registry))
	claimA := runtimecontract.OverlayClaim{Overlay: rec, Env: map[string]string{runtimecontract.SessionEnv: "demo-a"}}
	recB := rec
	recB.Tag = "session-b"
	claimB := runtimecontract.OverlayClaim{Overlay: recB, Env: map[string]string{runtimecontract.SessionEnv: "demo-b"}}

	resA, resB := make(chan int, 1), make(chan int, 1)
	go func() {
		st, _, _ := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(srcA, false), claimHeaders(t, "push", &claimA))
		resA <- st
	}()
	<-entered
	go func() {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{WroteRequest: func(httptrace.WroteRequestInfo) { close(sentB) }})
		st, _, _ := r.doHeaders(ctx, http.MethodPost, runtimecontract.ReloadPath, reload(srcB, false), claimHeaders(t, "push", &claimB))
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
	t.Run("first request is build", func(t *testing.T) {
		held := map[string][]byte{}
		rec := repository(t, held)("session-build")
		r := startSupervisor(t, setupStandby(t, rec.Registry))
		built := save(held, overlay(source("one", envApp("built"), false)))
		claim := runtimecontract.OverlayClaim{Overlay: rec, Env: map[string]string{runtimecontract.SessionEnv: "demo-build"}}
		data := r.sendHeaders(runtimecontract.BuildPath, build(built, runtimecontract.Build{Run: []string{"sh", "-c", "printf %s \"$HOLON_SESSION\""}}), claimHeaders(t, "push", &claim), http.StatusOK)
		var reply runtimecontract.BuildReply
		if err := json.Unmarshal([]byte(data), &reply); err != nil || reply.Ran == nil || reply.Ran.Stdout != "demo-build" {
			t.Fatalf("build reply = %+v (%v)", reply, err)
		}
		other := claim
		other.Overlay.Tag = "other"
		r.sendHeaders(runtimecontract.BuildPath, build(built, runtimecontract.Build{}), claimHeaders(t, "push", &other), http.StatusConflict)
	})

	t.Run("file-backed pod rejects conflicting claim", func(t *testing.T) {
		t.Setenv(runtimecontract.SessionEnv, "demo-file")
		held := map[string][]byte{}
		rec := repository(t, held)("session-file")
		r := run(t, rec)
		src := save(held, overlay(source("one", app("file-app"), false)))
		matching := runtimecontract.OverlayClaim{Overlay: rec, Env: map[string]string{runtimecontract.SessionEnv: "demo-file"}}
		r.sendHeaders(runtimecontract.ReloadPath, reload(src, false), claimHeaders(t, "push", &matching), http.StatusOK)
		conflicting := matching
		conflicting.Env = map[string]string{runtimecontract.SessionEnv: "demo-other"}
		r.sendHeaders(runtimecontract.ReloadPath, reload(src, false), claimHeaders(t, "push", &conflicting), http.StatusConflict)
		r.serves("file-app")
	})
}
