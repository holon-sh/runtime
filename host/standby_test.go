package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
	address, err := loopbackAddress()
	_, port, _ := net.SplitHostPort(address)
	seed, bin, root := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "source")
	err = errors.Join(err,
		os.Mkdir(filepath.Join(seed, ".toolchain"), 0o755),
		os.WriteFile(filepath.Join(seed, ".toolchain", "default"), []byte("#!/bin/sh\nexec \"$@\"\n"), 0o755),
	)
	for name, script := range tools {
		err = errors.Join(err, os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700))
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("HOLON_SOURCE_SEED", seed)
	t.Setenv("PORT", port)
	t.Setenv(reloadDirEnv, root)
	t.Setenv(runtimecontract.OverlayFileEnv, "")
	t.Setenv(runtimecontract.OverlayRegistryEnv, registryURL)
	return &running{t: t, address: address, root: root, seed: seed}
}

func runStandby(t *testing.T, registryURL string) *running {
	t.Helper()
	r := setupStandby(t, registryURL)
	ctx, stop := context.WithCancel(t.Context())
	r.stop, r.exited = stop, make(chan struct{})
	go func() {
		r.err = Run(ctx)
		close(r.exited)
	}()
	t.Cleanup(func() { stop(); <-r.exited })
	if dial(t.Context(), "tcp", r.address, r.exited) != nil {
		t.Fatalf("runtime exited: %v", r.err)
	}
	return r
}

func (r *running) doHeaders(ctx context.Context, method, path string, body []byte, headers http.Header) (int, string, error) {
	request, _ := http.NewRequestWithContext(ctx, method, "http://"+r.address+path, bytes.NewReader(body))
	request.Host = "app.example"
	request.Header.Set("X-Forwarded-Host", "session.example")
	for k, vals := range headers {
		request.Header[k] = append([]string(nil), vals...)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	return response.StatusCode, string(data), err
}

func mustEncodeClaim(t *testing.T, claim runtimecontract.OverlayClaim) string {
	t.Helper()
	encoded, err := runtimecontract.EncodeOverlayClaim(claim)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func envApp(message string) string {
	return `import json, os
from http.server import BaseHTTPRequestHandler, HTTPServer

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({
            "msg": "` + message + `",
            "session": os.environ.get("HOLON_SESSION", ""),
            "service": os.environ.get("OTEL_SERVICE_NAME", ""),
            "attrs": os.environ.get("OTEL_RESOURCE_ATTRIBUTES", ""),
        }).encode())

HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), Handler).serve_forever()
`
}

func TestStandbyBoot(t *testing.T) {
	for name, configure := range map[string]func(*testing.T){
		"neither overlay file nor registry": func(t *testing.T) {
			setupStandby(t, "")
		},
		"both overlay file and registry": func(t *testing.T) {
			rec := repository(t, map[string][]byte{})("session")
			setup(t, rec)
			t.Setenv(runtimecontract.OverlayRegistryEnv, rec.Registry)
		},
		"invalid registry origin": func(t *testing.T) {
			setupStandby(t, "http://registry.example:5000/v2")
		},
	} {
		t.Run(name, func(t *testing.T) {
			configure(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := Run(ctx); err == nil || ctx.Err() != nil {
				t.Fatalf("Run = %v, want boot error", err)
			}
		})
	}

	var hits atomic.Int32
	held := map[string][]byte{}
	rec := behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		hits.Add(1)
		registry.ServeHTTP(w, r)
	})
	r := runStandby(t, rec.Registry)
	response, err := http.Get("http://" + r.address)
	if err != nil || response.StatusCode != http.StatusServiceUnavailable || response.Header.Get("Retry-After") != "1" {
		t.Fatalf("idle standby response = %+v, %v", response, err)
	}
	_ = response.Body.Close()
	if got := hits.Load(); got != 0 {
		t.Fatalf("standby boot hit registry %d times, want 0", got)
	}
}

func TestStandbyClaimAndLatch(t *testing.T) {
	held := map[string][]byte{}
	var pullToken atomic.Value
	pullToken.Store("pull-1")
	rec := behind(t, repository(t, held)("session-a"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if r.Header.Get("Authorization") == "Bearer "+pullToken.Load().(string) {
			r = r.Clone(r.Context())
			r.Header.Set("Authorization", "Bearer pull")
		}
		registry.ServeHTTP(w, r)
	})
	rec.Token = "pull-1"

	var rogueHits atomic.Int32
	rogue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		rogueHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(rogue.Close)

	r := runStandby(t, rec.Registry)
	first := save(held, overlay(source("one", envApp("first"), false)))
	body := reload(first, false)

	claimA := runtimecontract.OverlayClaim{
		Overlay: rec,
		Env: map[string]string{
			runtimecontract.SessionEnv:         "demo-a",
			protocol.OTELServiceNameEnv:        "alpha",
			protocol.OTELResourceAttributesEnv: "service.namespace=holon-s-0123456789abcdef0123,holon.session=demo-a",
		},
	}
	encodedA := mustEncodeClaim(t, claimA)

	rogueClaim := claimA
	rogueClaim.Overlay.Registry = rogue.URL
	encodedRogue := mustEncodeClaim(t, rogueClaim)

	for _, tc := range []struct {
		name    string
		headers http.Header
		want    int
	}{
		{"missing registry token", http.Header{runtimecontract.OverlayClaimHeader: {encodedA}}, http.StatusUnauthorized},
		{"missing claim header", http.Header{runtimecontract.RegistryTokenHeader: {"push"}}, http.StatusConflict},
		{"malformed claim header", http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {"***"}}, http.StatusBadRequest},
		{"duplicate claim header", http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {encodedA, encodedA}}, http.StatusBadRequest},
		{"rogue registry origin", http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {encodedRogue}}, http.StatusForbidden},
		{"unauthorized registry token", http.Header{runtimecontract.RegistryTokenHeader: {"wrong"}, runtimecontract.OverlayClaimHeader: {encodedA}}, http.StatusBadGateway},
	} {
		status, reply, err := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, body, tc.headers)
		if err != nil || status != tc.want {
			t.Fatalf("%s: got %d %q (%v), want %d", tc.name, status, reply, err, tc.want)
		}
	}
	if rogueHits.Load() != 0 {
		t.Fatalf("rogue registry received %d requests, want 0", rogueHits.Load())
	}

	status, reply, err := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, body, http.Header{
		runtimecontract.RegistryTokenHeader: {"push"},
		runtimecontract.OverlayClaimHeader:  {encodedA},
	})
	if err != nil || status != http.StatusOK {
		t.Fatalf("first valid claim reload: %d %q (%v)", status, reply, err)
	}
	_, got, err := r.doHeaders(t.Context(), http.MethodGet, "/", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var observed map[string]string
	if err := json.Unmarshal([]byte(got), &observed); err != nil {
		t.Fatalf("unmarshal app response %q: %v", got, err)
	}
	if observed["msg"] != "first" ||
		observed["session"] != "demo-a" ||
		observed["service"] != "alpha" ||
		observed["attrs"] != claimA.Env[protocol.OTELResourceAttributesEnv] {
		t.Fatalf("observed env = %+v", observed)
	}
	if src, _, _ := recordedFor(held, "session-a"); src != first {
		t.Fatalf("recorded overlay = %q, want %q", src, first)
	}

	second := save(held, overlay(source("one", envApp("second"), false)))
	status, reply, err = r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(second, false), http.Header{
		runtimecontract.RegistryTokenHeader: {"push"},
	})
	if err != nil || status != http.StatusOK {
		t.Fatalf("headerless reload after latch: %d %q (%v)", status, reply, err)
	}
	r.poll(`"msg": "second"`)

	renewed := claimA
	renewed.Overlay.Token = "pull-2"
	encodedRenewed := mustEncodeClaim(t, renewed)
	pullToken.Store("pull-2")
	third := save(held, overlay(source("one", envApp("third"), false)))
	status, reply, err = r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(third, false), http.Header{
		runtimecontract.RegistryTokenHeader: {"push"},
		runtimecontract.OverlayClaimHeader:  {encodedRenewed},
	})
	if err != nil || status != http.StatusOK {
		t.Fatalf("renewed pull token reload: %d %q (%v)", status, reply, err)
	}
	r.poll(`"msg": "third"`)

	broken := save(held, overlay(source("one", "raise SystemExit(1)", false)))
	status, _, err = r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(broken, false), http.Header{
		runtimecontract.RegistryTokenHeader: {"push"},
	})
	if err != nil || status != http.StatusInternalServerError {
		t.Fatalf("broken reload = %d (%v), want 500", status, err)
	}
	r.poll(`"msg": "third"`)

	for name, mutate := range map[string]func(*runtimecontract.OverlayClaim){
		"different tag": func(c *runtimecontract.OverlayClaim) { c.Overlay.Tag = "session-b" },
		"different env": func(c *runtimecontract.OverlayClaim) { c.Env = map[string]string{runtimecontract.SessionEnv: "demo-b"} },
	} {
		conflict := claimA
		conflict.Env = map[string]string{runtimecontract.SessionEnv: "demo-a", protocol.OTELServiceNameEnv: "alpha", protocol.OTELResourceAttributesEnv: claimA.Env[protocol.OTELResourceAttributesEnv]}
		mutate(&conflict)
		status, reply, err := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(first, false), http.Header{
			runtimecontract.RegistryTokenHeader: {"push"},
			runtimecontract.OverlayClaimHeader:  {mustEncodeClaim(t, conflict)},
		})
		if err != nil || status != http.StatusConflict {
			t.Fatalf("%s: got %d %q (%v), want 409", name, status, reply, err)
		}
	}
	r.poll(`"msg": "third"`)
}

func TestStandbyConcurrentClaim(t *testing.T) {
	held := map[string][]byte{}
	gate := make(chan struct{})
	var firstFetch sync.Once
	entered := make(chan struct{})
	rec := behind(t, repository(t, held)("session-a"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if strings.Contains(r.URL.Path, "/blobs/sha256:") {
			firstFetch.Do(func() {
				close(entered)
				<-gate
			})
		}
		registry.ServeHTTP(w, r)
	})
	r := runStandby(t, rec.Registry)

	srcA := save(held, overlay(source("one", envApp("from-a"), false)))
	srcB := save(held, overlay(source("one", envApp("from-b"), false)))
	claimA := runtimecontract.OverlayClaim{Overlay: rec, Env: map[string]string{runtimecontract.SessionEnv: "demo-a"}}
	recB := rec
	recB.Tag = "session-b"
	claimB := runtimecontract.OverlayClaim{Overlay: recB, Env: map[string]string{runtimecontract.SessionEnv: "demo-b"}}

	resA := make(chan int, 1)
	resB := make(chan int, 1)
	go func() {
		st, _, _ := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(srcA, false), http.Header{
			runtimecontract.RegistryTokenHeader: {"push"},
			runtimecontract.OverlayClaimHeader:  {mustEncodeClaim(t, claimA)},
		})
		resA <- st
	}()
	<-entered
	go func() {
		st, _, _ := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(srcB, false), http.Header{
			runtimecontract.RegistryTokenHeader: {"push"},
			runtimecontract.OverlayClaimHeader:  {mustEncodeClaim(t, claimB)},
		})
		resB <- st
	}()
	time.Sleep(50 * time.Millisecond)
	close(gate)

	if stA, stB := <-resA, <-resB; stA != http.StatusOK || stB != http.StatusConflict {
		t.Fatalf("concurrent claims: A=%d B=%d, want 200 and 409", stA, stB)
	}
	r.poll(`"session": "demo-a"`)
}

func TestStandbyBuildAndFileBackedConflict(t *testing.T) {
	t.Run("first request is build", func(t *testing.T) {
		held := map[string][]byte{}
		rec := repository(t, held)("session-build")
		r := runStandby(t, rec.Registry)
		built := save(held, overlay(source("one", envApp("built"), false)))
		claim := runtimecontract.OverlayClaim{Overlay: rec, Env: map[string]string{runtimecontract.SessionEnv: "demo-build"}}
		status, data, err := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.BuildPath,
			build(built, runtimecontract.Build{Run: []string{"sh", "-c", "printf %s \"$HOLON_SESSION\""}}),
			http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {mustEncodeClaim(t, claim)}})
		if err != nil || status != http.StatusOK {
			t.Fatalf("build claim = %d %q (%v)", status, data, err)
		}
		var reply runtimecontract.BuildReply
		if err := json.Unmarshal([]byte(data), &reply); err != nil || reply.Ran == nil || reply.Ran.Stdout != "demo-build" {
			t.Fatalf("build reply = %+v (%v)", reply, err)
		}
		other := claim
		other.Overlay.Tag = "other"
		status, _, err = r.doHeaders(t.Context(), http.MethodPost, runtimecontract.BuildPath, build(built, runtimecontract.Build{}),
			http.Header{runtimecontract.RegistryTokenHeader: {"push"}, runtimecontract.OverlayClaimHeader: {mustEncodeClaim(t, other)}})
		if err != nil || status != http.StatusConflict {
			t.Fatalf("conflicting build after latch = %d (%v), want 409", status, err)
		}
	})

	t.Run("file-backed pod rejects conflicting claim", func(t *testing.T) {
		t.Setenv(runtimecontract.SessionEnv, "demo-file")
		held := map[string][]byte{}
		rec := repository(t, held)("session-file")
		r := run(t, rec)
		src := save(held, overlay(source("one", app("file-app"), false)))

		matching := runtimecontract.OverlayClaim{Overlay: rec, Env: map[string]string{runtimecontract.SessionEnv: "demo-file"}}
		status, reply, err := r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(src, false), http.Header{
			runtimecontract.RegistryTokenHeader: {"push"},
			runtimecontract.OverlayClaimHeader:  {mustEncodeClaim(t, matching)},
		})
		if err != nil || status != http.StatusOK {
			t.Fatalf("matching claim on file-backed pod = %d %q (%v)", status, reply, err)
		}

		conflicting := matching
		conflicting.Env = map[string]string{runtimecontract.SessionEnv: "demo-other"}
		status, reply, err = r.doHeaders(t.Context(), http.MethodPost, runtimecontract.ReloadPath, reload(src, false), http.Header{
			runtimecontract.RegistryTokenHeader: {"push"},
			runtimecontract.OverlayClaimHeader:  {mustEncodeClaim(t, conflicting)},
		})
		if err != nil || status != http.StatusConflict {
			t.Fatalf("conflicting claim on file-backed pod = %d %q (%v), want 409", status, reply, err)
		}
		r.serves("file-app")
	})
}
