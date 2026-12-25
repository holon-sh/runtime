package host

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// app is a fake application whose reply names its source and what it was asked. It records its pid and the last body
// posted to it, makes a file of its own, as an install would, and prints that it serves.
func app(message string) string {
	return `import json, os
from http.server import BaseHTTPRequestHandler, HTTPServer

open("pid", "w").write(str(os.getpid()))
open("made", "w").write("")
print("serving", flush=True)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(["` + message + `", self.headers["Host"], self.headers["X-Forwarded-Host"], self.command, self.path]).encode())

    def do_POST(self):
        open("posted", "wb").write(self.rfile.read(int(self.headers["Content-Length"] or 0)))
        self.do_GET()

HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), Handler).serve_forever()
`
}

// pageServer is a fake page server. It records its pid, writes the view when it starts, appends what it is told of
// changes to the file changes, refusing one of a file called refused, and serves its base path, the files below it that
// are not called missing, and an echo. It answers the view, refuses it, or makes the file polled and waits for the view
// to go, and then makes the file left.
const pageServer = `import json, os, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import ThreadingMixIn, UnixStreamServer

open("page.pid", "w").write(str(os.getpid()))
os.makedirs("dist/mcp", exist_ok=True)
open("dist/mcp/index.html", "w").write("view")

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def reply(self, status, body=b""):
        self.send_response(status)
        if status != 204:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

class Page(Handler):
    def do_GET(self):
        if self.headers["Upgrade"]:
            self.send_response(101)
            self.send_header("Connection", "Upgrade")
            self.send_header("Upgrade", self.headers["Upgrade"])
            self.end_headers()
            self.wfile.write(self.path.encode() + b" echoes " + self.rfile.readline())
            self.close_connection = True
        elif self.path.startswith(os.environ["HOLON_PAGE_BASE"]) and "missing" not in self.path:
            own = "%s:%d" % self.server.server_address
            self.reply(200, ("page " + self.path + (" at its own host" if self.headers["Host"] == own else "")).encode())
        else:
            self.reply(404, b"no such file")

    do_HEAD = do_GET

class Control(Handler):
    def do_GET(self):
        if self.path == "/view?wait":
            open("polled", "w").write("")
            self.connection.recv(1)
            open("left", "w").write("")
        self.reply(409 if self.path == "/view?refuse" else 200, ('{"asked": "<%s>"}' % self.path).encode())

    def do_POST(self):
        told = self.rfile.read(int(self.headers["Content-Length"]))
        with open("changes", "ab") as changes:
            changes.write(self.path.encode() + b" " + told + b"\n")
        self.reply(500 if b"refused" in told else 204)

class ControlServer(ThreadingMixIn, UnixStreamServer):
    daemon_threads = True

control = ControlServer(os.environ["HOLON_PAGE_SOCKET"], Control)
threading.Thread(target=control.serve_forever, daemon=True).start()
ThreadingHTTPServer((os.environ["HOST"], int(os.environ["PORT"])), Page).serve_forever()
`

func source(install runtimecontract.Install, prepare [][]string, main string) map[string]string {
	return planned(runtimecontract.Plan{Install: install, Prepare: prepare}, main)
}

// planned is the source of an app that main starts, with what else plan says.
func planned(plan runtimecontract.Plan, main string) map[string]string {
	plan.Start = []string{"python3", "-c", "import subprocess; raise SystemExit(subprocess.run(['python3', 'main.py']).returncode)"}
	data, _ := json.Marshal(plan)
	return map[string]string{runtimecontract.PlanFile: string(data), "main.py": main}
}

func overlay(files map[string]string) []byte {
	return pack(slices.Sorted(maps.Keys(files)), files)
}

func pack(names []string, files map[string]string) []byte {
	var compressed bytes.Buffer
	encoder, _ := zstd.NewWriter(&compressed)
	archive := tar.NewWriter(encoder)
	for _, name := range names {
		_ = archive.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(files[name]))})
		_, _ = archive.Write([]byte(files[name]))
	}
	_, _ = archive.Close(), encoder.Close()
	return compressed.Bytes()
}

// synced is the overlay of a sync that writes files.
func synced(change runtimecontract.Sync, files map[string]string) []byte {
	data, _ := json.Marshal(change)
	entries := map[string]string{runtimecontract.SyncFile: string(data)}
	maps.Copy(entries, files)
	return pack(slices.Concat([]string{runtimecontract.SyncFile}, slices.Sorted(maps.Keys(files))), entries)
}

// repository serves what held has of holon/app, adds to it what is pushed, and returns the record of one of its tags.
func repository(t *testing.T, held map[string][]byte) func(tag string) runtimecontract.OverlayRecord {
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name, token := strings.TrimPrefix(path.Clean(r.URL.Path), "/v2/holon/app/"), "Bearer push"
		if r.Method == http.MethodGet {
			token = "Bearer pull"
		}
		if r.URL.Query().Get("_state") == "started" {
			name = "blobs/" + r.URL.Query().Get("digest")
		}
		data, _ := io.ReadAll(r.Body)
		stored, found := held[name]
		manifest := r.Header.Get("Content-Type") == ocispec.MediaTypeImageManifest
		switch {
		case r.Header.Get("Authorization") != token:
			w.WriteHeader(http.StatusUnauthorized)
		case r.Method == http.MethodPost && name == "blobs/uploads":
			w.Header().Set("Location", "/upload?_state=started")
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodPut && path.Base(name) == digest.FromBytes(data).String() &&
			(manifest && path.Dir(name) == "manifests" || !manifest && !found):
			held[name] = data
			w.WriteHeader(http.StatusCreated)
		case found:
			w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
			w.Header().Set("Content-Length", strconv.Itoa(len(stored)))
			_, _ = w.Write(stored)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(registry.Close)
	return func(tag string) runtimecontract.OverlayRecord {
		return runtimecontract.OverlayRecord{Registry: registry.URL, Repository: "holon/app", Tag: tag, Token: "pull"}
	}
}

type running struct {
	t       *testing.T
	address string
	root    string
}

// run starts the supervisor from record and returns once it listens.
func run(t *testing.T, record runtimecontract.OverlayRecord) *running {
	t.Helper()
	r := setup(t, record)
	var err error
	exited := make(chan struct{})
	go func() {
		err = Run(t.Context())
		close(exited)
	}()
	t.Cleanup(func() { <-exited })
	if dial(t.Context(), "tcp", r.address, exited) != nil {
		t.Fatalf("runtime exited: %v", err)
	}
	return r
}

func setup(t *testing.T, record runtimecontract.OverlayRecord) *running {
	t.Helper()
	address, err := loopbackAddress()
	_, port, _ := net.SplitHostPort(address)
	seed, bin, root, file := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "source"), filepath.Join(t.TempDir(), "overlay")
	data, _ := json.Marshal(record)
	if err := errors.Join(err,
		os.Mkdir(filepath.Join(seed, ".toolchain"), 0o755),
		os.WriteFile(filepath.Join(seed, ".toolchain", "default"), []byte("#!/bin/sh\nexec \"$@\"\n"), 0o755),
		os.WriteFile(filepath.Join(bin, "fnm"), []byte("#!/bin/sh\nln -sf default .toolchain/current\n"), 0o700),
		os.WriteFile(file, data, 0o600),
	); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("HOLON_SOURCE_SEED", seed)
	t.Setenv("PORT", port)
	t.Setenv(reloadDirEnv, root)
	t.Setenv(runtimecontract.OverlayFileEnv, file)
	return &running{t: t, address: address, root: root}
}

func (r *running) send(method, path string, body []byte) (int, string) {
	r.t.Helper()
	request, _ := http.NewRequest(method, "http://"+r.address+path, bytes.NewReader(body))
	request.Host = "app.example"
	request.Header.Set("X-Forwarded-Host", "session.example")
	request.Header.Set(runtimecontract.BuildTokenHeader, "push")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		r.t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	data, _ := io.ReadAll(response.Body)
	return response.StatusCode, string(data)
}

// post sends body to path and returns the reply, whose status and output must be as given, with an error unless it is
// 200.
func (r *running) post(path string, body []byte, status int, output string) runtimecontract.BuildReply {
	r.t.Helper()
	var reply runtimecontract.BuildReply
	got, data := r.send(http.MethodPost, path, body)
	if err := json.Unmarshal([]byte(data), &reply); err != nil || got != status || reply.Output != output || (reply.Error == "") != (status == http.StatusOK) {
		r.t.Fatalf("%s: %d %s, want %d %q", path, got, data, status, output)
	}
	return reply
}

func (r *running) pid() int { return r.recorded("pid") }

func (r *running) recorded(name string) int {
	pid, _ := os.ReadFile(filepath.Join(r.root, name))
	id, _ := strconv.Atoi(string(pid))
	return id
}

func (r *running) write(name, contents string) {
	r.t.Helper()
	if err := os.WriteFile(filepath.Join(r.root, name), []byte(contents), 0o600); err != nil {
		r.t.Fatal(err)
	}
}

// waitFor returns once the source directory has a file called name.
func (r *running) waitFor(name string) {
	r.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		if _, err := os.Stat(filepath.Join(r.root, name)); err == nil {
			return
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("%s never appeared", name)
		}
	}
}

// holds fails the test unless the source directory has exactly those of files whose contents are not empty.
func (r *running) holds(files map[string]string) {
	r.t.Helper()
	for name, want := range files {
		if data, err := os.ReadFile(filepath.Join(r.root, name)); string(data) != want || (err == nil) != (want != "") {
			r.t.Fatalf("%s holds %q (%v), want %q", name, data, err, want)
		}
	}
}

// answers fails the test unless the app that serves is the one named message.
func (r *running) answers(message string) {
	r.t.Helper()
	if status, body := r.send(http.MethodGet, "/", nil); status != http.StatusOK || !strings.HasPrefix(body, `["`+message+`"`) {
		r.t.Fatalf("the app answers %d %s, want %q", status, body, message)
	}
}

func TestReload(t *testing.T) {
	log, _ := os.Create(filepath.Join(t.TempDir(), "log"))
	stdout, stderr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = log, log
	t.Cleanup(func() {
		os.Stdout, os.Stderr = stdout, stderr
		_ = log.Close()
	})
	r := run(t, repository(t, nil)("session"))
	prepare := [][]string{{"echo", "prepared"}}
	install := runtimecontract.Install{Inputs: "sha256:one", Commands: [][]string{{".toolchain/current", "echo", "installing"}, {"echo", "installed"}}}
	first := source(install, prepare, app("first"))
	first["old/"], first["old/module.py"] = "", ""
	r.post(runtimecontract.ReloadPath, overlay(first), http.StatusOK, "installing\ninstalled\nprepared\n")
	if status, body := r.send(http.MethodGet, "/", nil); status != http.StatusOK || body != `["first", "app.example", "session.example", "GET", "/"]` {
		t.Fatalf("first source: %d %s", status, body)
	}
	replaced := r.pid()
	r.post(runtimecontract.ReloadPath, overlay(first), http.StatusOK, "")
	second := overlay(source(install, prepare, app("second")))
	r.post(runtimecontract.ReloadPath, second, http.StatusOK, "prepared\n")
	if _, err := os.Stat(filepath.Join(r.root, "old")); err == nil {
		t.Fatal("what only an earlier overlay wrote is still there")
	}
	exited := r.pid()
	if leader, err := syscall.Getpgid(exited); err != nil || syscall.Kill(leader, syscall.SIGKILL) != nil {
		t.Fatal("the second app does not run")
	}
	for status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable; status, _ = r.send(http.MethodGet, "/", nil) {
	}
	r.post(runtimecontract.ReloadPath, second, http.StatusOK, "prepared\n")
	if syscall.Kill(replaced, 0) == nil || syscall.Kill(exited, 0) == nil {
		t.Fatal("an earlier app still runs")
	}

	failing := runtimecontract.Install{Inputs: install.Inputs, Commands: [][]string{
		{"python3", "-c", `import sys; print("a" * 4999, flush=True); print("no such package", file=sys.stderr); raise SystemExit(3)`}, {"echo", "after"},
	}}
	for range 2 {
		r.post(runtimecontract.ReloadPath, overlay(source(failing, nil, app("uninstalled"))), http.StatusInternalServerError, "no such package\n")
	}
	r.post(runtimecontract.ReloadPath, overlay(source(install, nil, app("third"))), http.StatusOK, "installing\ninstalled\n")
	renewed := runtimecontract.Install{Inputs: "sha256:two", Commands: install.Commands}
	r.post(runtimecontract.ReloadPath, overlay(source(renewed, nil, app("renewed"))), http.StatusOK, "installing\ninstalled\n")
	r.post(runtimecontract.ReloadPath, overlay(source(renewed, nil, "raise SystemExit(4)")), http.StatusInternalServerError, "")
	if status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable {
		t.Fatalf("after a failing reload: %d", status)
	}
	if _, err := os.Stat(filepath.Join(r.root, "made")); err != nil {
		t.Fatal("what the app made is gone")
	}
	if logged, _ := os.ReadFile(log.Name()); !strings.Contains(string(logged), "serving") || strings.Contains(string(logged), "installed") {
		t.Fatalf("log %q", logged)
	}
	r.post(runtimecontract.ReloadPath, overlay(map[string]string{"../escaped": ""}), http.StatusBadRequest, "")
}

// hold is a command that touches the file held and then waits until the test makes the file release.
var hold = []string{"sh", "-c", "touch held; until test -e release; do sleep 0.01; done; rm held release"}

func TestRequestsWaitForWhatIsReplaced(t *testing.T) {
	held := [][]string{hold}
	page := &runtimecontract.Page{Serve: []string{"python3", "page.py"}, Mount: "/chat/"}
	for name, tc := range map[string]struct {
		replacement runtimecontract.Plan
		want        string
	}{
		"the app":         {runtimecontract.Plan{Prepare: held}, `["second"`},
		"the page server": {runtimecontract.Plan{Install: runtimecontract.Install{Commands: held}, Page: page}, "page /chat/"},
	} {
		t.Run(name, func(t *testing.T) {
			r := run(t, repository(t, nil)("session"))
			first := planned(runtimecontract.Plan{Page: tc.replacement.Page}, app("first"))
			second := planned(tc.replacement, app("second"))
			first["page.py"], second["page.py"] = pageServer, pageServer
			r.post(runtimecontract.ReloadPath, overlay(first), http.StatusOK, "")
			type answer struct {
				status int
				body   string
			}
			reloaded, answers := make(chan answer, 1), make(chan answer, 1)
			go func() {
				status, body := r.send(http.MethodPost, runtimecontract.ReloadPath, overlay(second))
				reloaded <- answer{status, body}
			}()
			r.waitFor("held")
			go func() {
				status, body := r.send(http.MethodGet, "/", nil)
				answers <- answer{status, body}
			}()
			select {
			case early := <-answers:
				t.Fatalf("a request during the reload: %+v", early)
			case <-time.After(200 * time.Millisecond):
			}
			r.write("release", "")
			if late := <-answers; late.status != http.StatusOK || !strings.HasPrefix(late.body, tc.want) {
				t.Fatalf("a request that waited for the reload: %+v", late)
			}
			if reply := <-reloaded; reply.status != http.StatusOK {
				t.Fatalf("reload: %+v", reply)
			}
		})
	}
}

func TestPageServer(t *testing.T) {
	r := run(t, repository(t, nil)("session"))
	plan := runtimecontract.Plan{
		Prepare: [][]string{{"cat", "dist/mcp/index.html"}},
		Page:    &runtimecontract.Page{Serve: []string{"python3", "page.py"}, Mount: "/chat/", Paths: []string{"ui", "vite.config.ts"}},
	}
	files := planned(plan, app("first"))
	files["page.py"], files["ui/old.ts"] = pageServer, "old"
	reloaded := overlay(files)
	r.post(runtimecontract.ReloadPath, reloaded, http.StatusOK, "view")
	held := digest.FromBytes(reloaded).String()
	sync := func(source string, removed []string, files map[string]string, output string) {
		t.Helper()
		r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{Base: held, Source: source, Removed: removed}, files), http.StatusOK, output)
		held = source
	}
	// gets fails the test unless a request is answered with body.
	gets := func(method, path, body string) {
		t.Helper()
		if status, got := r.send(method, path, nil); status != http.StatusOK || got != body {
			t.Fatalf("%s %s: %d %q, want %q", method, path, status, got, body)
		}
	}
	gets(http.MethodGet, "/", "page /chat/ at its own host")
	gets(http.MethodGet, "/ui/main.ts?import&t=1", "page /chat/ui/main.ts?import&t=1 at its own host")
	gets(http.MethodGet, "/a%2Fb", "page /chat/a%2Fb at its own host")
	gets(http.MethodHead, "/", "")
	for _, request := range [][2]string{{http.MethodGet, "/missing?q"}, {http.MethodGet, "/mcp"}, {http.MethodGet, "/mcp/chat"}, {http.MethodPost, "/"}} {
		gets(request[0], request[1], `["first", "app.example", "session.example", "`+request[0]+`", "`+request[1]+`"]`)
	}

	connection, err := net.Dial("tcp", r.address)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()
	_, _ = io.WriteString(connection, "GET /hmr HTTP/1.1\r\nHost: app.example\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
	stream := bufio.NewReader(connection)
	if response, err := http.ReadResponse(stream, nil); err != nil || response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade: %+v %v", response, err)
	}
	_, _ = io.WriteString(connection, "ping\n")
	if line, _ := stream.ReadString('\n'); line != "/chat/hmr echoes ping\n" {
		t.Fatalf("over the upgraded connection: %q", line)
	}

	app1, page1 := r.pid(), r.recorded("page.pid")
	sync("page", []string{"ui/old.ts"}, map[string]string{"ui/main.ts": "main", "vite.config.ts": "config"}, "")
	if r.pid() != app1 {
		t.Fatal("a sync of only the page restarted the app")
	}
	sync("server", nil, map[string]string{"main.py": app("second"), "ui.py": ""}, "view")
	r.holds(map[string]string{"changes": `/changed {"changed":["ui/main.ts","vite.config.ts"],"removed":["ui/old.ts"]}
/changed {"changed":["main.py","ui.py"],"removed":[]}
`})
	app2 := r.pid()
	if app2 == app1 || r.recorded("page.pid") != page1 {
		t.Fatalf("a sync of the server: app %d then %d, page server %d then %d", app1, app2, page1, r.recorded("page.pid"))
	}

	sync("refused", nil, map[string]string{"ui/refused.ts": ""}, "")
	page2 := r.recorded("page.pid")
	if page2 == page1 || r.pid() != app2 {
		t.Fatalf("a sync that the page server refused: page server %d then %d, app %d then %d", page1, page2, app2, r.pid())
	}
	if err := syscall.Kill(page2, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable; status, _ = r.send(http.MethodGet, "/", nil) {
	}
	gets(http.MethodPost, "/mcp", `["second", "app.example", "session.example", "POST", "/mcp"]`)
	sync("refused", nil, nil, "")
	gets(http.MethodGet, "/", "page /chat/ at its own host")
	page3 := r.recorded("page.pid")
	if page3 == page2 || r.pid() != app2 {
		t.Fatalf("a sync after the page server exited: page server %d then %d, app %d then %d", page2, page3, app2, r.pid())
	}

	change := func(source, output string) {
		t.Helper()
		sync(source, nil, map[string]string{runtimecontract.PlanFile: planned(plan, "")[runtimecontract.PlanFile]}, output)
	}
	plan.Install.Commands = [][]string{{"echo", "installed"}}
	change("installed", "installed\nview")
	page4 := r.recorded("page.pid")
	if page4 == page3 || r.pid() == app2 {
		t.Fatalf("a sync of the install: page server %d then %d, app %d then %d", page3, page4, app2, r.pid())
	}
	plan.Page.Mount = "/other/"
	change("mounted", "view")
	gets(http.MethodGet, "/", "page /other/ at its own host")
	plan.Page = nil
	change("built", "view")
	gets(http.MethodGet, "/", `["second", "app.example", "session.example", "GET", "/"]`)
}

func TestViewReads(t *testing.T) {
	r := run(t, repository(t, nil)("session"))
	page := &runtimecontract.Page{Serve: []string{"python3", "page.py"}, Mount: "/chat/", Paths: []string{"ui"}}
	files := planned(runtimecontract.Plan{Page: page}, app("first"))
	files["page.py"] = pageServer
	reloaded := overlay(files)
	r.post(runtimecontract.ReloadPath, reloaded, http.StatusOK, "")
	call := func(ctx context.Context, method, body string) (string, error) {
		request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+r.address+"/mcp", strings.NewReader(body))
		request.Header.Set("Mcp-Method", method)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return "", err
		}
		defer func() { _ = response.Body.Close() }()
		data, err := io.ReadAll(response.Body)
		return response.Status + " " + response.Header.Get("Content-Type") + " " + string(data), err
	}
	read := func(uri string) string {
		return `{"jsonrpc": "2.0",  "id": 9007199254740993, "method": "resources/read", "params": {"_meta": {"a": 1}, "uri": "` + uri + `"}}`
	}
	for uri, want := range map[string]string{
		"ui://page?x=1&y": `{"jsonrpc":"2.0","id":9007199254740993,"result":{"resultType":"complete","ttlMs":0,"cacheScope":"private",` +
			`"contents":[{"uri":"ui://page?x=1&y","mimeType":"application/json","text":"{\"asked\": \"</view?x=1&y>\"}"}]}}`,
		"ui://page?refuse": `{"jsonrpc":"2.0","id":9007199254740993,"error":{"code":-32603,` +
			`"message":"the page server answered 409 Conflict: {\"asked\": \"</view?refuse>\"}"}}`,
	} {
		if got, err := call(t.Context(), "resources/read", read(uri)); err != nil || got != "200 OK application/json "+want {
			t.Errorf("read of %s: %s (%v)", uri, got, err)
		}
	}
	for body, method := range map[string]string{
		read("ui://page"):       "resources/read",
		read("ui://pages?x=1"):  "resources/read",
		read("chat://?x=1"):     "resources/read",
		"ui://page?x=1":         "resources/read",
		read("ui://page?x=1"):   "tools/call",
		read("ui://page?x=1\n"): "resources/read",
		`{"jsonrpc": "2.0", "id": 1, "method": "resources/read", "params": {"_meta": {"a": "` + strings.Repeat("a", viewReadBytes) +
			`"}, "uri": "ui://page?x=1"}}`: "resources/read",
	} {
		_ = os.Remove(filepath.Join(r.root, "posted"))
		got, err := call(t.Context(), method, body)
		if err != nil || !strings.Contains(got, `"first"`) {
			t.Errorf("%s of %s: %s (%v)", method, body, got, err)
		}
		r.holds(map[string]string{"posted": body})
	}

	ctx, cancel := context.WithCancel(t.Context())
	polled := make(chan error, 1)
	go func() {
		_, err := call(ctx, "resources/read", read("ui://page?wait"))
		polled <- err
	}()
	r.waitFor("polled")
	r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{Base: digest.FromBytes(reloaded).String(), Source: "second"},
		map[string]string{"ui/main.ts": "main"}), http.StatusOK, "")
	select {
	case err := <-polled:
		t.Fatalf("a read that waits for a change ended by itself: %v", err)
	default:
	}
	cancel()
	if err := <-polled; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	r.waitFor("left")

	if err := syscall.Kill(r.recorded("page.pid"), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable; status, _ = r.send(http.MethodGet, "/", nil) {
	}
	if got, err := call(t.Context(), "resources/read", read("ui://page?x=1")); err != nil || !strings.Contains(got, `"first"`) {
		t.Fatalf("read with no page server: %s (%v)", got, err)
	}
}

func TestPageServerThatDoesNotStart(t *testing.T) {
	r := run(t, repository(t, nil)("session"))
	page := &runtimecontract.Page{Serve: []string{"sh", "page.sh"}, Mount: "/", Paths: []string{"page.sh"}}
	files := planned(runtimecontract.Plan{Prepare: [][]string{{"echo", "prepared"}}, Page: page}, app("first"))
	files["page.sh"] = "echo no configuration; exit 3"
	reloaded := overlay(files)
	r.post(runtimecontract.ReloadPath, reloaded, http.StatusInternalServerError, "prepared\nno configuration\n")
	if status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable {
		t.Fatalf("the page with no server: %d", status)
	}
	if status, body := r.send(http.MethodPost, "/mcp", nil); status != http.StatusOK {
		t.Fatalf("the app beside a page server that did not start: %d %s", status, body)
	}
	started := r.pid()
	r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{Base: digest.FromBytes(reloaded).String(), Source: "fixed"},
		map[string]string{"page.sh": "exec python3 - <<'END'\n" + pageServer + "END\n"}), http.StatusOK, "")
	if status, body := r.send(http.MethodGet, "/", nil); status != http.StatusOK || !strings.HasPrefix(body, "page /") || r.pid() != started {
		t.Fatalf("the page with a server again: %d %s, with the app's process %d then %d", status, body, started, r.pid())
	}
}

func TestSync(t *testing.T) {
	r := run(t, repository(t, nil)("session"))
	r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{}, nil), http.StatusOK, "")
	r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{Source: "second"}, nil), http.StatusConflict, "")
	if status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable {
		t.Fatalf("with no source: %d", status)
	}

	install := runtimecontract.Install{Inputs: "sha256:one", Commands: [][]string{{"echo", "installed"}}}
	prepare := [][]string{{"echo", "prepared"}}
	files := source(install, prepare, app("first"))
	files["old/"], files["old/module.py"], files["kept.py"] = "", "old", "kept"
	reloaded := overlay(files)
	base := digest.FromBytes(reloaded).String()
	r.post(runtimecontract.ReloadPath, reloaded, http.StatusOK, "installed\nprepared\n")
	first := r.pid()
	for _, refused := range []runtimecontract.Sync{{}, {Base: "other", Source: "second", Removed: []string{"kept.py"}}} {
		r.post(runtimecontract.SyncPath, synced(refused, map[string]string{"main.py": app("refused")}), http.StatusConflict, "")
	}
	r.post(runtimecontract.SyncPath, overlay(map[string]string{"main.py": app("refused")}), http.StatusBadRequest, "")
	r.holds(map[string]string{"main.py": files["main.py"], "kept.py": "kept"})

	second := synced(runtimecontract.Sync{Base: base, Source: "second", Removed: []string{"old/module.py", "never.py"}},
		map[string]string{"main.py": app("second"), "new/module.py": "new"})
	r.post(runtimecontract.SyncPath, second, http.StatusOK, "prepared\n")
	r.answers("second")
	r.holds(map[string]string{"old/module.py": "", "kept.py": "kept", "new/module.py": "new", runtimecontract.SyncFile: ""})
	replaced := r.pid()
	r.post(runtimecontract.SyncPath, second, http.StatusOK, "")
	if first == replaced || r.pid() != replaced {
		t.Fatalf("the app's process: %d, then %d, then %d after the same sync", first, replaced, r.pid())
	}

	broken := map[string]string{"main.py": "raise SystemExit(4)"}
	for range 2 {
		r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{Base: "second", Source: "broken"}, broken), http.StatusInternalServerError, "prepared\n")
	}
	renewed := source(runtimecontract.Install{Inputs: "sha256:two", Commands: install.Commands}, prepare, app("renewed"))
	r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{Base: "broken", Source: "renewed"}, renewed), http.StatusOK, "installed\nprepared\n")
	r.answers("renewed")

	r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{Base: "renewed", Source: "impossible"},
		map[string]string{"extra.py": "extra", "main.py/below": "a file"}), http.StatusBadRequest, "")
	for _, held := range []string{"renewed", "impossible"} {
		r.post(runtimecontract.SyncPath, synced(runtimecontract.Sync{Base: held, Source: "next"}, nil), http.StatusConflict, "")
	}
	r.post(runtimecontract.ReloadPath, reloaded, http.StatusOK, "installed\nprepared\n")
	r.answers("first")
	r.holds(map[string]string{"old/module.py": "old", "new/module.py": "", "extra.py": ""})
}

func TestSyncReplacesAFileInOneStep(t *testing.T) {
	r := run(t, repository(t, nil)("session"))
	files := source(runtimecontract.Install{}, nil, app("first"))
	files["module.py"] = "old"
	reloaded := overlay(files)
	r.post(runtimecontract.ReloadPath, reloaded, http.StatusOK, "")

	body, sent := io.Pipe()
	replied := make(chan int, 1)
	go func() {
		status := 0
		if response, err := http.Post("http://"+r.address+runtimecontract.SyncPath, runtimecontract.OverlayMediaType, body); err == nil {
			_, status = response.Body.Close(), response.StatusCode
		}
		replied <- status
	}()
	encoder, _ := zstd.NewWriter(sent)
	archive := tar.NewWriter(encoder)
	change, _ := json.Marshal(runtimecontract.Sync{Base: digest.FromBytes(reloaded).String(), Source: "second"})
	renewed := strings.Repeat("new", 1<<20)
	_ = archive.WriteHeader(&tar.Header{Name: runtimecontract.SyncFile, Mode: 0o644, Size: int64(len(change))})
	_, _ = archive.Write(change)
	_ = archive.WriteHeader(&tar.Header{Name: "module.py", Mode: 0o644, Size: int64(len(renewed))})
	_, _ = io.WriteString(archive, renewed[:len(renewed)/2])
	_ = encoder.Flush()
	time.Sleep(200 * time.Millisecond)
	r.holds(map[string]string{"module.py": "old"})
	_, _ = io.WriteString(archive, renewed[len(renewed)/2:])
	if err := errors.Join(archive.Close(), encoder.Close(), sent.Close()); err != nil {
		t.Fatal(err)
	}
	if status := <-replied; status != http.StatusOK {
		t.Fatalf("sync: %d", status)
	}
	r.holds(map[string]string{"module.py": renewed})
}

func TestBootStartsTheRecordedOverlay(t *testing.T) {
	held := map[string][]byte{}
	record := repository(t, held)
	tag := func(session, reference string, blob []byte) {
		held["manifests/"+session] = []byte(`{"layers":[{"mediaType":"` + runtimecontract.OverlayMediaType + `","digest":"` + reference + `","size":` + strconv.Itoa(len(blob)) + `}]}`)
		held["blobs/"+reference] = blob
	}
	recorded := overlay(source(runtimecontract.Install{}, [][]string{{"echo", "prepared"}}, app("recorded")))
	tag("recorded", digest.FromBytes(recorded).String(), recorded)
	tag("tampered", "sha256:"+strings.Repeat("0", 64), recorded)
	tag("malformed", "sha256:../../other", recorded)

	t.Run("its session's tag, which a reload of the same overlay leaves running", func(t *testing.T) {
		r := run(t, record("recorded"))
		r.post(runtimecontract.ReloadPath, recorded, http.StatusOK, "")
		r.answers("recorded")
		change := runtimecontract.Sync{Base: digest.FromBytes(recorded).String(), Source: "changed"}
		r.post(runtimecontract.SyncPath, synced(change, map[string]string{"main.py": app("changed")}), http.StatusOK, "prepared\n")
		r.answers("changed")
	})
	for _, session := range []string{"tampered", "malformed"} {
		t.Run(session, func(t *testing.T) {
			setup(t, record(session))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := Run(ctx); err == nil || ctx.Err() != nil {
				t.Fatalf("Run = %v", err)
			}
		})
	}
}

func TestBuild(t *testing.T) {
	held := map[string][]byte{}
	base := digest.FromString("base")
	t.Setenv(runtimecontract.BaseImageEnv, "registry.example/holon/development@"+base.String())
	r := run(t, repository(t, held)("session"))
	install := runtimecontract.Install{Inputs: "sha256:one", Commands: [][]string{{"echo", "installing"}}}
	frozen := func(build runtimecontract.Build, commands ...[]string) []byte {
		files := source(runtimecontract.Install{Inputs: "sha256:build", Commands: commands}, nil, app("built"))
		data, _ := json.Marshal(build)
		files[runtimecontract.BuildFile] = string(data)
		return overlay(files)
	}
	freeze := runtimecontract.Build{Freeze: &runtimecontract.Freeze{Dependencies: []string{"lib"}}}
	tools := []string{".toolchain/current", "python3", "-c", `import os
assert os.environ["SOURCE_DATE_EPOCH"] == "0"
os.mkdir("lib")
open("lib/tool", "w").write("tool")
os.chmod("lib/tool", 0o755)
os.symlink("lib/tool", "tool")`}

	developed := overlay(source(install, nil, app("developed")))
	r.post(runtimecontract.ReloadPath, developed, http.StatusOK, "installing\n")
	r.post(runtimecontract.BuildPath, developed[:len(developed)/2], http.StatusBadRequest, "")
	if status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusOK {
		t.Fatalf("after a build of a source cut short: %d", status)
	}
	first := r.post(runtimecontract.BuildPath, frozen(freeze, tools), http.StatusOK, "")
	prefix := strings.TrimPrefix(r.root, "/")
	var manifest ocispec.Manifest
	var config ocispec.Image
	_ = json.Unmarshal(held["manifests/"+first.Image], &manifest)
	if json.Unmarshal(held["blobs/"+manifest.Config.Digest.String()], &config) != nil || manifest.Config.MediaType != ocispec.MediaTypeImageConfig || config.Architecture != runtime.GOARCH ||
		config.OS != runtime.GOOS || config.Config.WorkingDir != r.root || !maps.Equal(manifest.Annotations, map[string]string{ocispec.AnnotationBaseImageDigest: base.String()}) {
		t.Fatalf("image %+v %+v", manifest, config)
	}
	decoder, _ := zstd.NewReader(nil)
	defer decoder.Close()
	var layers [][]string
	for i, layer := range manifest.Layers {
		blob := held["blobs/"+layer.Digest.String()]
		uncompressed, _ := decoder.DecodeAll(blob, nil)
		if layer.MediaType != ocispec.MediaTypeImageLayerZstd || layer.Size != int64(len(blob)) || config.RootFS.DiffIDs[i] != digest.FromBytes(uncompressed) {
			t.Fatalf("layer %d %+v", i, layer)
		}
		var names []string
		archive := tar.NewReader(bytes.NewReader(uncompressed))
		for header, err := archive.Next(); err != io.EOF; header, err = archive.Next() {
			name := strings.TrimPrefix(header.Name, prefix)
			if err != nil || header.Uid != 10001 || header.Gid != 10001 || header.ModTime.Unix() != 0 ||
				name == "/lib/tool" && header.Mode != 0o755 || name == "/tool" && header.Linkname != "lib/tool" {
				t.Fatalf("header %+v: %v", header, err)
			}
			names = append(names, name)
		}
		layers = append(layers, slices.Sorted(slices.Values(names)))
	}
	if len(layers) != 2 || !slices.Equal(layers[0], []string{"/.toolchain/", "/.toolchain/current", "/.toolchain/default", "/.wh..wh..opq", "/lib/", "/lib/tool"}) || !slices.Equal(layers[1], []string{"/", "/main.py", "/tool"}) {
		t.Fatalf("layer entries %q", layers)
	}
	check := []string{"python3", "-c", `import sys; print("a" * 9999); print("finding", file=sys.stderr); raise SystemExit(2)`}
	ran := runtimecontract.Ran{ExitCode: 2, Stdout: strings.Repeat("a", 9999) + "\n", Stderr: "finding\n"}
	again := r.post(runtimecontract.BuildPath, frozen(runtimecontract.Build{Freeze: freeze.Freeze, Run: check}, tools), http.StatusOK, "")
	if again.Image != first.Image || again.Ran == nil || *again.Ran != ran {
		t.Fatalf("second build of one source, with a failing run: %+v", again)
	}
	if status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable {
		t.Fatalf("after a build: %d", status)
	}

	failing := []string{"python3", "-c", `print("no such package"); raise SystemExit(3)`}
	r.post(runtimecontract.BuildPath, frozen(freeze, failing), http.StatusInternalServerError, "no such package\n")
	r.post(runtimecontract.ReloadPath, developed, http.StatusOK, "installing\n")
	alone := r.post(runtimecontract.BuildPath, frozen(runtimecontract.Build{Run: check}), http.StatusOK, "")
	if alone.Image != "" || alone.Ran == nil || *alone.Ran != ran {
		t.Fatalf("run without a freeze: %+v", alone)
	}
}
