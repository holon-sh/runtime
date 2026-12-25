package host

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/memory"
)

// app is a fake application whose reply names its source and what it was asked. It records its pid and the last body
// posted to it, makes a file of its own, and prints that it serves.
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

// pageServer is a fake development server of a page. It records its pid, writes the view when it starts, appends what
// it is told of changes to the file changes, refusing those of a file called refused, and serves its base path, the
// files below it that are not called missing, and an echo. It answers the view, refuses it, exits, or makes the file
// polled and waits for the view to go, and then makes the file left.
const pageServer = `import os, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import ThreadingMixIn, UnixStreamServer

open("page.pid", "w").write(str(os.getpid()))
os.makedirs("dist/mcp", exist_ok=True)
open("dist/mcp/index.html", "w").write("view\n")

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
        if self.path == "/view?exit":
            os._exit(1)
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

// tools stand in for the development image's toolchains. Each prints how it was called and leaves what the real one
// leaves: uv a virtual environment whose python starts the server from a process of its own, npm its modules, of which
// page.py is the page's development server, a mark in the lockfile and the page, and go the server. That prints the
// view too, which a server may embed. An install first runs a uv.lock that is a script, and the page's build ends with
// the script page, if there is one.
var tools = map[string]string{
	"fnm": "#!/bin/sh\nln -sfn default .toolchain/current\n",
	"uv": `#!/bin/sh
echo "uv $*"
case "$*" in *--locked*) epoch=0;; *) epoch=unset;; esac
test "${SOURCE_DATE_EPOCH-unset}" = "$epoch" || exit 4
case $(head -n 1 uv.lock) in '#!'*) sh uv.lock || exit;; esac
mkdir -p .venv/bin lib && cp uv.lock .venv/installed && stat -c %Y pyproject.toml > .venv/stamped && printf tool > lib/tool && chmod 755 lib/tool && ln -sfn lib/tool tool
cat > .venv/bin/python <<'EOF'
#!/bin/sh
test "$1" = -m || exec python3 "$@"
shift 2
exec python3 -c "import subprocess, sys; raise SystemExit(subprocess.run(['python3', *sys.argv[1:]]).returncode)" "$@"
EOF
chmod 755 .venv/bin/python
`,
	"npm": `#!/bin/sh
echo "npm $*"
case $1 in
install) mkdir -p node_modules; cp schema.json node_modules/ 2>/dev/null; ! test -f package-lock.json || echo installed >> package-lock.json
	! test -f page.py || { mkdir -p node_modules/.bin && { echo '#!/usr/bin/env python3'; cat page.py; } > node_modules/.bin/holon-ui-dev && chmod 755 node_modules/.bin/holon-ui-dev; };;
run) mkdir -p dist && echo page > dist/index.html; ! test -f page || sh page;;
esac
`,
	"go": `#!/bin/sh
echo "go $1"
cat dist/mcp/index.html 2>/dev/null
mkdir -p .holon && { echo '#!/usr/bin/env python3'; cat server.go; } > .holon/server && chmod 755 .holon/server
`,
}

// These locks are of installs that go wrong, or that leave something behind.
const (
	unknown = `#!/bin/sh
python3 -c 'import sys; print("a" * 4999, flush=True); print("no such package", file=sys.stderr)'
exit 3
`
	slow    = "#!/bin/sh\necho half > half-installed\nsleep 600\n"
	special = "#!/bin/sh\nmkdir -p lib && mkfifo lib/pipe && python3 -c 'import socket; socket.socket(socket.AF_UNIX).bind(\"lib/socket\")'\n"
)

// source is a Python project locked to lock that serves main, with a page to build if page.
func source(lock, main string, page bool) map[string]string {
	files := map[string]string{"pyproject.toml": "", "uv.lock": lock, "server.py": main}
	if page {
		files["package.json"], files["package-lock.json"] = `{"scripts":{"build":"vite build"}}`, `{"packages":{"":{}}}`
	}
	return files
}

// paged is a Go project that serves main, with a page that server, if there is one, serves while it is developed.
func paged(server, main string) map[string]string {
	files := map[string]string{
		"go.mod": "module app\n", "server.go": main, "package.json": `{"scripts":{"build":"vite build"}}`, "package-lock.json": "{}",
		"vite.config.ts": `import { holon } from "holon-ui/vite";`,
	}
	if server != "" {
		files["page.py"] = server
	}
	return files
}

// overlay packs files, of which one whose content starts with "-> " is a link to what follows, one that starts with
// "#!" is executable, and one whose name ends in a slash is a directory.
func overlay(files map[string]string) []byte {
	return pack(files, slices.Sorted(maps.Keys(files)))
}

// pack packs files as overlay does, in the order of names.
func pack(files map[string]string, names []string) []byte {
	var compressed bytes.Buffer
	encoder, _ := zstd.NewWriter(&compressed)
	archive := tar.NewWriter(encoder)
	for _, name := range names {
		if target, link := strings.CutPrefix(files[name], "-> "); link {
			_ = archive.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeSymlink, Linkname: target})
			continue
		}
		mode := int64(0o644)
		if strings.HasPrefix(files[name], "#!") {
			mode = 0o755
		}
		_ = archive.WriteHeader(&tar.Header{Name: name, Mode: mode, Size: int64(len(files[name]))})
		_, _ = archive.Write([]byte(files[name]))
	}
	_, _ = archive.Close(), encoder.Close()
	return compressed.Bytes()
}

// repository serves what held has of holon/app and, under development/, of the development image. It adds to
// holon/app what is pushed or mounted there, and returns the record of one of its tags.
func repository(t *testing.T, held map[string][]byte) func(tag string) runtimecontract.OverlayRecord {
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		holding.Lock()
		defer holding.Unlock()
		name := strings.TrimPrefix(strings.TrimPrefix(path.Clean(r.URL.Path), "/v2/"), "holon/app/")
		query, token := r.URL.Query(), r.Header.Get("Authorization")
		reads := r.Method == http.MethodGet || r.Method == http.MethodHead
		if query.Get("_state") == "started" {
			name = "blobs/" + query.Get("digest")
		}
		data, _ := io.ReadAll(r.Body)
		stored, found := held[name]
		manifest := r.Header.Get("Content-Type") == ocispec.MediaTypeImageManifest
		mounted, mountable := held[query.Get("from")+"/blobs/"+query.Get("mount")]
		switch {
		case token != "Bearer push" && (token != "Bearer pull" || !reads):
			w.WriteHeader(http.StatusUnauthorized)
		case r.Method == http.MethodPost && name == "blobs/uploads" && mountable:
			held["blobs/"+query.Get("mount")] = mounted
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPost && name == "blobs/uploads":
			w.Header().Set("Location", "/upload?_state=started")
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodPut && manifest && slices.ContainsFunc(named(data), func(blob string) bool { return held["blobs/"+blob] == nil }):
			http.Error(w, "the manifest names a blob this repository lacks", http.StatusBadRequest)
		case r.Method == http.MethodPut && manifest && path.Dir(name) == "manifests":
			held[name], held["manifests/"+digest.FromBytes(data).String()] = data, data
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPut && path.Base(name) == digest.FromBytes(data).String() && !found:
			held[name] = data
			w.WriteHeader(http.StatusCreated)
		case found && reads:
			var document ocispec.Index
			w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
			if json.Unmarshal(stored, &document) == nil && document.Manifests != nil {
				w.Header().Set("Content-Type", ocispec.MediaTypeImageIndex)
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(stored)))
			w.Header().Set("Docker-Content-Digest", digest.FromBytes(stored).String())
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

// named returns the digests of the blobs that an image's manifest names.
func named(document []byte) []string {
	var manifest ocispec.Manifest
	_ = json.Unmarshal(document, &manifest)
	blobs := []string{manifest.Config.Digest.String()}
	for _, layer := range manifest.Layers {
		blobs = append(blobs, layer.Digest.String())
	}
	return blobs
}

// behind returns record with its registry behind handle, which hands to the registry what it does not answer itself.
func behind(t *testing.T, record runtimecontract.OverlayRecord, handle func(w http.ResponseWriter, r *http.Request, registry http.Handler)) runtimecontract.OverlayRecord {
	target, _ := url.Parse(record.Registry)
	registry := httputil.NewSingleHostReverseProxy(target)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handle(w, r, registry) }))
	t.Cleanup(proxy.Close)
	record.Registry = proxy.URL
	return record
}

// holding guards what a registry holds: the pod reads it on its own after a request that left no app running.
var holding sync.Mutex

// save puts overlay among held's blobs and returns the digest that names it.
func save(held map[string][]byte, overlay []byte) string {
	holding.Lock()
	defer holding.Unlock()
	held["blobs/"+digest.FromBytes(overlay).String()] = overlay
	return digest.FromBytes(overlay).String()
}

// reload asks a pod to run the overlay named source, with its page if page.
func reload(source string, page bool) []byte {
	request, _ := json.Marshal(runtimecontract.Reload{Source: source, Page: page})
	return request
}

// over asks a pod to run the overlay named source, which lies over the one named base.
func over(source, base string) []byte {
	request, _ := json.Marshal(runtimecontract.Reload{Source: source, Base: base})
	return request
}

// mounted asks a pod to run the overlay named source and serve its page at mount while it is developed.
func mounted(source, mount string) []byte {
	request, _ := json.Marshal(runtimecontract.Reload{Source: source, Page: true, Mount: mount})
	return request
}

// build asks a pod to build the overlay named source as asked.
func build(source string, asked runtimecontract.Build) []byte {
	asked.Source = source
	request, _ := json.Marshal(asked)
	return request
}

// tagged makes reference, the name of blob, the overlay recorded for session.
func tagged(held map[string][]byte, session, reference string, blob []byte) {
	holding.Lock()
	defer holding.Unlock()
	held["manifests/"+session] = []byte(`{"layers":[{"mediaType":"` + runtimecontract.OverlayMediaType + `","digest":"` + reference + `","size":` + strconv.Itoa(len(blob)) + `}]}`)
	held["blobs/"+reference] = blob
}

// recordedFor returns the overlay that held has recorded for session, and whether with its page.
func recordedFor(held map[string][]byte, session string) (string, bool) {
	holding.Lock()
	defer holding.Unlock()
	var manifest ocispec.Manifest
	if json.Unmarshal(held["manifests/"+session], &manifest) != nil || len(manifest.Layers) != 1 {
		return "", false
	}
	return manifest.Layers[0].Digest.String(), manifest.Annotations[runtimecontract.PageAnnotation] == "true"
}

// runtimeImage puts into held the image a build freezes onto, of one layer, and returns that layer.
func runtimeImage(t *testing.T, held map[string][]byte) ocispec.Descriptor {
	put := func(kind string, document any) ocispec.Descriptor {
		data, _ := json.Marshal(document)
		held["development/"+kind+"/"+digest.FromBytes(data).String()] = data
		return ocispec.Descriptor{Digest: digest.FromBytes(data), Size: int64(len(data))}
	}
	lowest := put("blobs", "the runtime image's layer")
	lowest.MediaType = ocispec.MediaTypeImageLayerGzip
	config := put("blobs", ocispec.Image{
		Platform: ocispec.Platform{Architecture: runtime.GOARCH, OS: runtime.GOOS},
		Config:   ocispec.ImageConfig{Env: []string{"HOME=/tmp", "PATH=/bin"}, Entrypoint: []string{"tini", "-g", "--"}, WorkingDir: "/app"},
		RootFS:   ocispec.RootFS{Type: "layers", DiffIDs: []digest.Digest{digest.FromString("lowest")}},
		History:  []ocispec.History{{CreatedBy: "ENV", EmptyLayer: true}, {CreatedBy: "COPY"}},
	})
	config.MediaType = ocispec.MediaTypeImageConfig
	child := put("manifests", ocispec.Manifest{MediaType: ocispec.MediaTypeImageManifest, Config: config, Layers: []ocispec.Descriptor{lowest}})
	child.MediaType, child.Platform = ocispec.MediaTypeImageManifest, &ocispec.Platform{Architecture: runtime.GOARCH, OS: runtime.GOOS}
	other := child
	other.Platform = &ocispec.Platform{Architecture: "other", OS: runtime.GOOS}
	base := put("manifests", ocispec.Index{MediaType: ocispec.MediaTypeImageIndex, Manifests: []ocispec.Descriptor{other, child}})
	t.Setenv(runtimecontract.BaseImageEnv, "registry.example/holon/development@"+base.Digest.String())
	return lowest
}

// frozen reads from held the image a build answered with: its manifest and configuration, and the names in each of
// the layers the build added, with what kind of entry each is.
func frozen(t *testing.T, r *running, held map[string][]byte, reference string) (ocispec.Manifest, ocispec.Image, [][]string, map[string]byte) {
	t.Helper()
	holding.Lock()
	defer holding.Unlock()
	var manifest ocispec.Manifest
	var image ocispec.Image
	if json.Unmarshal(held["manifests/"+reference], &manifest) != nil || json.Unmarshal(held["blobs/"+manifest.Config.Digest.String()], &image) != nil || len(manifest.Layers) < 2 {
		t.Fatalf("image %s: %+v", reference, manifest)
	}
	decoder, _ := zstd.NewReader(nil)
	defer decoder.Close()
	prefix := strings.TrimPrefix(r.root, "/")
	var layers [][]string
	kinds := map[string]byte{}
	for i, layer := range manifest.Layers[len(manifest.Layers)-2:] {
		blob := held["blobs/"+layer.Digest.String()]
		uncompressed, _ := decoder.DecodeAll(blob, nil)
		if layer.MediaType != ocispec.MediaTypeImageLayerZstd || layer.Size != int64(len(blob)) || image.RootFS.DiffIDs[len(image.RootFS.DiffIDs)-2+i] != digest.FromBytes(uncompressed) {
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
			names, kinds[name] = append(names, name), header.Typeflag
		}
		layers = append(layers, slices.Sorted(slices.Values(names)))
	}
	return manifest, image, layers, kinds
}

type running struct {
	t       *testing.T
	address string
	root    string
	seed    string
	// stop ends the supervisor, and err is what it returned once exited is closed.
	stop   context.CancelFunc
	exited chan struct{}
	err    error
}

// run starts the supervisor from record and returns once it listens.
func run(t *testing.T, record runtimecontract.OverlayRecord) *running {
	t.Helper()
	r := setup(t, record)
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

// exits fails the test unless the supervisor returns by itself, or after stop, within limit.
func (r *running) exits(limit time.Duration) error {
	r.t.Helper()
	select {
	case <-r.exited:
		return r.err
	case <-time.After(limit):
		r.t.Fatalf("the supervisor still runs after %s", limit)
		return nil
	}
}

// within fails the test unless what do does takes less than limit.
func (r *running) within(limit time.Duration, do func()) {
	r.t.Helper()
	began := time.Now()
	if do(); time.Since(began) > limit {
		r.t.Fatalf("took %s, want less than %s", time.Since(began), limit)
	}
}

// wait returns once holds does, and fails the test if that takes too long.
func (r *running) wait(what string, holds func() bool) {
	r.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !holds(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			r.t.Fatalf("%s: not within 20 s", what)
		}
	}
}

// holds returns what is at name in the source directory: the content of a file, "-> " and the target of a link,
// "a directory", or "nothing".
func (r *running) holds(name string) string {
	return at(filepath.Join(r.root, name))
}

func at(path string) string {
	there, err := os.Lstat(path)
	switch {
	case err != nil:
		return "nothing"
	case there.IsDir():
		return "a directory"
	case there.Mode().Type() == os.ModeSymlink:
		target, _ := os.Readlink(path)
		return "-> " + target
	}
	content, _ := os.ReadFile(path)
	return string(content)
}

// staged returns the overlays that lie beside the source directory.
func (r *running) staged() []string {
	left, _ := filepath.Glob(filepath.Join(r.root+".staging", "*"))
	return left
}

func setup(t *testing.T, record runtimecontract.OverlayRecord) *running {
	t.Helper()
	address, err := loopbackAddress()
	_, port, _ := net.SplitHostPort(address)
	seed, bin, root, file := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "source"), filepath.Join(t.TempDir(), "overlay")
	data, _ := json.Marshal(record)
	err = errors.Join(err,
		os.Mkdir(filepath.Join(seed, ".toolchain"), 0o755),
		os.WriteFile(filepath.Join(seed, ".toolchain", "default"), []byte("#!/bin/sh\nexec \"$@\"\n"), 0o755),
		os.WriteFile(file, data, 0o600),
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
	t.Setenv(runtimecontract.OverlayFileEnv, file)
	terminationLog = filepath.Join(t.TempDir(), "termination-log")
	return &running{t: t, address: address, root: root, seed: seed}
}

func (r *running) send(method, path string, body []byte) (int, string) {
	r.t.Helper()
	status, reply, err := r.do(r.t.Context(), method, path, body)
	if err != nil {
		r.t.Fatal(err)
	}
	return status, reply
}

func (r *running) do(ctx context.Context, method, path string, body []byte) (int, string, error) {
	request, _ := http.NewRequestWithContext(ctx, method, "http://"+r.address+path, bytes.NewReader(body))
	request.Host = "app.example"
	request.Header.Set("X-Forwarded-Host", "session.example")
	request.Header.Set(runtimecontract.RegistryTokenHeader, "push")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	return response.StatusCode, string(data), err
}

// ask sends body to path until ctx ends, and returns the status and the reply, or how the request failed.
func (r *running) ask(ctx context.Context, path string, body []byte) string {
	status, reply, err := r.do(ctx, http.MethodPost, path, body)
	if err != nil {
		return err.Error()
	}
	return strconv.Itoa(status) + " " + reply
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

// serves fails the test unless the app answers as the one whose reply names message.
func (r *running) serves(message string) {
	r.t.Helper()
	r.gets(http.MethodGet, "/", `["`+message+`", "app.example", "session.example", "GET", "/"]`)
}

// gets fails the test unless a request is answered with body.
func (r *running) gets(method, path, body string) {
	r.t.Helper()
	if status, got := r.send(method, path, nil); status != http.StatusOK || got != body {
		r.t.Fatalf("%s %s: %d %q, want %q", method, path, status, got, body)
	}
}

func (r *running) pid() int { return r.process("pid") }

// process returns the pid that a process recorded in the file name.
func (r *running) process(name string) int {
	pid, _ := os.ReadFile(filepath.Join(r.root, name))
	id, _ := strconv.Atoi(string(pid))
	return id
}

// alive reports whether the process runs: one that has exited and that nothing has waited for does not.
func alive(pid int) bool {
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	_, state, _ := bytes.Cut(stat, []byte(") "))
	return err == nil && !bytes.HasPrefix(state, []byte("Z"))
}

func TestReload(t *testing.T) {
	log, _ := os.Create(filepath.Join(t.TempDir(), "log"))
	stdout, stderr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = log, log
	t.Cleanup(func() {
		os.Stdout, os.Stderr = stdout, stderr
		_ = log.Close()
	})
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	files := source("one", app("first"), true)
	files["old/module.py"] = ""
	first := save(held, overlay(files))
	r.post(runtimecontract.ReloadPath, reload(first, true), http.StatusOK, "uv sync\nnpm install\nnpm run build\n")
	r.serves("first")
	if source, page := recordedFor(held, "session"); source != first || !page {
		t.Fatalf("the pod recorded %s, page %v", source, page)
	}
	// The platform reads the save as the artifact that oras packs, and its time from there.
	recorded := held["manifests/session"]
	var manifest ocispec.Manifest
	_ = json.Unmarshal(recorded, &manifest)
	created := manifest.Annotations[ocispec.AnnotationCreated]
	if at, err := time.Parse(time.RFC3339, created); err != nil || time.Since(at).Abs() > time.Minute {
		t.Fatalf("the save was recorded at %q", created)
	}
	packed := memory.New()
	want, err := oras.PackManifest(t.Context(), packed, oras.PackManifestVersion1_1, runtimecontract.OverlayMediaType, oras.PackManifestOptions{
		Layers:              []ocispec.Descriptor{{MediaType: runtimecontract.OverlayMediaType, Digest: digest.Digest(first), Size: int64(len(held["blobs/"+first]))}},
		ManifestAnnotations: map[string]string{runtimecontract.PageAnnotation: "true", ocispec.AnnotationCreated: created},
	})
	if err != nil {
		t.Fatal(err)
	}
	if expected, err := content.FetchAll(t.Context(), packed, want); err != nil || !bytes.Equal(recorded, expected) {
		t.Fatalf("the pod recorded %s, want %s: %v", recorded, expected, err)
	}
	replaced := r.pid()
	r.post(runtimecontract.ReloadPath, reload(first, true), http.StatusOK, "")
	unchanged, _ := os.Stat(filepath.Join(r.root, "uv.lock"))
	second := save(held, overlay(source("one", app("second"), true)))
	r.post(runtimecontract.ReloadPath, reload(second, true), http.StatusOK, "npm run build\n")
	if _, err := os.Stat(filepath.Join(r.root, "old")); err == nil {
		t.Fatal("what only an earlier overlay brought is still there")
	}
	if after, err := os.Stat(filepath.Join(r.root, "uv.lock")); err != nil || !os.SameFile(unchanged, after) || !after.ModTime().Equal(unchanged.ModTime()) {
		t.Fatal("a file the save did not change was written again")
	}
	// The process that started the server exits with a status of its own once the server is gone.
	exited := r.pid()
	if syscall.Kill(exited, syscall.SIGKILL) != nil {
		t.Fatal("the second app does not run")
	}
	for status, _ := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable; status, _ = r.send(http.MethodGet, "/", nil) {
	}
	r.post(runtimecontract.ReloadPath, reload(second, true), http.StatusOK, "npm run build\n")
	if alive(replaced) || alive(exited) {
		t.Fatal("an earlier app still runs")
	}

	// An overlay that cannot be staged is refused, and the app it would have replaced goes on serving.
	cut := overlay(source("one", app("cut"), true))
	for name, refused := range map[string]struct {
		request []byte
		status  int
	}{
		"a path outside the directory":     {reload(save(held, overlay(map[string]string{"../escaped": ""})), false), http.StatusBadRequest},
		"an archive cut short":             {reload(save(held, cut[:len(cut)/2]), false), http.StatusBadRequest},
		"a project with no recipe":         {reload(save(held, overlay(map[string]string{"server.py": "", "pyproject.toml": ""})), false), http.StatusBadRequest},
		"a request this pod does not know": {[]byte(`{"source":"` + second + `","install":{"commands":[["uv","sync"]]}}`), http.StatusBadRequest},
		"an overlay the registry lacks":    {reload("sha256:"+strings.Repeat("0", 64), false), http.StatusNotFound},
		"no overlay":                       {reload("latest", false), http.StatusBadRequest},
		"a base the registry lacks":        {over(second, "sha256:"+strings.Repeat("0", 64)), http.StatusNotFound},
		"a base cut short":                 {over(second, save(held, cut[:len(cut)/2])), http.StatusBadRequest},
		"a base that is no overlay":        {over(second, "latest"), http.StatusBadRequest},
	} {
		r.post(runtimecontract.ReloadPath, refused.request, refused.status, "")
		if _, err := os.Stat(filepath.Join(filepath.Dir(r.root), "escaped")); err == nil {
			t.Fatalf("%s: wrote outside the source directory", name)
		}
		if left := r.staged(); len(left) != 0 {
			t.Fatalf("%s: left what it staged: %v", name, left)
		}
		r.serves("second")
	}

	// A save that fails leaves the pod on the overlay it recorded, and a later one goes on from the working directory.
	for range 2 {
		r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source(unknown, app("uninstalled"), false))), false), http.StatusInternalServerError, "no such package\n")
	}
	r.poll("second")
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("two", app("renewed"), false))), false), http.StatusOK, "uv sync\n")
	r.serves("renewed")
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("two", "raise SystemExit(4)", false))), false), http.StatusInternalServerError, "")
	r.poll("renewed")
	last := save(held, overlay(source("two", app("last"), false)))
	r.post(runtimecontract.ReloadPath, reload(last, false), http.StatusOK, "")
	r.serves("last")
	installed, _ := os.ReadFile(filepath.Join(r.root, ".venv", "installed"))
	if _, err := os.Stat(filepath.Join(r.root, "made")); err != nil || string(installed) != "two" {
		t.Fatalf("the working directory: installed %q, what the app made %v", installed, err)
	}
	if source, page := recordedFor(held, "session"); source != last || page {
		t.Fatalf("the pod recorded %s, page %v", source, page)
	}
	if logged, _ := os.ReadFile(log.Name()); !strings.Contains(string(logged), "serving") || strings.Contains(string(logged), "uv sync\n") {
		t.Fatalf("log %q", logged)
	}
}

func TestBootStartsTheRecordedOverlay(t *testing.T) {
	held := map[string][]byte{}
	record := repository(t, held)
	tag := func(session, reference string, blob []byte) { tagged(held, session, reference, blob) }
	recorded := overlay(source("one", app("recorded"), false))
	tag("recorded", digest.FromBytes(recorded).String(), recorded)
	unstartable := overlay(source("one", "raise SystemExit(4)", false))
	tag("unstartable", digest.FromBytes(unstartable).String(), unstartable)
	tag("tampered", "sha256:"+strings.Repeat("0", 64), recorded)
	tag("malformed", "sha256:../../other", recorded)
	tag("lost", "sha256:"+strings.Repeat("1", 64), nil)
	delete(held, "blobs/sha256:"+strings.Repeat("1", 64))
	// A save recorded before the plan left the overlay holds one, which is a file like any other now.
	older := source("one", app("older"), false)
	older[".holon/plan.json"] = `{"install":{"inputs":"sha256:0","commands":[["uv","sync"]]},"start":[".venv/bin/python","-m","holon.serve","server.py"]}`
	tag("older", digest.FromBytes(overlay(older)).String(), overlay(older))

	t.Run("its session's tag, which a reload of the same overlay leaves running", func(t *testing.T) {
		r := run(t, record("recorded"))
		r.poll("recorded")
		r.post(runtimecontract.ReloadPath, reload(save(held, recorded), false), http.StatusOK, "")
		r.serves("recorded")
	})
	for _, session := range []string{"unstartable", "lost"} {
		t.Run(session+" waits for the next reload", func(t *testing.T) {
			r := run(t, record(session))
			if status, reply := r.send(http.MethodPost, runtimecontract.ReloadPath, reload(save(held, recorded), false)); status != http.StatusOK {
				t.Fatalf("reload: %d %s", status, reply)
			}
			r.serves("recorded")
		})
	}
	three := `{"digest":"` + digest.FromBytes(recorded).String() + `"}`
	held["manifests/several"] = []byte(`{"layers":[` + three + "," + three + "," + three + `]}`)
	for _, session := range []string{"tampered", "malformed", "several"} {
		t.Run(session, func(t *testing.T) {
			setup(t, record(session))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := Run(ctx); err == nil || ctx.Err() != nil {
				t.Fatalf("Run = %v", err)
			}
		})
	}
	t.Run("a save recorded by an older CLI", func(t *testing.T) {
		run(t, record("older")).poll("older")
	})
	t.Run("over the base the pod before it recorded", func(t *testing.T) {
		files := source("one", app("base"), false)
		files["data"], files["gone"] = "the base's", ""
		base, saved := overlay(files), overlay(map[string]string{"server.py": app("over"), ".wh.gone": ""})
		asked := over(save(held, saved), save(held, base))
		t.Run("the pod that records", func(t *testing.T) {
			r := run(t, record("over"))
			r.post(runtimecontract.ReloadPath, asked, http.StatusOK, "uv sync\n")
			holding.Lock()
			defer holding.Unlock()
			var manifest ocispec.Manifest
			_ = json.Unmarshal(held["manifests/over"], &manifest)
			if want := []ocispec.Descriptor{
				{MediaType: runtimecontract.OverlayMediaType, Digest: digest.FromBytes(base), Size: int64(len(base))},
				{MediaType: runtimecontract.OverlayMediaType, Digest: digest.FromBytes(saved), Size: int64(len(saved))},
			}; !reflect.DeepEqual(manifest.Layers, want) {
				t.Fatalf("recorded %+v, want %+v", manifest.Layers, want)
			}
		})
		t.Run("the pod after it", func(t *testing.T) {
			r := run(t, record("over"))
			r.poll("over")
			if data, gone := r.holds("data"), r.holds("gone"); data != "the base's" || gone != "nothing" {
				t.Fatalf("booted with data %q and gone %q", data, gone)
			}
			r.post(runtimecontract.ReloadPath, asked, http.StatusOK, "")
		})
	})
	t.Run("with the page the pod before it recorded", func(t *testing.T) {
		paged := save(held, overlay(source("one", app("paged"), true)))
		t.Run("the pod that records", func(t *testing.T) {
			r := run(t, record("paged"))
			r.post(runtimecontract.ReloadPath, reload(paged, true), http.StatusOK, "uv sync\nnpm install\nnpm run build\n")
		})
		t.Run("the pod after it", func(t *testing.T) {
			r := run(t, record("paged"))
			r.poll("paged")
			if _, err := os.Stat(filepath.Join(r.root, "dist", "index.html")); err != nil {
				t.Fatal("booted without the page:", err)
			}
		})
	})
	t.Run("with the page server the pod before it recorded", func(t *testing.T) {
		served := save(held, overlay(paged(pageServer, app("served"))))
		t.Run("the pod that records", func(t *testing.T) {
			run(t, record("served")).post(runtimecontract.ReloadPath, mounted(served, "/chat/"), http.StatusOK, "npm install\ngo build\nview\n")
		})
		t.Run("the pod after it", func(t *testing.T) {
			r := run(t, record("served"))
			r.gets(http.MethodGet, "/", "page /chat/ at its own host")
			r.gets(http.MethodPost, "/", `["served", "app.example", "session.example", "POST", "/"]`)
			r.post(runtimecontract.ReloadPath, mounted(served, "/chat/"), http.StatusOK, "")
		})
	})
}

func TestBuild(t *testing.T) {
	held := map[string][]byte{}
	lowest := runtimeImage(t, held)
	r := run(t, repository(t, held)("session"))
	project := func(lock string) string {
		files := source(lock, app("built"), true)
		files[".holon/signatures.json"] = "{}"
		return save(held, overlay(files))
	}
	labels := map[string]string{"io.modelcontextprotocol.server.name": "example/built"}
	freeze := runtimecontract.Build{Page: true, Freeze: &runtimecontract.Freeze{Labels: labels}}

	// A build is of its source alone: nothing of what the pod ran before is in it.
	developed := save(held, overlay(source("one", app("developed"), false)))
	r.post(runtimecontract.ReloadPath, reload(developed, false), http.StatusOK, "uv sync\n")
	cut := overlay(source("one", app("cut"), false))
	r.post(runtimecontract.BuildPath, build(save(held, cut[:len(cut)/2]), runtimecontract.Build{}), http.StatusBadRequest, "")
	r.serves("developed")
	first := r.post(runtimecontract.BuildPath, build(project("one"), freeze), http.StatusOK, "")
	manifest, image, layers, _ := frozen(t, r, held, first.Image)
	start := []string{"tini", "-g", "--", ".venv/bin/python", "-m", "holon.serve", "server.py"}
	if manifest.Config.MediaType != ocispec.MediaTypeImageConfig || image.Architecture != runtime.GOARCH ||
		image.OS != runtime.GOOS || image.Config.WorkingDir != r.root || !slices.Equal(image.Config.Entrypoint, start) || !maps.Equal(image.Config.Labels, labels) ||
		!slices.Equal(image.Config.Env, []string{"HOME=/tmp", "PATH=/bin"}) ||
		len(manifest.Layers) != 3 || manifest.Layers[0].Digest != lowest.Digest || held["blobs/"+lowest.Digest.String()] == nil ||
		len(image.History) != 4 || image.History[3].CreatedBy != frozenBy {
		t.Fatalf("image %+v %+v", manifest, image)
	}
	dependencies := []string{
		"/.toolchain/", "/.toolchain/current", "/.toolchain/default", "/.venv/", "/.venv/bin/", "/.venv/bin/python", "/.venv/installed",
		"/.venv/stamped", "/.wh..wh..opq",
	}
	rest := []string{
		"/", "/.holon/", "/.holon/signatures.json", "/dist/", "/dist/index.html", "/lib/", "/lib/tool", "/package-lock.json", "/package.json",
		"/pyproject.toml", "/server.py", "/tool", "/uv.lock",
	}
	if !slices.Equal(layers[0], dependencies) || !slices.Equal(layers[1], rest) {
		t.Fatalf("layer entries %q", layers)
	}
	check := []string{"python3", "-c", `import sys; print("a" * 9999); print("finding", file=sys.stderr); raise SystemExit(2)`}
	ran := runtimecontract.Ran{ExitCode: 2, Stdout: strings.Repeat("a", 9999) + "\n", Stderr: "finding\n"}
	again := r.post(runtimecontract.BuildPath, build(project("one"), runtimecontract.Build{Page: true, Freeze: freeze.Freeze, Run: check}), http.StatusOK, "")
	if again.Image != first.Image || again.Ran == nil || *again.Ran != ran {
		t.Fatalf("second build of one source, with a failing run: %+v", again)
	}
	// A build leaves no app, and the pod returns to what it recorded, from nothing of the build's.
	r.poll("developed")
	if _, err := os.Stat(filepath.Join(r.root, "dist")); err == nil {
		t.Fatal("what a build made is in the directory a reload runs from")
	}
	// Another builder makes its own image of the same source.
	before := builder
	builder = "the next release"
	t.Cleanup(func() { builder = before })
	if err := os.WriteFile(filepath.Join(r.seed, ".toolchain", "newer"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	rebuilt := r.post(runtimecontract.BuildPath, build(project("one"), freeze), http.StatusOK, "")
	if _, _, layers, _ := frozen(t, r, held, rebuilt.Image); !slices.Contains(layers[0], "/.toolchain/newer") {
		t.Fatalf("the image of the builder before: %q", layers[0])
	}
	r.post(runtimecontract.BuildPath, build(project(unknown), freeze), http.StatusInternalServerError, "no such package\n")
	r.poll("developed")
	alone := r.post(runtimecontract.BuildPath, build(project("one"), runtimecontract.Build{Run: check}), http.StatusOK, "")
	if alone.Image != "" || alone.Ran == nil || *alone.Ran != ran {
		t.Fatalf("run without a freeze: %+v", alone)
	}
}

// poll fails the test unless the app comes to answer as the one whose reply names message.
func (r *running) poll(message string) {
	r.t.Helper()
	r.wait("the app that answers "+message, func() bool {
		status, body := r.send(http.MethodGet, "/", nil)
		return status == http.StatusOK && strings.Contains(body, message)
	})
}

// TestRequestsWait is of requests that come while what answers them does not run.
func TestRequestsWait(t *testing.T) {
	held := map[string][]byte{}
	var recordWaits atomic.Bool
	defer recordWaits.Store(false)
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		for r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/manifests/session") && recordWaits.Load() {
			time.Sleep(10 * time.Millisecond)
		}
		registry.ServeHTTP(w, r)
	}))
	// None is coming.
	response, err := http.Get("http://" + r.address)
	if err != nil || response.StatusCode != http.StatusServiceUnavailable || response.Header.Get("Retry-After") != "1" {
		t.Fatalf("before the first save: %+v %v", response, err)
	}
	_ = response.Body.Close()
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", app("first"), false))), false), http.StatusOK, "uv sync\n")

	// during sends a request while the install of a save runs, and returns the answer to each once that install has ended.
	const waiting = "#!/bin/sh\ntouch $INSTALL\nuntil test -e $INSTALL.end; do sleep 0.02; done\n"
	during := func(save []byte) (saved, served chan string) {
		t.Helper()
		install := filepath.Join(t.TempDir(), "install")
		t.Setenv("INSTALL", install)
		saved, served = make(chan string, 1), make(chan string, 1)
		go func() { saved <- r.ask(t.Context(), runtimecontract.ReloadPath, save) }()
		r.wait("the save's install", func() bool { return at(install) != "nothing" })
		go func() {
			status, body, err := r.do(t.Context(), http.MethodGet, "/", nil)
			served <- fmt.Sprint(status, body, err)
		}()
		select {
		case early := <-served:
			t.Fatalf("while the app is replaced: %s", early)
		case <-time.After(200 * time.Millisecond):
		}
		if err := os.WriteFile(install+".end", nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return saved, served
	}
	recordWaits.Store(true)
	saved, served := during(reload(save(held, overlay(source(waiting, app("second"), false))), false))
	if answer := <-served; !strings.HasPrefix(answer, `200["second"`) {
		t.Fatalf("once the next app runs, which is not recorded yet: %s", answer)
	}
	recordWaits.Store(false)
	if answer := <-saved; !strings.HasPrefix(answer, "200 ") {
		t.Fatalf("the save: %s", answer)
	}
	saved, served = during(reload(save(held, overlay(source(waiting+"exit 3\n", app("third"), false))), false))
	if answer := <-saved; !strings.HasPrefix(answer, "500 ") {
		t.Fatalf("a save that fails: %s", answer)
	}
	if answer := <-served; !strings.HasPrefix(answer, `200["second"`) {
		t.Fatalf("once the pod has returned to the app before: %s", answer)
	}
	files := paged(pageServer, "")
	maps.Copy(files, source(waiting, app("fourth"), true))
	delete(files, "server.go")
	saved, served = during(mounted(save(held, overlay(files)), "/chat/"))
	if answer := <-served; !strings.HasPrefix(answer, "200page /chat/") {
		t.Fatalf("once the page server runs: %s", answer)
	}
	if answer := <-saved; !strings.HasPrefix(answer, "200 ") {
		t.Fatalf("the save with a page server: %s", answer)
	}
}

func TestPageServer(t *testing.T) {
	held := map[string][]byte{}
	var recordFails atomic.Bool
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if r.Method == http.MethodPut && recordFails.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		registry.ServeHTTP(w, r)
	}))
	files := paged(pageServer, app("first"))
	files["ui/old.ts"], files["hooks/pre-deploy"] = "old", "#!/bin/sh\necho ran >> hooked\n"
	var source string
	post := func(output string) {
		t.Helper()
		source = save(held, overlay(files))
		r.post(runtimecontract.ReloadPath, mounted(source, "/chat/"), http.StatusOK, output)
	}
	// ran fails the test unless the app and the page server are the ones before, or others, as said.
	server, page := 0, 0
	ran := func(sameApp, samePage bool) {
		t.Helper()
		if app, pageNow := r.pid(), r.process("page.pid"); (app == server) != sameApp || (pageNow == page) != samePage || !alive(app) || !alive(pageNow) {
			t.Fatalf("the app was %d and is %d, the page server was %d and is %d", server, app, page, pageNow)
		} else {
			server, page = app, pageNow
		}
	}
	// The page server has written the view by the time the server is compiled.
	post("npm install\ngo build\nview\n")
	ran(false, false)

	r.gets(http.MethodGet, "/", "page /chat/ at its own host")
	r.gets(http.MethodGet, "/ui/main.ts?import&t=1", "page /chat/ui/main.ts?import&t=1 at its own host")
	r.gets(http.MethodGet, "/a%2Fb", "page /chat/a%2Fb at its own host")
	r.gets(http.MethodHead, "/", "")
	for _, request := range [][2]string{{http.MethodGet, "/missing?q"}, {http.MethodGet, "/mcp"}, {http.MethodGet, "/mcp/chat"}, {http.MethodPost, "/"}} {
		r.gets(request[0], request[1], `["first", "app.example", "session.example", "`+request[0]+`", "`+request[1]+`"]`)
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

	// The app runs on through a save of the page alone, which is recorded and then runs like any other.
	delete(files, "ui/old.ts")
	files["ui/main.ts"], files["generated/holon-ui/index.mjs"], files["vite.config.ts"] = "main", "client", files["vite.config.ts"]+"\n"
	post("")
	ran(true, true)
	if recorded, page := recordedFor(held, "session"); recorded != source || !page {
		t.Fatalf("the pod recorded %s, page %v, want %s", recorded, page, source)
	}
	recordFails.Store(true)
	post("")
	recordFails.Store(false)
	ran(true, true)
	files["server.go"], files["ui.go"], files["ui/main.ts"] = app("second"), "", "main again"
	post("go build\nview\n")
	ran(false, true)
	if told := r.holds("changes"); told != `/changed {"changed":["generated/holon-ui/index.mjs","ui/main.ts","vite.config.ts"],"removed":["ui/old.ts"]}
/changed {"changed":["server.go","ui.go","ui/main.ts"],"removed":[]}
` {
		t.Fatalf("the page server was told %s", told)
	}

	// Another page server takes the place of one that refuses a change, or that is gone.
	files["ui/refused.ts"] = ""
	post("")
	ran(true, false)
	gone, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+r.address+"/mcp", strings.NewReader(`{"id": 1, "params": {"uri": "ui://page?exit"}}`))
	gone.Header.Set("Mcp-Method", "resources/read")
	if response, err := http.DefaultClient.Do(gone); err != nil {
		t.Fatal(err)
	} else {
		_ = response.Body.Close()
	}
	r.wait("the page server's exit", func() bool {
		status, _ := r.send(http.MethodGet, "/", nil)
		return status == http.StatusServiceUnavailable
	})
	r.gets(http.MethodPost, "/mcp", `["second", "app.example", "session.example", "POST", "/mcp"]`)
	post("")
	ran(true, false)
	r.gets(http.MethodGet, "/", "page /chat/ at its own host")

	// What the app cannot run on through replaces it, and an install the page server too.
	hooked, _ := json.Marshal(runtimecontract.Reload{Source: source, Page: true, Mount: "/chat/", Hook: true})
	r.post(runtimecontract.ReloadPath, hooked, http.StatusOK, "go build\nview\n")
	ran(false, true)
	if hooked := r.holds("hooked"); hooked != "ran\n" {
		t.Fatalf("the hook asked for once: %q", hooked)
	}
	files["package-lock.json"] = "{}\n"
	post("npm install\ngo build\nview\n")
	ran(false, false)
	r.post(runtimecontract.ReloadPath, mounted(source, "/other/"), http.StatusOK, "go build\nview\n")
	ran(false, false)
	r.gets(http.MethodGet, "/", "page /other/ at its own host")

	// A build has the page itself, and the pod then returns to the page server.
	built := r.post(runtimecontract.BuildPath, build(source, runtimecontract.Build{Page: true, Run: []string{"cat", "dist/index.html"}}), http.StatusOK, "")
	if built.Ran == nil || built.Ran.Stdout != "page\n" || alive(page) || alive(server) {
		t.Fatalf("built %+v, with the page server running %v and the app %v", built.Ran, alive(page), alive(server))
	}
	r.gets(http.MethodGet, "/", "page /other/ at its own host")
	r.gets(http.MethodPost, "/", `["second", "app.example", "session.example", "POST", "/"]`)
	ran(false, false)
	r.post(runtimecontract.ReloadPath, reload(source, true), http.StatusOK, "npm run build\ngo build\nview\n")
	r.serves("second")
	if alive(page) {
		t.Fatal("the page server runs beside an app that serves its page")
	}
}

func TestASaveOfThePageOverABase(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	files := paged(pageServer, app("first"))
	files["ui/old.ts"], files["ui/kept.ts"] = "old", "kept"
	base := save(held, overlay(files))
	r.post(runtimecontract.ReloadPath, mounted(base, "/chat/"), http.StatusOK, "npm install\ngo build\nview\n")
	server, page := r.pid(), r.process("page.pid")
	saved := save(held, overlay(map[string]string{"ui/main.ts": "main", "ui/.wh.old.ts": ""}))
	asked, _ := json.Marshal(runtimecontract.Reload{Source: saved, Base: base, Page: true, Mount: "/chat/"})
	r.post(runtimecontract.ReloadPath, asked, http.StatusOK, "")
	if r.pid() != server || r.process("page.pid") != page || !alive(server) || !alive(page) {
		t.Fatalf("the app was %d and is %d, the page server was %d and is %d", server, r.pid(), page, r.process("page.pid"))
	}
	if told := r.holds("changes"); told != `/changed {"changed":["ui/main.ts"],"removed":["ui/old.ts"]}`+"\n" {
		t.Fatalf("the page server was told %s", told)
	}
	if main, old := r.holds("ui/main.ts"), r.holds("ui/old.ts"); main != "main" || old != "nothing" {
		t.Fatalf("ui/main.ts holds %q, ui/old.ts %q", main, old)
	}
}

func TestViewReads(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	files := paged(pageServer, app("first"))
	r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/chat/"), http.StatusOK, "npm install\ngo build\nview\n")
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
		if posted := r.holds("posted"); posted != body {
			t.Errorf("%s of %s reached the app as %s", method, body, posted)
		}
	}

	// A read lasts as long as nothing changes, also through a save, and no longer than who asked.
	ctx, cancel := context.WithCancel(t.Context())
	polled := make(chan error, 1)
	go func() {
		_, err := call(ctx, "resources/read", read("ui://page?wait"))
		polled <- err
	}()
	r.wait("the read to reach the page server", func() bool { return r.holds("polled") != "nothing" })
	files["ui/main.ts"] = "main"
	r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/chat/"), http.StatusOK, "")
	select {
	case err := <-polled:
		t.Fatalf("a read that waits for a change ended by itself: %v", err)
	default:
	}
	cancel()
	if err := <-polled; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	r.wait("the page server to see the read end", func() bool { return r.holds("left") != "nothing" })

	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), true), http.StatusOK, "npm run build\ngo build\nview\n")
	if got, err := call(t.Context(), "resources/read", read("ui://page?x=1")); err != nil || !strings.Contains(got, `"first"`) {
		t.Fatalf("read with no page server: %s (%v)", got, err)
	}
}

func TestAnAppThatAnswersBeforeARequestEnds(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	early := strings.Replace(app("early"), `self.rfile.read(int(self.headers["Content-Length"] or 0))`, "self.rfile.read(1)", 1)
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", early, false))), false), http.StatusOK, "uv sync\n")
	connection, err := net.Dial("tcp", r.address)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close() }()
	_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(connection, "POST / HTTP/1.1\r\nHost: app.example\r\nContent-Length: 10\r\n\r\nhalf ")
	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	if err != nil {
		t.Fatal(err)
	}
	answer := []byte(`["early", "app.example", null, "POST", "/"]`)
	got := make([]byte, len(answer))
	if _, err := io.ReadFull(response.Body, got); err != nil || !bytes.Equal(got, answer) {
		t.Fatalf("answered %q: %v", got, err)
	}
}

func TestAPageThatIsBuiltWhereItCannotBeServed(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	files := paged("", app("first"))
	r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/chat/"), http.StatusOK, "npm install\nnpm run build\ngo build\n")
	r.serves("first")
	files["ui/main.ts"], files["server.go"] = "main", app("second")
	r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/chat/"), http.StatusOK, "npm run build\ngo build\n")
	r.serves("second")
}

func TestAPageServerThatDoesNotStart(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	files := paged(`import os
if os.path.exists("ui/refused.ts"):
    print("no configuration", flush=True)
    raise SystemExit(3)
`+pageServer, app("first"))
	r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/"), http.StatusOK, "npm install\ngo build\nview\n")
	served := r.process("page.pid")
	// The one that runs refuses this change, and no other starts with it.
	files["ui/refused.ts"] = ""
	reply := r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/"), http.StatusInternalServerError, "no configuration\n")
	if !strings.Contains(reply.Error, "page server exited before ready") {
		t.Fatalf("reply %+v", reply)
	}
	r.gets(http.MethodGet, "/", "page / at its own host")
	r.gets(http.MethodPost, "/", `["first", "app.example", "session.example", "POST", "/"]`)
	if alive(served) || r.holds("ui/refused.ts") != "nothing" {
		t.Fatalf("the pod did not return to the save before: ui/refused.ts holds %q", r.holds("ui/refused.ts"))
	}
}

func TestAFailedReloadReturnsToTheRecordedOverlay(t *testing.T) {
	held := map[string][]byte{}
	recorded := overlay(source("one", app("recorded"), false))
	tagged(held, "session", digest.FromBytes(recorded).String(), recorded)
	r := run(t, repository(t, held)("session"))
	r.poll("recorded")

	crashing := `import sys; print("Traceback: no such tool", file=sys.stderr); raise SystemExit(1)`
	reply := r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", crashing, false))), false), http.StatusInternalServerError, "Traceback: no such tool\n")
	if !strings.Contains(reply.Error, "exited before ready") {
		t.Fatalf("reply %+v", reply)
	}
	r.poll("recorded")
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source(unknown, app("uninstalled"), false))), false), http.StatusInternalServerError, "no such package\n")
	r.poll("recorded")
	if source, _ := recordedFor(held, "session"); source != digest.FromBytes(recorded).String() {
		t.Fatalf("a save that failed was recorded: %s", source)
	}

	// An install that runs the project's own scripts is run on every reload, for only it knows what those read.
	scripted := func(schema string) []byte {
		files := source("one", app(schema), false)
		files["package.json"], files["schema.json"] = `{"scripts":{"postinstall":"generate"}}`, schema
		return reload(save(held, overlay(files)), false)
	}
	for _, schema := range []string{"first schema", "second schema"} {
		r.post(runtimecontract.ReloadPath, scripted(schema), http.StatusOK, "uv sync\nnpm install\n")
		if generated, _ := os.ReadFile(filepath.Join(r.root, "node_modules", "schema.json")); string(generated) != schema {
			t.Fatalf("generated from %q, want %q", generated, schema)
		}
	}
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(map[string]string{".toolchain/mine": "", "pyproject.toml": "", "uv.lock": "", "server.py": ""})), false), http.StatusBadRequest, "")
	r.serves("second schema")

	// A request that is refused costs the pod's return to its record nothing, however many there are.
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source(unknown, app("uninstalled"), false))), false), http.StatusInternalServerError, "no such package\n")
	for range 20 {
		r.post(runtimecontract.ReloadPath, reload("latest", false), http.StatusBadRequest, "")
		r.post(runtimecontract.ReloadPath, reload("sha256:"+strings.Repeat("0", 64), false), http.StatusNotFound, "")
	}
	r.poll("second schema")
	r.wait("what the pod staged for itself is gone", func() bool { return len(r.staged()) == 0 })
}

// TestASaveWhoseRecordFails is of the registry's faults at the one moment that matters: the app runs, and the session's
// tag is written.
func TestASaveWhoseRecordFails(t *testing.T) {
	held := map[string][]byte{}
	const works, refuses, losesTheAnswer, hangs = 0, 1, 2, 3
	var registryNow atomic.Int32
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/manifests/session") {
			switch registryNow.Load() {
			case refuses:
				w.WriteHeader(http.StatusInternalServerError)
				return
			case losesTheAnswer:
				registry.ServeHTTP(httptest.NewRecorder(), r)
				panic(http.ErrAbortHandler)
			case hangs:
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
				return
			}
		}
		registry.ServeHTTP(w, r)
	}))
	first, second, third := save(held, overlay(source("one", app("first"), false))), save(held, overlay(source("one", app("second"), false))), save(held, overlay(source("one", app("third"), false)))
	r.post(runtimecontract.ReloadPath, reload(first, false), http.StatusOK, "uv sync\n")

	// The save started, so nothing is wrong with it, and it can be sent again.
	registryNow.Store(refuses)
	r.post(runtimecontract.ReloadPath, reload(second, false), http.StatusBadGateway, "")
	r.poll("first")
	registryNow.Store(works)
	r.post(runtimecontract.ReloadPath, reload(second, false), http.StatusOK, "")
	r.serves("second")

	// The tag names the save, whatever its caller was told, so the pod returns to it, and sending it again is no work.
	registryNow.Store(losesTheAnswer)
	r.post(runtimecontract.ReloadPath, reload(third, false), http.StatusBadGateway, "")
	r.poll("third")
	registryNow.Store(refuses)
	app := r.pid()
	r.post(runtimecontract.ReloadPath, reload(third, false), http.StatusOK, "")
	if r.serves("third"); r.pid() != app {
		t.Fatal("a save that already ran was started again")
	}

	registryNow.Store(hangs)
	go r.ask(t.Context(), runtimecontract.ReloadPath, reload(first, false))
	r.poll("first")
	r.stop()
	_ = r.exits(3 * time.Second)
}

// TestAnAppThatExitsIsNotStartedAgain is of one that has exited by the time its save is recorded.
func TestAnAppThatExitsIsNotStartedAgain(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/manifests/session") {
			time.Sleep(300 * time.Millisecond)
		}
		registry.ServeHTTP(w, r)
	}))
	exiting := `import os, socket
open("starts", "a").write("x\n")
socket.create_server((os.environ["HOST"], int(os.environ["PORT"]))).accept()
`
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", exiting, false))), false), http.StatusOK, "uv sync\n")
	time.Sleep(500 * time.Millisecond)
	if starts := r.holds("starts"); starts != "x\n" {
		t.Fatalf("starts %q", starts)
	}
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", app("next"), false))), false), http.StatusOK, "")
	r.serves("next")
}

func TestAHookRunsWhereAsked(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	files := source("one", app("hooked"), false)
	files["hooks/pre-deploy"] = "#!/bin/sh\necho ran >> hooked\n! test -e failing\n"
	saved := save(held, overlay(files))
	r.post(runtimecontract.ReloadPath, reload(saved, false), http.StatusOK, "uv sync\n")
	if hooked := r.holds("hooked"); hooked != "nothing" {
		t.Fatalf("a hook nobody asked for: %s", hooked)
	}
	// Also when the overlay already runs.
	asked, _ := json.Marshal(runtimecontract.Reload{Source: saved, Hook: true})
	r.post(runtimecontract.ReloadPath, asked, http.StatusOK, "")
	r.serves("hooked")
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", "raise SystemExit(4)", false))), false), http.StatusInternalServerError, "")
	r.poll("hooked")
	if hooked := r.holds("hooked"); hooked != "ran\n" {
		t.Fatalf("the hook asked for once: %q", hooked)
	}
	// A hook that fails says nothing against the overlay, which started without it.
	if err := os.WriteFile(filepath.Join(r.root, "failing"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	r.post(runtimecontract.ReloadPath, asked, http.StatusInternalServerError, "")
	r.poll("hooked")
}

func TestARequestDuringThePodsReturn(t *testing.T) {
	recorded := overlay(source("#!/bin/sh\necho x >> installs\nsleep 1\n", `open("starts", "a").write("x\n")`+"\n"+app("recorded"), true))
	other := overlay(source("one", app("other"), false))
	for _, test := range []struct {
		name, serves, installs, starts string
		page                           bool
		asked                          []byte
	}{
		{"for the overlay it is bringing back goes on from there", "recorded", "x\nx\n", "x\n", true, recorded},
		{"for another one waits for no more than the tool that runs", "other", "x\n", "nothing", false, other},
	} {
		t.Run(test.name, func(t *testing.T) {
			held := map[string][]byte{}
			tagged(held, "session", digest.FromBytes(recorded).String(), recorded)
			r := run(t, repository(t, held)("session"))
			r.wait("the pod's own install", func() bool { return r.holds("installs") != "nothing" })
			if status, reply := r.send(http.MethodPost, runtimecontract.ReloadPath, reload(save(held, test.asked), false)); status != http.StatusOK {
				t.Fatalf("reload: %d %s", status, reply)
			}
			r.serves(test.serves)
			if installs, starts := r.holds("installs"), r.holds("starts"); installs != test.installs || starts != test.starts {
				t.Fatalf("installs %q, starts %q", installs, starts)
			}
			if _, err := os.Stat(filepath.Join(r.root, "node_modules")); (err == nil) != test.page {
				t.Fatalf("the return's second install: %v", err)
			}
		})
	}
	returning := func(t *testing.T, recorded []byte) (*running, func(ctx context.Context, asked []byte) string) {
		held := map[string][]byte{}
		tagged(held, "session", digest.FromBytes(recorded).String(), recorded)
		r := run(t, repository(t, held)("session"))
		return r, func(ctx context.Context, asked []byte) string {
			return r.ask(ctx, runtimecontract.ReloadPath, reload(save(held, asked), false))
		}
	}
	during := func(t *testing.T, limit time.Duration) context.Context {
		ctx, cancel := context.WithTimeout(t.Context(), limit)
		t.Cleanup(cancel)
		return ctx
	}
	t.Run("whose caller leaves costs it nothing", func(t *testing.T) {
		// Beside the source directory, which a return that starts over empties.
		installs := filepath.Join(t.TempDir(), "installs")
		t.Setenv("INSTALLS", installs)
		r, ask := returning(t, overlay(source("#!/bin/sh\necho x >> $INSTALLS\nsleep 1\n", app("recorded"), true)))
		r.wait("the pod's own install", func() bool { return at(installs) != "nothing" })
		ask(during(t, 300*time.Millisecond), other)
		r.poll("recorded")
		if ran := at(installs); ran != "x\n" {
			t.Fatalf("installs %q", ran)
		}
	})
	t.Run("whose caller leaves while the app stops for it", func(t *testing.T) {
		stops := `import os, signal, time
if not os.path.exists("slow"):
    signal.signal(signal.SIGTERM, lambda *_: (time.sleep(1), os._exit(0)))
    open("slow", "w").close()
    time.sleep(600)
`
		// Nothing stands between the pod and a Go app that it stops.
		r, ask := returning(t, overlay(map[string]string{"go.mod": "module app\n", "server.go": stops + app("recorded")}))
		r.wait("the recorded app", func() bool { return r.holds("slow") != "nothing" })
		if reply := ask(during(t, 300*time.Millisecond), other); !strings.Contains(reply, "deadline") {
			t.Fatalf("answered %q", reply)
		}
		r.poll("recorded")
	})
	t.Run("for the overlay whose app it waits for installs nothing again", func(t *testing.T) {
		installs := filepath.Join(t.TempDir(), "installs")
		t.Setenv("INSTALLS", installs)
		once := "import os, time\nif not os.path.exists('slow'):\n    open('slow', 'w').close()\n    time.sleep(600)\n"
		recorded := overlay(source("#!/bin/sh\necho x >> $INSTALLS\n", once+app("recorded"), false))
		r, ask := returning(t, recorded)
		r.wait("the recorded app", func() bool { return r.holds("slow") != "nothing" })
		if reply := ask(during(t, 5*time.Second), recorded); !strings.HasPrefix(reply, "200 ") {
			t.Fatalf("reload: %s", reply)
		}
		if ran := at(installs); ran != "x\n" {
			t.Fatalf("installs %q", ran)
		}
	})
	t.Run("for an app that never listens holds up others no longer than its caller waits", func(t *testing.T) {
		silent := overlay(source("one", "import time\nopen('started', 'w').close()\ntime.sleep(600)", false))
		r, ask := returning(t, silent)
		r.wait("the recorded app", func() bool { return r.holds("started") != "nothing" })
		// More of them than can be staged at once.
		for range 5 {
			go ask(during(t, time.Second), silent)
		}
		time.Sleep(300 * time.Millisecond)
		if reply := ask(during(t, 5*time.Second), other); !strings.HasPrefix(reply, "200 ") {
			t.Fatalf("reload: %s", reply)
		}
		r.serves("other")
	})
	for _, test := range []struct {
		name string
		// asked are the requests that come while the return installs, by what they ask for, and the last one's app is
		// the one that runs. A build and a save that fails leave that to the return.
		asked  []string
		serves string
	}{
		{"and a build after it are both served", []string{"recorded", "build"}, "recorded"},
		{"and a save that fails after it too", []string{"recorded", "fails"}, "recorded"},
		{"and one with its hook after it too", []string{"recorded", "hook"}, "recorded"},
		{"for another save and then for the recorded one", []string{"other", "recorded"}, "recorded"},
		{"that finds as many waiting as can be staged", []string{"recorded", "recorded", "recorded", "recorded", "other"}, "other"},
	} {
		t.Run(test.name, func(t *testing.T) {
			installs := filepath.Join(t.TempDir(), "installs")
			t.Setenv("INSTALLS", installs)
			recorded := overlay(source("#!/bin/sh\necho x >> $INSTALLS\nuntil test -e $INSTALLS.end; do sleep 0.02; done\n", app("recorded"), false))
			held := map[string][]byte{}
			source, fails := save(held, recorded), save(held, overlay(source("one", "raise SystemExit(1)", false)))
			tagged(held, "session", source, recorded)
			hook, _ := json.Marshal(runtimecontract.Reload{Source: source, Hook: true})
			requests := map[string]struct {
				path   string
				body   []byte
				answer string
			}{
				"recorded": {runtimecontract.ReloadPath, reload(source, false), "200 "},
				"other":    {runtimecontract.ReloadPath, reload(save(held, other), false), "200 "},
				"hook":     {runtimecontract.ReloadPath, hook, "200 "},
				"fails":    {runtimecontract.ReloadPath, reload(fails, false), `500 {"error":"application exited`},
				"build":    {runtimecontract.BuildPath, build(source, runtimecontract.Build{}), "200 "},
			}
			r := run(t, repository(t, held)("session"))
			r.wait("the pod's own install", func() bool { return at(installs) != "nothing" })
			replies := make([]chan string, len(test.asked))
			for i, asked := range test.asked {
				replies[i] = make(chan string, 1)
				go func() { replies[i] <- r.ask(during(t, 15*time.Second), requests[asked].path, requests[asked].body) }()
				// They come one after another. The return's own overlay is staged too.
				r.wait("the request to be staged", func() bool { return len(r.staged()) == min(i+1, 4)+1 })
				time.Sleep(100 * time.Millisecond)
			}
			if err := os.WriteFile(installs+".end", nil, 0o600); err != nil {
				t.Fatal(err)
			}
			for i, asked := range test.asked {
				if reply := <-replies[i]; !strings.HasPrefix(reply, requests[asked].answer) {
					t.Errorf("%s was answered %q", asked, reply)
				}
			}
			r.poll(test.serves)
			if test.serves == "other" {
				return
			}
			// The pod starts from it next time too.
			holding.Lock()
			defer holding.Unlock()
			if tag := string(held["manifests/session"]); !strings.Contains(tag, source) {
				t.Errorf("recorded %s", tag)
			}
		})
	}
	t.Run("follows a tool that hangs once the return's time is up", func(t *testing.T) {
		limit := returnLimit
		returnLimit = time.Second
		t.Cleanup(func() { returnLimit = limit })
		r, ask := returning(t, overlay(source(slow, app("recorded"), false)))
		r.wait("the pod's own install", func() bool { return r.holds("half-installed") != "nothing" })
		r.within(5*time.Second, func() {
			if reply := ask(t.Context(), other); !strings.HasPrefix(reply, "200 ") {
				t.Fatalf("reload: %s", reply)
			}
		})
	})
}

// TestAPodOutlastsItsRegistry is of a pod whose app is gone after a failed save, and that cannot read what it recorded.
func TestAPodOutlastsItsRegistry(t *testing.T) {
	pause := returnPause
	returnPause = 50 * time.Millisecond
	t.Cleanup(func() { returnPause = pause })
	held := map[string][]byte{}
	recorded := save(held, overlay(source("one", app("recorded"), false)))
	var failing atomic.Pointer[string]
	var failures atomic.Int32
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if read := failing.Load(); read != nil && r.Method != http.MethodPut && strings.HasSuffix(r.URL.Path, *read) && failures.Add(-1) >= 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		registry.ServeHTTP(w, r)
	}))
	r.post(runtimecontract.ReloadPath, reload(recorded, false), http.StatusOK, "uv sync\n")
	exits := save(held, overlay(source("one", "raise SystemExit(1)", false)))
	for _, read := range []string{"/manifests/session", "/blobs/" + recorded} {
		failures.Store(3)
		failing.Store(&read)
		r.post(runtimecontract.ReloadPath, reload(exits, false), http.StatusInternalServerError, "")
		r.poll("recorded")
		if left := failures.Load(); left >= 0 {
			t.Fatalf("%s was not read again after it failed", read)
		}
	}
}

// TestWhoeverWaitsIsAnswered is of a pod that ends with requests in hand.
func TestASaveNeedsNothingOfThePodsOwnToken(t *testing.T) {
	held := map[string][]byte{}
	recorded := save(held, overlay(source("one", app("recorded"), false)))
	var refused atomic.Bool
	fetching := make(chan struct{}, 1)
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if refused.Load() && r.Header.Get("Authorization") == "Bearer pull" && strings.HasSuffix(r.URL.Path, "/blobs/"+recorded) {
			select {
			case fetching <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-time.After(300 * time.Millisecond):
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		registry.ServeHTTP(w, r)
	}))
	r.post(runtimecontract.ReloadPath, reload(recorded, false), http.StatusOK, "uv sync\n")
	refused.Store(true)
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", "raise SystemExit(1)", false))), false), http.StatusInternalServerError, "")
	<-fetching
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if reply := r.ask(ctx, runtimecontract.ReloadPath, reload(recorded, false)); !strings.HasPrefix(reply, "200 ") {
		t.Fatalf("reload: %s", reply)
	}
	r.serves("recorded")
}

func TestWhoeverWaitsIsAnswered(t *testing.T) {
	held := map[string][]byte{}
	next := save(held, overlay(source("one", app("next"), false)))
	installs, waits := reload(save(held, overlay(source(slow, app("slow"), false))), false), reload(next, false)
	registry := repository(t, held)
	both := func(r *running) (replies chan string) {
		replies = make(chan string, 2)
		go func() { replies <- r.ask(r.t.Context(), runtimecontract.ReloadPath, installs) }()
		r.wait("the install", func() bool { return r.holds("half-installed") != "nothing" })
		go func() { replies <- r.ask(r.t.Context(), runtimecontract.ReloadPath, waits) }()
		r.wait("the second overlay to be staged", func() bool { return len(r.staged()) == 2 })
		return replies
	}
	t.Run("because it is stopped", func(t *testing.T) {
		fetched := save(held, overlay(source("one", app("fetched"), false)))
		fetching := make(chan struct{})
		r := run(t, behind(t, registry("stopped"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
			if strings.HasSuffix(r.URL.Path, "/blobs/"+fetched) {
				close(fetching)
				<-r.Context().Done()
				return
			}
			registry.ServeHTTP(w, r)
		}))
		replies, third := both(r), make(chan string, 1)
		go func() { third <- r.ask(t.Context(), runtimecontract.ReloadPath, reload(fetched, false)) }()
		<-fetching
		r.stop()
		_ = r.exits(3 * time.Second)
		for _, reply := range []string{<-replies, <-replies, <-third} {
			if !strings.HasPrefix(reply, `503 {"error":`) {
				t.Errorf("answered %q", reply)
			}
		}
	})
	t.Run("because the source directory is unusable", func(t *testing.T) {
		r := run(t, registry("unusable"))
		r.post(runtimecontract.ReloadPath, waits, http.StatusOK, "uv sync\n")
		if err := os.RemoveAll(r.seed); err != nil {
			t.Fatal(err)
		}
		if reply := r.ask(t.Context(), runtimecontract.BuildPath, build(next, runtimecontract.Build{})); !strings.HasPrefix(reply, `500 {"error":"the source directory is unusable`) {
			t.Fatalf("answered %q", reply)
		}
		if err := r.exits(3 * time.Second); !errors.Is(err, errUnusable) {
			t.Fatalf("Run = %v", err)
		}
	})
}

func TestTheSourceDirectoryIsAWorkingDirectory(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	post := func(files map[string]string, output string) {
		t.Helper()
		r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, output)
	}
	// The app keeps a directory of its own that refuses writes, around a file the next save takes away.
	keeping := strings.Replace(app("keeping"), `print("serving"`, "os.makedirs('cache/kept', exist_ok=True); os.chmod('cache', 0o555)\nprint(\"serving\"", 1)
	files := source("one", keeping, false)
	files["cache/seed.txt"], files["notes/a.txt"] = "seed", "a"
	post(files, "uv sync\n")
	delete(files, "cache/seed.txt")
	files["server.py"] = app("kept")
	post(files, "")
	r.serves("kept")
	if _, err := os.Stat(filepath.Join(r.root, "cache", "kept")); err != nil {
		t.Fatal("what the app made is gone:", err)
	}
	if _, err := os.Stat(filepath.Join(r.root, "cache", "seed.txt")); err == nil {
		t.Fatal("a file the save took away is still there")
	}

	// A save puts its own files where it names them, whatever a tool had put there: the install's lib/tool gives
	// way to a link the save brings, and nothing is written through it.
	files["lib"], files["pkg/tool"], files["server.py"] = "-> pkg", "the developer's own", app("linked")
	post(files, "")
	if target, err := os.Readlink(filepath.Join(r.root, "lib")); err != nil || target != "pkg" {
		t.Fatalf("lib: %q %v", target, err)
	}
	if tool, _ := os.ReadFile(filepath.Join(r.root, "pkg", "tool")); string(tool) != "the developer's own" {
		t.Fatalf("pkg/tool = %q", tool)
	}
	// And a file where a directory was, and back.
	delete(files, "notes/a.txt")
	files["notes"], files["server.py"] = "a file now", app("typed")
	post(files, "")
	delete(files, "notes")
	files["notes/b.txt"], files["server.py"] = "b", app("typed back")
	post(files, "")
	if b, _ := os.ReadFile(filepath.Join(r.root, "notes", "b.txt")); string(b) != "b" {
		t.Fatalf("notes/b.txt = %q", b)
	}
}

func TestBuildFreezesWhatToolsLeave(t *testing.T) {
	held := map[string][]byte{}
	runtimeImage(t, held)
	r := run(t, repository(t, held)("session"))
	special := save(held, overlay(source(special, app("built"), false)))
	reply := r.post(runtimecontract.BuildPath, build(special, runtimecontract.Build{Freeze: &runtimecontract.Freeze{}}), http.StatusOK, "")
	_, _, _, kinds := frozen(t, r, held, reply.Image)
	if _, socket := kinds["/lib/socket"]; socket || kinds["/lib/pipe"] != tar.TypeFifo || kinds["/tool"] != tar.TypeSymlink {
		t.Fatalf("frozen %v", kinds)
	}
}
