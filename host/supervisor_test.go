package host_test

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/holon-sh/runtime/host"
	"github.com/klauspost/compress/zstd"
)

type tarEntry struct {
	content, symlink string
	mode             int64
}

func writeTar(t *testing.T, w io.Writer, files map[string]tarEntry, generated []string) {
	t.Helper()
	tw := tar.NewWriter(w)
	if len(generated) > 0 {
		b, _ := json.Marshal(runtimecontract.SourcePlan{Generated: generated})
		_ = tw.WriteHeader(&tar.Header{Name: runtimecontract.SourcePlanPath, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(b))})
		_, _ = tw.Write(b)
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		e := files[name]
		if e.symlink != "" {
			_ = tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeSymlink, Mode: 0o777, Linkname: e.symlink})
			continue
		}
		_ = tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: cmp.Or(e.mode, 0o644), Size: int64(len(e.content))})
		_, _ = tw.Write([]byte(e.content))
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
}

func makeArchive(t *testing.T, files map[string]tarEntry, generated []string) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	enc, _ := zstd.NewWriter(&buf, zstd.WithEncoderConcurrency(1))
	writeTar(t, enc, files, generated)
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), "sha256:" + hex.EncodeToString(sum[:])
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "hr-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func startSupervisor(t *testing.T, cfg host.Config) *httptest.Server {
	t.Helper()
	if cfg.RootDir == "" {
		cfg.RootDir = shortTempDir(t)
	}
	cfg.StepGrace, cfg.StopGrace = 200*time.Millisecond, 200*time.Millisecond
	sup, err := host.NewSupervisor(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	srv := httptest.NewServer(sup)
	t.Cleanup(func() { srv.Close(); sup.Close() })
	return srv
}

func postSync(t *testing.T, baseURL, query string, body []byte) (int, runtimecontract.SyncReply) {
	t.Helper()
	return postSyncReader(t, baseURL, query, bytes.NewReader(body))
}

func postSyncReader(t *testing.T, baseURL, query string, body io.Reader) (int, runtimecontract.SyncReply) {
	t.Helper()
	u := baseURL + runtimecontract.SyncPath
	if query != "" {
		u += "?" + query
	}
	req, _ := http.NewRequest(http.MethodPost, u, body)
	req.Header.Set(protocol.HeaderContentType, runtimecontract.SourceMediaType)
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST sync: %v", err)
	}
	var reply runtimecontract.SyncReply
	_ = json.NewDecoder(resp.Body).Decode(&reply)
	_ = resp.Body.Close()
	return resp.StatusCode, reply
}

func installFakeToolchain(t *testing.T, scripts map[string]string) {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not installed")
	}
	binDir := t.TempDir()
	for name, body := range scripts {
		if err := os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

const fakeHolonServe = `#!/usr/bin/env node
const http = require("node:http"), fs = require("node:fs"), path = require("node:path");
const cfg = JSON.parse(fs.readFileSync(path.join(process.cwd(), "version.json"), "utf8"));
if (cfg.fail) { console.error("BOOM_START"); process.exit(2); }
let depVal = ""; try { depVal = require("demo-pkg").val; } catch {}
const distMcp = path.join(process.cwd(), "dist", "mcp", "index.html");
const server = http.createServer((req, res) => {
  let chunks = []; req.on("data", c => chunks.push(c));
  req.on("end", () => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      version: cfg.version, pid: process.pid, cwd: process.cwd(), depVal,
      distMcpRegular: fs.existsSync(distMcp) && fs.lstatSync(distMcp).isFile(),
      hasPageEnv: Boolean(process.env.HOLON_PAGE_SOCKET || process.env.HOLON_PAGE_DEV_URL),
      body: Buffer.concat(chunks).toString(),
    }));
  });
});
server.listen(Number(process.env.PORT), process.env.HOST);
process.on("SIGTERM", () => server.close(() => process.exit(0)));
`

const fakeHolonUIDev = `#!/usr/bin/env node
const http = require("node:http"), fs = require("node:fs"), path = require("node:path");
const { HOST, PORT, HOLON_PAGE_BASE: base, HOLON_PAGE_SOCKET: sock } = process.env;
fs.mkdirSync(path.join(process.cwd(), "dist", "mcp"), { recursive: true });
fs.writeFileSync(path.join(process.cwd(), "dist", "mcp", "index.html"), "<html>view</html>");
const web = http.createServer((req, res) => {
  if (req.url === base + "boom" || req.url === "/boom") { req.socket.destroy(); return; }
  if (req.url === base + "ui.txt" || req.url === "/ui.txt") {
    res.writeHead(200); res.end(fs.readFileSync(path.join(process.cwd(), "ui", "ui.txt"), "utf8"));
    return;
  }
  const until = new URL(req.url, "http://page").searchParams.get("until");
  if (until) fs.writeFileSync(until + ".in", "");
  const missing = () => until && !fs.existsSync(until) ? setTimeout(missing, 10) : (res.writeHead(404), res.end());
  missing();
});
const ctrl = http.createServer((req, res) => {
  const u = new URL(req.url, "http://page");
  if (req.method === "POST" && u.pathname === "/changed") { req.resume(); res.writeHead(204); res.end(); return; }
  if (req.method === "GET" && u.pathname === "/view") {
    if (u.searchParams.get("fail") === "1") { res.writeHead(500); res.end("err"); return; }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ at: u.searchParams.get("at") || "" }));
    return;
  }
  res.writeHead(404); res.end();
});
web.listen(Number(PORT), HOST, () => { try { fs.unlinkSync(sock); } catch {} ctrl.listen(sock); });
process.on("SIGTERM", () => { ctrl.close(); web.close(() => process.exit(0)); });
`

func fakeNPMScript(counterFile string, withPage bool) string {
	page := ""
	if withPage {
		page = fmt.Sprintf("cat <<'EOF' > node_modules/.bin/holon-ui-dev\n%s\nEOF\nchmod +x node_modules/.bin/holon-ui-dev", fakeHolonUIDev)
	}
	return fmt.Sprintf(`echo 1 >> %q
mkdir -p node_modules/.bin node_modules/demo-pkg
printf '{"name":"demo-pkg","main":"index.js"}\n' > node_modules/demo-pkg/package.json
printf 'module.exports = { val: "PARENT_NM_OK" };\n' > node_modules/demo-pkg/index.js
cat <<'EOF' > node_modules/.bin/holon-serve
%s
EOF
chmod +x node_modules/.bin/holon-serve
%s`, counterFile, fakeHolonServe, page)
}

func getJSON[T any](t *testing.T, url string) T {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: err=%v resp=%v", url, err, resp)
	}
	var out T
	err = json.NewDecoder(resp.Body).Decode(&out)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
	return out
}

func TestSyncSwapFailureIsolationAndEnvReuse(t *testing.T) {
	counter := filepath.Join(t.TempDir(), "npm.log")
	installFakeToolchain(t, map[string]string{"npm": "echo INSTALLED\n" + fakeNPMScript(counter, false)})
	podLog, err := os.Create(filepath.Join(t.TempDir(), "pod.log"))
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	t.Cleanup(func() { os.Stdout = stdout })
	os.Stdout = podLog
	root := shortTempDir(t)
	srv := startSupervisor(t, host.Config{RootDir: root})

	pkg := `{"name":"app","dependencies":{"demo-pkg":"1.0.0"}}`
	arc1, dig1 := makeArchive(t, map[string]tarEntry{
		"package.json":  {content: pkg},
		"server.js":     {content: "// entry\n"},
		"version.json":  {content: `{"version":"v1"}`},
		"exec-only.sh":  {content: "#!/bin/sh\necho hi\n", mode: 0o111},
		"gen/client.ts": {content: "// gen v1\n"},
	}, []string{"gen/client.ts"})

	if code, reply := postSync(t, srv.URL, "", arc1); code != http.StatusOK || reply.Digest != dig1 {
		t.Fatalf("save 1: %d %+v", code, reply)
	}
	type appReply struct {
		Version, Cwd, DepVal string
		PID                  int
		HasPageEnv           bool
	}
	r1 := getJSON[appReply](t, srv.URL+"/hello")
	if r1.Version != "v1" || r1.DepVal != "PARENT_NM_OK" || r1.HasPageEnv {
		t.Fatalf("unexpected v1: %+v", r1)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(filepath.Dir(r1.Cwd)), "server.js")); !os.IsNotExist(err) {
		t.Fatal("user source file leaked into parent node env dir")
	}

	// Idempotent save keeps exact same PID.
	if code, _ := postSync(t, srv.URL, "", arc1); code != http.StatusOK {
		t.Fatalf("idempotent save: %d", code)
	}
	if rIdem := getJSON[appReply](t, srv.URL+"/hello"); rIdem.PID != r1.PID {
		t.Fatalf("idempotent save restarted App: %d != %d", rIdem.PID, r1.PID)
	}

	// Failing save returns 422 and leaves v1 running untouched.
	for _, fail := range []struct{ version, hook, output string }{
		{`{"fail":true}`, "true", "BOOM_START"},
		{`{"version":"v2"}`, "echo BOOM_HOOK; exit 1", "BOOM_HOOK"},
	} {
		arcFail, _ := makeArchive(t, map[string]tarEntry{
			"package.json": {content: pkg}, "server.js": {content: "// entry\n"}, "version.json": {content: fail.version},
			"hooks/pre-deploy": {content: "#!/bin/sh\n" + fail.hook + "\n", mode: 0o755},
		}, nil)
		code, reply := postSync(t, srv.URL, "hook=1", arcFail)
		if code != http.StatusUnprocessableEntity || !strings.Contains(reply.Output, fail.output) || !strings.Contains(reply.Error, "exit status") {
			t.Fatalf("expected 422 %s, got %d %+v", fail.output, code, reply)
		}
		if rAfter := getJSON[appReply](t, srv.URL+"/hello"); rAfter.PID != r1.PID {
			t.Fatalf("save with %s disturbed v1: %+v", fail.output, rAfter)
		}
	}
	if log := mustRead(podLog.Name()); log != "BOOM_HOOK\n" {
		t.Fatalf("pod log = %q, want only what the hook printed", log)
	}

	// Changed Generated + source reuses cached node env; changed package.json installs new env and prunes old.
	arc3, _ := makeArchive(t, map[string]tarEntry{
		"package.json": {content: pkg}, "server.js": {content: "// entry\n"},
		"version.json": {content: `{"version":"v3"}`}, "gen/client.ts": {content: "// gen v3\n"},
	}, []string{"gen/client.ts"})
	if code, reply := postSync(t, srv.URL, "", arc3); code != http.StatusOK {
		t.Fatalf("save 3: %d %+v", code, reply)
	}
	if n := len(strings.Fields(mustRead(counter))); n != 1 {
		t.Fatalf("expected 1 npm install, got %d", n)
	}

	arc4, _ := makeArchive(t, map[string]tarEntry{
		"package.json": {content: `{"name":"app","dependencies":{"demo-pkg":"2.0.0"}}`},
		"server.js":    {content: "// entry\n"}, "version.json": {content: `{"version":"v4"}`},
	}, nil)
	if code, reply := postSync(t, srv.URL, "", arc4); code != http.StatusOK {
		t.Fatalf("save 4: %d %+v", code, reply)
	}
	if n := len(strings.Fields(mustRead(counter))); n != 2 {
		t.Fatalf("expected 2 npm installs, got %d", n)
	}
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if entries, _ := os.ReadDir(filepath.Join(root, "envs")); len(entries) == 1 {
			return
		}
	}
	t.Fatal("expected old env to be pruned after swap")
}

func TestPageHMRAndReadViewGates(t *testing.T) {
	installFakeToolchain(t, map[string]string{"npm": fakeNPMScript(filepath.Join(t.TempDir(), "npm.log"), true)})
	root := shortTempDir(t)
	srv := startSupervisor(t, host.Config{RootDir: root})

	files := map[string]tarEntry{
		"package.json":   {content: `{"name":"ui","scripts":{"build":"vite build"}}`},
		"vite.config.ts": {content: `import ui from "holon-ui/vite"; export default { plugins: [ui()] };`},
		"server.js":      {content: "// entry\n"},
		"version.json":   {content: `{"version":"v1"}`},
		"ui/ui.txt":      {content: "UI_V1"},
	}
	arc1, _ := makeArchive(t, files, nil)
	if code, reply := postSync(t, srv.URL, "page=1&mount=/app/", arc1); code != http.StatusOK {
		t.Fatalf("page save 1: %d %+v", code, reply)
	}

	type appReply struct {
		PID            int
		DistMcpRegular bool
		HasPageEnv     bool
		Body           string
	}
	a1 := getJSON[appReply](t, srv.URL+"/api/fallback")
	if !a1.DistMcpRegular || a1.HasPageEnv {
		t.Fatalf("expected regular dist/mcp/index.html and no page env: %+v", a1)
	}

	// Page-only save updates UI without restarting App.
	files["ui/ui.txt"] = tarEntry{content: "UI_V2"}
	arc2, _ := makeArchive(t, files, nil)
	if code, reply := postSync(t, srv.URL, "page=1&mount=/app/", arc2); code != http.StatusOK {
		t.Fatalf("page-only save: %d %+v", code, reply)
	}
	if got := mustGETText(t, srv.URL+"/ui.txt"); got != "UI_V2" {
		t.Fatalf("got %q, want UI_V2", got)
	}
	if a2 := getJSON[appReply](t, srv.URL+"/api/fallback"); a2.PID != a1.PID {
		t.Fatalf("page-only save restarted App: %d != %d", a2.PID, a1.PID)
	}

	// Transport error from page server returns 502 instead of falling back to App.
	if resp, err := http.Get(srv.URL + "/boom"); err != nil {
		t.Fatalf("GET /boom: %v", err)
	} else {
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("GET /boom status = %d, want 502", resp.StatusCode)
		}
	}

	// Failed app start rolls back mutated page files in nodeEnvDir.
	failFiles := map[string]tarEntry{
		"package.json":   files["package.json"],
		"vite.config.ts": files["vite.config.ts"],
		"server.js":      files["server.js"],
		"version.json":   {content: `{"fail":true}`},
		"ui/ui.txt":      {content: "UI_BROKEN"},
	}
	arcFail, _ := makeArchive(t, failFiles, nil)
	if code, _ := postSync(t, srv.URL, "page=1&mount=/app/", arcFail); code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on failed start, got %d", code)
	}
	if got := mustGETText(t, srv.URL+"/ui.txt"); got != "UI_V2" {
		t.Fatalf("expected page rollback to UI_V2, got %q", got)
	}

	// Table-driven readView gate contract.
	for _, tc := range []struct {
		name, methodHdr, body, wantSub string
	}{
		{"with Mcp-Method header", "resources/read", `{"jsonrpc":"2.0","id":1,"method":"resources/read","params":{"uri":"ui://page?at=42"}}`, `\"at\":\"42\"`},
		{"without Mcp-Method header", "", `{"jsonrpc":"2.0","id":2,"method":"resources/read","params":{"uri":"ui://page?at=99"}}`, `\"at\":\"99\"`},
		{"invalid query -> -32602", "", `{"jsonrpc":"2.0","id":3,"method":"resources/read","params":{"uri":"ui://page?%ZZ"}}`, `-32602`},
		{"page 500 -> sanitized -32603", "", `{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"ui://page?fail=1"}}`, `-32603`},
		{"bare ui://page falls through to App", "", `{"jsonrpc":"2.0","id":5,"method":"resources/read","params":{"uri":"ui://page"}}`, `ui://page`},
		{"tools/call skips in O(1) to App", "tools/call", `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"echo"}}`, `\"tools/call\"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodPost, srv.URL+"/mcp", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			if tc.methodHdr != "" {
				req.Header.Set("Mcp-Method", tc.methodHdr)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if !strings.Contains(string(raw), tc.wantSub) || strings.Contains(string(raw), ".sock") {
				t.Fatalf("reply = %s, want %q (and no .sock leak)", string(raw), tc.wantSub)
			}
		})
	}

	// Disabling page cleans synced UI files from nodeEnvDir.
	if code, reply := postSync(t, srv.URL, "", arc2); code != http.StatusOK {
		t.Fatalf("disable page: %d %+v", code, reply)
	}
	entries, err := os.ReadDir(filepath.Join(root, "envs"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 env dir, got %d (err=%v)", len(entries), err)
	}
	if _, err := os.Stat(filepath.Join(root, "envs", entries[0].Name(), "ui")); !os.IsNotExist(err) {
		t.Fatal("expected synced ui/ cleaned when servesPage became false")
	}
}

func TestGoEmbedAndWorkspacePage(t *testing.T) {
	t.Run("go compile sees dist/mcp/index.html and rolls back on failure", func(t *testing.T) {
		installFakeToolchain(t, map[string]string{
			"npm": fakeNPMScript(filepath.Join(t.TempDir(), "npm.log"), true),
			"go": fmt.Sprintf(`
test -f dist/mcp/index.html || { echo "MISSING_DIST_MCP" >&2; exit 2; }
test ! -f fail.txt || { echo "COMPILE_BOOM" >&2; exit 2; }
out=""
while [ "$#" -gt 0 ]; do
  if [ "$1" = "-o" ]; then out="$2"; shift 2; continue; fi
  shift
done
mkdir -p "$(dirname "$out")"
cat <<'EOF' > "$out"
%s
EOF
chmod +x "$out"`, fakeHolonServe),
		})
		root := shortTempDir(t)
		srv := startSupervisor(t, host.Config{RootDir: root})
		files := map[string]tarEntry{
			"go.mod":         {content: "module example.com/app\n\ngo 1.26\n"},
			"server.go":      {content: "package main\nfunc main(){}\n"},
			"package.json":   {content: `{"name":"ui","scripts":{"build":"vite build"}}`},
			"vite.config.ts": {content: `import ui from "holon-ui/vite"; export default { plugins: [ui()] };`},
			"version.json":   {content: `{"version":"go-v1"}`},
			"ui/ui.txt":      {content: "GO_UI_V1"},
		}
		arc1, _ := makeArchive(t, files, nil)
		if code, reply := postSync(t, srv.URL, "page=1&mount=/app/", arc1); code != http.StatusOK {
			t.Fatalf("go+page save 1: %d %+v", code, reply)
		}
		if got := mustGETText(t, srv.URL+"/ui.txt"); got != "GO_UI_V1" {
			t.Fatalf("got %q, want GO_UI_V1", got)
		}
		files["ui/ui.txt"] = tarEntry{content: "GO_UI_BROKEN"}
		files["fail.txt"] = tarEntry{content: "1"}
		arcFail, _ := makeArchive(t, files, nil)
		if code, reply := postSync(t, srv.URL, "page=1&mount=/app/", arcFail); code != http.StatusUnprocessableEntity || !strings.Contains(reply.Output, "COMPILE_BOOM") {
			t.Fatalf("expected 422 COMPILE_BOOM, got %d %+v", code, reply)
		}
		if got := mustGETText(t, srv.URL+"/ui.txt"); got != "GO_UI_V1" {
			t.Fatalf("expected page rollback to GO_UI_V1, got %q", got)
		}
	})

	t.Run("workspace monorepo installs offline in page dir, shows dist/mcp to the hook, and preserves nested node_modules", func(t *testing.T) {
		installFakeToolchain(t, map[string]string{
			"npm": fakeNPMScript(filepath.Join(t.TempDir(), "npm.log"), true) + `
mkdir -p packages/a/node_modules/ws-dep
printf 'ok' > packages/a/node_modules/ws-dep/marker.txt`,
		})
		root := shortTempDir(t)
		srv := startSupervisor(t, host.Config{RootDir: root})
		files := map[string]tarEntry{
			"package.json":            {content: `{"name":"ws","workspaces":["packages/*"],"scripts":{"build":"vite build"}}`},
			"packages/a/package.json": {content: `{"name":"@ws/a"}`},
			"vite.config.ts":          {content: `import ui from "holon-ui/vite"; export default { plugins: [ui()] };`},
			"server.js":               {content: "// entry\n"},
			"version.json":            {content: `{"version":"ws-v1"}`},
			"ui/ui.txt":               {content: "WS_V1"},
			"hooks/pre-deploy":        {content: "#!/bin/sh\ntest -f dist/mcp/index.html\n", mode: 0o755},
		}
		arc1, _ := makeArchive(t, files, nil)
		if code, reply := postSync(t, srv.URL, "page=1&mount=/app/&hook=1", arc1); code != http.StatusOK {
			t.Fatalf("ws save 1: %d %+v", code, reply)
		}
		entries, err := os.ReadDir(filepath.Join(root, "envs"))
		if err != nil || len(entries) != 1 {
			t.Fatalf("expected 1 env dir, got %d (err=%v)", len(entries), err)
		}
		nestedMarker := filepath.Join(root, "envs", entries[0].Name(), "packages", "a", "node_modules", "ws-dep", "marker.txt")
		if _, err := os.Stat(nestedMarker); err != nil {
			t.Fatalf("expected offline workspace node_modules in page dir: %v", err)
		}
		files["ui/ui.txt"] = tarEntry{content: "WS_V2"}
		arc2, _ := makeArchive(t, files, nil)
		if code, reply := postSync(t, srv.URL, "page=1&mount=/app/", arc2); code != http.StatusOK {
			t.Fatalf("ws save 2: %d %+v", code, reply)
		}
		if _, err := os.Stat(nestedMarker); err != nil {
			t.Fatalf("nested node_modules lost on page sync: %v", err)
		}
		if code, reply := postSync(t, srv.URL, "", arc2); code != http.StatusOK {
			t.Fatalf("ws disable page: %d %+v", code, reply)
		}
		if _, err := os.Stat(nestedMarker); err != nil {
			t.Fatalf("nested node_modules lost on cleanNonPreserved: %v", err)
		}
	})
}

// checkedApp starts a supervisor with a Go toolchain whose go vet runs the file vet of the source, and returns what saves a
// source of that version and runs it.
func checkedApp(t *testing.T) (url string, save func(version, vet string) runtimecontract.SyncReply) {
	installFakeToolchain(t, map[string]string{"go": fmt.Sprintf(`
case "$1" in
vet) exec sh ./vet ;;
list) exit 0 ;;
esac
while [ "$1" != "-o" ]; do shift; done
mkdir -p "$(dirname "$2")"
cat <<'EOF' > "$2"
%s
EOF
chmod +x "$2"`, fakeHolonServe)})
	srv := startSupervisor(t, host.Config{})
	return srv.URL, func(version, vet string) runtimecontract.SyncReply {
		archive, digest := makeArchive(t, map[string]tarEntry{
			"go.mod": {content: "module example.com/app\n\ngo 1.27\n"}, "server.go": {content: "package main\n"},
			"version.json": {content: `{"version":"` + version + `"}`}, "vet": {content: vet},
		}, nil)
		code, reply := postSync(t, srv.URL, "", archive)
		if code != http.StatusOK || reply.Digest != digest {
			t.Errorf("save: %d %+v, want it to run", code, reply)
		}
		return reply
	}
}

func TestSourceThatHolonDeployWouldRefuseRuns(t *testing.T) {
	url, save := checkedApp(t)
	marker := filepath.Join(t.TempDir(), "marker")
	for _, tc := range []struct{ version, vet, reason string }{
		{"wrong", "echo server_test.go:3:9: wrong type; exit 1", "runs, but fails the type check of holon deploy: go vet: exit status 1"},
		{"wrong", "echo server_test.go:3:9: wrong type; exit 1", "runs, but fails the type check of holon deploy: go vet: exit status 1"},
		{"right", "exit 0", ""},
		{"killed once", "mkdir " + marker + " && kill -9 $$; exit 0", "runs, but fails the type check of holon deploy: go vet: signal: killed"},
		{"killed once", "mkdir " + marker + " && kill -9 $$; exit 0", ""},
	} {
		reply := save(tc.version, tc.vet)
		if reply.Error != tc.reason || strings.Contains(reply.Output, "wrong type") != (tc.version == "wrong") {
			t.Errorf("%s: %+v, want %q", tc.version, reply, tc.reason)
		}
		if got := getJSON[struct{ Version string }](t, url+"/"); got.Version != tc.version {
			t.Errorf("%s runs, want %s", got.Version, tc.version)
		}
	}
}

func TestCheckGivesWayToARestart(t *testing.T) {
	url, save := checkedApp(t)
	checking := filepath.Join(t.TempDir(), "checking")
	go func() {
		for range 400 {
			if _, err := os.Stat(checking); err == nil {
				_ = syscall.Kill(getJSON[struct{ PID int }](t, url+"/").PID, syscall.SIGKILL)
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
	}()
	if reply := save("v1", "touch "+checking+"; sleep 60"); reply.Error != "not checked: the check was interrupted" {
		t.Errorf("save: %+v, want it to say that it was not checked", reply)
	}
	getJSON[struct{}](t, url+"/")
}

func TestPythonEnvAndColdStartRestore(t *testing.T) {
	t.Run("python direct UV_PROJECT_ENVIRONMENT", func(t *testing.T) {
		installFakeToolchain(t, map[string]string{"uv": `
mkdir -p "$UV_PROJECT_ENVIRONMENT/bin"
cat <<'EOF' > "$UV_PROJECT_ENVIRONMENT/bin/python"
#!/usr/bin/env node
const http = require("node:http");
const s = http.createServer((req, res) => { res.writeHead(200); res.end(JSON.stringify({ venv: process.env.VIRTUAL_ENV, pyPath: process.env.PYTHONPATH })); });
s.listen(Number(process.env.PORT), process.env.HOST);
process.on("SIGTERM", () => s.close(() => process.exit(0)));
EOF
chmod +x "$UV_PROJECT_ENVIRONMENT/bin/python"`})
		root := shortTempDir(t)
		srv := startSupervisor(t, host.Config{RootDir: root})
		arc, _ := makeArchive(t, map[string]tarEntry{
			"pyproject.toml": {content: "[project]\nname='pyapp'\n"}, "uv.lock": {content: "version = 1\n"},
			"src/pkg.py": {content: "VALUE = 1\n"}, "server.py": {content: "# entry\n"},
		}, nil)
		if code, reply := postSync(t, srv.URL, "", arc); code != http.StatusOK {
			t.Fatalf("python save: %d %+v", code, reply)
		}
		got := getJSON[struct{ Venv, PyPath string }](t, srv.URL+"/")
		if !strings.Contains(got.Venv, filepath.Join(root, "envs", "py-")) || !strings.Contains(got.PyPath, string(filepath.Separator)+"src") {
			t.Fatalf("unexpected python env: %+v", got)
		}
	})

	t.Run("cold-start restore repeats until it works, skips hook and never pushes", func(t *testing.T) {
		failedOnce := filepath.Join(t.TempDir(), "failed-once")
		installFakeToolchain(t, map[string]string{"npm": fmt.Sprintf("test -e %[1]q || { touch %[1]q; exit 1; }\n", failedOnce) +
			fakeNPMScript(filepath.Join(t.TempDir(), "n"), false)})
		hookMarker := filepath.Join(t.TempDir(), "hook-ran")
		arc, dig := makeArchive(t, map[string]tarEntry{
			"package.json": {content: `{"name":"restored"}`}, "server.js": {content: "// entry\n"},
			"version.json":     {content: `{"version":"restored-v1"}`},
			"hooks/pre-deploy": {content: fmt.Sprintf("#!/bin/sh\ntouch %q\n", hookMarker), mode: 0o755},
		}, nil)

		var pushes, fetches atomic.Int32
		lastAttempt := make(chan struct{})
		reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				pushes.Add(1)
				w.WriteHeader(http.StatusForbidden)
				return
			}
			switch r.URL.Path {
			case "/v2/holon/upload/u/app/manifests/sess-1":
				switch n := fetches.Add(1); {
				case n <= 6:
					w.WriteHeader(http.StatusBadGateway)
					return
				case n == 8:
					close(lastAttempt)
				}
				_, _ = fmt.Fprintf(w, `{"layers":[{"digest":%q}],"annotations":{"sh.holon.source.page":"false","sh.holon.source.mount":"/app/"}}`, dig)
			case "/v2/holon/upload/u/app/blobs/" + dig:
				_, _ = w.Write(arc)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer reg.Close()

		cpFile := filepath.Join(t.TempDir(), "checkpoint.json")
		b, _ := json.Marshal(runtimecontract.CheckpointRecord{Registry: reg.URL, Repository: "holon/upload/u/app", Tag: "sess-1", Token: "ro-tok"})
		_ = os.WriteFile(cpFile, b, 0o600)

		srv := startSupervisor(t, host.Config{CheckpointFile: cpFile, RestartDelay: time.Nanosecond})
		select {
		case <-lastAttempt:
		case <-time.After(10 * time.Second):
			t.Fatalf("the restore gave up after %d attempts", fetches.Load())
		}
		if got := getJSON[struct{ Version string }](t, srv.URL+"/"); got.Version != "restored-v1" {
			t.Fatalf("got %q, want restored-v1", got.Version)
		}
		if _, err := os.Stat(hookMarker); !os.IsNotExist(err) || pushes.Load() != 0 {
			t.Fatalf("hook ran or push attempted: pushes=%d", pushes.Load())
		}
		if code, reply := postSync(t, srv.URL, "hook=1", arc); code != http.StatusOK {
			t.Fatalf("hook sync: %d %+v", code, reply)
		}
		if _, err := os.Stat(hookMarker); err != nil {
			t.Fatalf("expected hook on ?hook=1: %v", err)
		}
	})
}

func TestSyncStartsTheEntryThatThePlanNames(t *testing.T) {
	installFakeToolchain(t, map[string]string{"npm": fakeNPMScript(filepath.Join(t.TempDir(), "npm.log"), true) + `
printf '#!/bin/sh\nexec node "$@"\n' > node_modules/.bin/holon-serve`})
	srv := startSupervisor(t, host.Config{})
	const app = `require("node:http").createServer((_, res) => res.end(JSON.stringify(require("node:path").relative(process.cwd(), __filename)))).listen(process.env.PORT, process.env.HOST);`
	files := map[string]tarEntry{
		"package.json":   {content: `{"name":"ui","scripts":{"build":"vite build"}}`},
		"vite.config.ts": {content: `import ui from "holon-ui/vite"; export default { plugins: [ui()] };`},
		"app.js":         {content: app}, "server.js": {content: app}, "tools/main.js": {content: app},
	}
	unnamed, _ := makeArchive(t, files, nil)
	if code, reply := postSync(t, srv.URL, "page=1&mount=/app/", unnamed); code != http.StatusUnprocessableEntity || !strings.Contains(reply.Error, "found app.js and server.js") {
		t.Fatalf("no entry named: %d %+v", code, reply)
	}
	for _, entry := range []string{"server.js", "app.js", "tools/main.js"} {
		files[runtimecontract.SourcePlanPath] = tarEntry{content: fmt.Sprintf(`{"entry":%q}`, entry)}
		archive, _ := makeArchive(t, files, nil)
		if code, reply := postSync(t, srv.URL, "page=1&mount=/app/", archive); code != http.StatusOK {
			t.Fatalf("%s: %d %+v", entry, code, reply)
		}
		if got := getJSON[string](t, srv.URL+"/"); got != entry {
			t.Errorf("%s serves, want %s", got, entry)
		}
	}
}

type restartingApp struct {
	*testing.T
	srv        *httptest.Server
	dir, query string
	page       string // A script the page server runs before it is ready.
}

func newRestartingApp(t *testing.T, cfg host.Config, query string) restartingApp {
	t.Helper()
	installFakeToolchain(t, map[string]string{"npm": fakeNPMScript(filepath.Join(t.TempDir(), "npm.log"), true) + `
printf '#!/bin/sh\nshift\nexec node server.js "$@"\n' > node_modules/.bin/holon-serve
printf '#!/bin/sh\nexec node ui/page.js\n' > node_modules/.bin/holon-ui-dev`})
	srv := startSupervisor(t, cfg)
	srv.Client().Timeout = 10 * time.Second
	return restartingApp{T: t, srv: srv, dir: t.TempDir(), query: query}
}

func (a restartingApp) save(version, script string, want int) runtimecontract.SyncReply {
	a.Helper()
	signals := fmt.Sprintf(`const dir = %q, signal = name => fs.writeFileSync(dir + "/" + name, "");
const wait = name => { while (!fs.existsSync(dir + "/" + name)) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5); };
`, a.dir)
	server := fmt.Sprintf(`const fs = require("node:fs"), http = require("node:http");
%s
fs.appendFileSync(dir + "/starts", "x");
if (fs.existsSync(dir + "/fail")) process.exit(2);
const server = http.createServer((_, res) => res.end([%q, ...process.argv.slice(2), process.pid].join(" ")));
const start = () => fs.existsSync(dir + "/hang") ? setTimeout(start, 10) : server.listen(process.env.PORT, process.env.HOST);
%s
start();
`, signals, version, script)
	archive, _ := makeArchive(a.T, map[string]tarEntry{
		"package.json":   {content: `{"name":"ui","scripts":{"build":"vite build"}}`},
		"vite.config.ts": {content: `import ui from "holon-ui/vite"; export default { plugins: [ui()] };`},
		"server.js":      {content: server},
		"ui/ui.txt":      {content: version},
		"ui/page.js":     {content: fakeHolonUIDev + signals + a.page},
	}, nil)
	code, reply := postSync(a.T, a.srv.URL, a.query, archive)
	if code != want {
		a.Fatalf("save %s: %d %+v, want %d", version, code, reply, want)
	}
	return reply
}

func (a restartingApp) set(name string) {
	a.Helper()
	if err := os.WriteFile(filepath.Join(a.dir, name), nil, 0o600); err != nil {
		a.Fatal(err)
	}
}

func (a restartingApp) clear(name string) { _ = os.Remove(filepath.Join(a.dir, name)) }
func (a restartingApp) starts() int       { return len(mustRead(filepath.Join(a.dir, "starts"))) }

func (a restartingApp) get(path string) string {
	req, err := http.NewRequestWithContext(a.Context(), http.MethodGet, a.srv.URL+path, nil)
	if err != nil {
		return err.Error()
	}
	resp, err := a.srv.Client().Do(req)
	if err != nil {
		return err.Error()
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return fmt.Sprintf("%d %q %s", resp.StatusCode, resp.Header.Get("Retry-After"), bytes.TrimSpace(body))
}

func (a restartingApp) eventually(what string, met func() bool) {
	a.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if met() {
			return
		}
	}
	a.Fatalf("%s: %d starts, reply %s", what, a.starts(), a.get("/"))
}

func (a restartingApp) serves(version, previous string) (reply string) {
	a.Helper()
	a.eventually(version+" serves", func() bool {
		if reply = a.get("/"); strings.HasPrefix(reply, "503") {
			a.Fatalf("a request did not wait for %s: %s", version, reply)
		}
		return reply != previous && strings.HasPrefix(reply, `200 "" `+version+" ")
	})
	return reply
}

func (a restartingApp) kill(serving string) {
	a.Helper()
	pid, err := strconv.Atoi(serving[strings.LastIndexByte(serving, ' ')+1:])
	if err == nil {
		err = syscall.Kill(pid, syscall.SIGKILL)
	}
	if err != nil {
		a.Fatalf("kill %s: %v", serving, err)
	}
}

func (a restartingApp) hangRestart(serving string) {
	a.Helper()
	starts := a.starts()
	a.set("hang")
	a.kill(serving)
	a.eventually("the restart hangs", func() bool { return a.starts() == starts+1 })
}

func TestAppRestartsAfterExit(t *testing.T) {
	const restarting, down = `503 "1" Application restarting`, `503 "" Not running until the next save`
	t.Run("requests wait for a restart, and a sync cuts short a hanging one or its backoff", func(t *testing.T) {
		a := newRestartingApp(t, host.Config{RestartDelay: time.Minute, RestartReset: time.Minute}, "page=1&mount=/app/")
		if reply := a.get("/"); reply != down {
			t.Fatalf("before the first save: %s", reply)
		}
		a.save("v1", "", http.StatusOK)
		first := a.serves("v1", "")

		gone := filepath.Join(a.dir, "gone")
		waited := make(chan string, 2)
		go func() { waited <- a.get("/?until=" + gone) }()
		a.eventually("request at page server", func() bool { _, err := os.Stat(gone + ".in"); return err == nil })
		a.hangRestart(first)
		a.set("gone")
		go func() { waited <- a.get("/") }()
		select {
		case reply := <-waited:
			t.Fatalf("a request did not wait for the restart: %s", reply)
		case <-time.After(40 * time.Millisecond):
		}
		a.clear("hang")
		restarted := <-waited
		if other := <-waited; restarted != other || restarted == first || !strings.HasPrefix(restarted, `200 "" v1 `) {
			t.Fatalf("the requests that waited got %s and %s", restarted, other)
		}

		a.kill(restarted)
		a.eventually("the restart is scheduled", func() bool { return a.get("/") == restarting })
		a.save("v2", "", http.StatusOK)
		second := a.serves("v2", "")

		a.hangRestart(second)
		a.save("v3", "process.exit(2);", http.StatusUnprocessableEntity)
		a.clear("hang")
		third := a.serves("v2", second)
		if page := a.get("/ui.txt"); page != `200 "" v2` {
			t.Fatalf("the page is %q after a failed save", page)
		}

		a.save("v4", "", http.StatusOK)
		fourth := a.serves("v4", third)
		a.hangRestart(fourth)
		if code, _ := postSync(t, a.srv.URL, "", []byte("not an archive")); code != http.StatusBadRequest {
			t.Fatalf("the refused save got %d", code)
		}
		a.clear("hang")
		a.serves("v4", fourth)
	})

	t.Run("a sync cuts short the backoff of a failed boot restore", func(t *testing.T) {
		a := newRestartingApp(t, host.Config{CheckpointFile: filepath.Join(t.TempDir(), "missing"), RestartDelay: time.Hour}, "")
		if reply := a.get("/"); reply != restarting {
			t.Fatalf("between attempts: %s", reply)
		}
		a.save("v1", "", http.StatusOK)
		a.serves("v1", "")
	})

	t.Run("staying up resets the backoff, and every start gets the arguments", func(t *testing.T) {
		a := newRestartingApp(t, host.Config{AppArgs: []string{"--workspace=legal"}, RestartDelay: time.Minute, RestartReset: time.Nanosecond}, "")
		a.save("v1", "", http.StatusOK)
		serving := a.serves("v1 --workspace=legal", "")
		a.kill(serving)
		serving = a.serves("v1 --workspace=legal", serving)
		a.kill(serving)
		a.serves("v1 --workspace=legal", serving)
	})

	for name, script := range map[string]string{
		"exits once it runs":   `server.on("connection", () => process.exit(1));`,
		"exits before it runs": "",
	} {
		t.Run("an app that "+name+" stays down after five restarts until a save", func(t *testing.T) {
			a := newRestartingApp(t, host.Config{RestartDelay: 5 * time.Millisecond, RestartReset: time.Minute}, "")
			a.save("v1", script, http.StatusOK)
			if script == "" {
				serving := a.serves("v1", "")
				a.set("fail")
				a.kill(serving)
			}
			a.eventually("the app is down", func() bool { return a.get("/") == down })
			time.Sleep(150 * time.Millisecond)
			if starts := a.starts(); starts != 6 {
				t.Fatalf("%d starts, want the first and five restarts", starts)
			}
			a.clear("fail")
			a.save("v2", "", http.StatusOK)
			a.serves("v2", "")
		})
	}
}

func TestParallelAppAndPageStart(t *testing.T) {
	a := newRestartingApp(t, host.Config{}, "page=1&mount=/app/")
	a.page = `signal("page"); wait("app");`
	a.save("v1", `signal("app"); wait("page");`, http.StatusOK)
	live := a.serves("v1", "")

	const (
		track = `fs.appendFileSync(dir + "/pids", process.pid + " " + require("node:child_process").spawn("sleep", ["60"]).pid + " ");`
		hang  = `console.error("noise"); signal("page"); wait("never");`
		fail  = `console.error("boom"); process.exit(1);`
	)
	for _, tc := range []struct{ name, app, page, output string }{
		{"the page fails once the app is ready", `server.on("connection", () => signal("app"));`, `wait("app");` + fail, "boom\n"},
		{"the app fails once the page is ready", `wait("page");` + fail, `ctrl.on("connection", () => signal("page"));`, "boom\n"},
		{"the app fails while the page starts", `wait("page");` + fail, hang, "boom\n"},
		{"the app exits once ready while the page starts", `server.on("connection", () => { wait("page"); process.exit(1); });`, hang, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := a
			a.T, a.dir, a.query, a.page = t, t.TempDir(), "page=1&mount=/v2/", track+tc.page
			reply := a.save("v2", track+tc.app, http.StatusUnprocessableEntity)
			if !strings.Contains(reply.Error, "exit status 1") || reply.Output != tc.output {
				t.Fatalf("the save failed with %+v, want exit status 1 and output %q", reply, tc.output)
			}
			pids := strings.Fields(mustRead(filepath.Join(a.dir, "pids")))
			if len(pids) != 4 {
				t.Fatalf("started %q, want the app, the page and a child of each", pids)
			}
			a.eventually("every process is stopped", func() bool {
				return !slices.ContainsFunc(pids, func(pid string) bool { n, _ := strconv.Atoi(pid); return syscall.Kill(n, 0) == nil })
			})
			if app, page := a.get("/"), a.get("/ui.txt"); app != live || page != `200 "" v1` {
				t.Fatalf("after the failed save the app is %s and the page is %s", app, page)
			}
		})
	}
}

func TestSecurityValidation(t *testing.T) {
	srv := startSupervisor(t, host.Config{})

	for _, raw := range []string{"//mcp", "/./mcp", "/a/../b", "/%2fsecret", "/a%5cb"} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/", nil)
		req.URL.Opaque = raw
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("path %q -> %d, want 400", raw, resp.StatusCode)
		}
	}

	for _, tc := range []struct {
		name  string
		files map[string]tarEntry
	}{
		{"escaping symlink", map[string]tarEntry{"escape": {symlink: "../../etc/passwd"}}},
		{"dangling escaping symlink", map[string]tarEntry{"escape": {symlink: "missing/../../etc/passwd"}}},
		{"chained dangling escaping symlink", map[string]tarEntry{"a/b": {symlink: ".."}, "c": {symlink: "a/b"}, "d": {symlink: "c/missing/../../etc/passwd"}}},
		{"dangling symlink hop overflow", map[string]tarEntry{"s0": {symlink: "missing/.."}, "s1": {symlink: "s0/s0"}, "s2": {symlink: "s1/s1"}, "s3": {symlink: "s2/s2"}, "s4": {symlink: "s3/s3"}, "s5": {symlink: "s4/s4"}}},
		{"symlink through directory alias", map[string]tarEntry{"loop": {symlink: "."}, "loop/evil": {symlink: "other"}}},
		{"symlink cycle", map[string]tarEntry{"a": {symlink: "b"}, "b": {symlink: "a"}}},
		{"reserved .gen", map[string]tarEntry{".gen/evil": {content: "x"}}},
		{"root whiteout", map[string]tarEntry{".wh.secret": {content: "x"}}},
		{"nested whiteout", map[string]tarEntry{"dir/.wh..wh..opq": {content: ""}}},
	} {
		arc, _ := makeArchive(t, tc.files, nil)
		if code, _ := postSync(t, srv.URL, "", arc); code != http.StatusBadRequest {
			t.Fatalf("%s -> %d, want 400", tc.name, code)
		}
	}

	enc, _ := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	defer func() { _ = enc.Close() }()
	var metaHdr, okTar bytes.Buffer
	_ = tar.NewWriter(&metaHdr).WriteHeader(&tar.Header{Name: ".", Typeflag: tar.TypeReg, Mode: 0o644, Size: 65 * 4 << 20})
	okFiles := map[string]tarEntry{
		"foo.wh.bar": {content: "ok"},
		"x/y/z":      {content: "ok"},
		"deep":       {symlink: "x/y"},
		"link":       {symlink: "deep/../../foo.wh.bar"},
		"dangling":   {symlink: "deep/../../missing"},
		"chain0":     {symlink: "foo.wh.bar"},
	}
	for i := 1; i <= 7; i++ {
		okFiles[fmt.Sprintf("chain%d", i)] = tarEntry{symlink: fmt.Sprintf("chain%d", i-1)}
	}
	deepTarget := strings.Repeat("a/", 450) + "x"
	for i := range 256 {
		okFiles[fmt.Sprintf("leaf%d", i)] = tarEntry{symlink: deepTarget}
	}
	writeTar(t, &okTar, okFiles, nil)

	bigLinkArc, _ := makeArchive(t, map[string]tarEntry{"big": {symlink: strings.Repeat("a", 4096)}}, nil)
	zeros := make([]byte, 4<<20)
	zeroBomb := bytes.Repeat(enc.EncodeAll(zeros, nil), 65)
	for _, tc := range []struct {
		name, wantErr string
		body          io.Reader
	}{
		{"oversized symlink target", "disallowed symlink target", bytes.NewReader(bigLinkArc)},
		{"metadata bomb", "archive exceeds 256 MiB limit", bytes.NewReader(append(enc.EncodeAll(metaHdr.Bytes(), nil), zeroBomb...))},
		{"trailing zstd bomb", "archive exceeds 256 MiB limit", bytes.NewReader(append(enc.EncodeAll(okTar.Bytes(), nil), zeroBomb...))},
		// RFC 8878 §3.1.1.1.2: 128 MiB window descriptor (0x88) + empty last raw block.
		{"oversized zstd window", "window size exceeded", bytes.NewReader([]byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x88, 0x01, 0x00, 0x00})},
		// RFC 8878 §3.1.2: 257 MiB + 1 byte skippable frame exceeds compressed byte cap.
		{"oversized compressed frame", "archive exceeds 256 MiB limit", io.MultiReader(bytes.NewReader([]byte{0x50, 0x2A, 0x4D, 0x18, 0xf9, 0xff, 0x0f, 0x10}), io.LimitReader(zeroReader{}, 257<<20-7))},
	} {
		if code, reply := postSyncReader(t, srv.URL, "", tc.body); code != http.StatusBadRequest || !strings.Contains(reply.Error, tc.wantErr) {
			t.Fatalf("%s -> %d %+v, want 400 containing %q", tc.name, code, reply, tc.wantErr)
		}
	}

	// Valid archive with mid-name ".wh.", confined symlinks through a directory symlink,
	// and trailing tar padding still computes exact digest after pooled decoder errors.
	validPadded := enc.EncodeAll(append(okTar.Bytes(), zeros[:10<<10]...), nil)
	sum := sha256.Sum256(validPadded)
	if code, reply := postSync(t, srv.URL, "", validPadded); code != http.StatusUnprocessableEntity || reply.Digest != "sha256:"+hex.EncodeToString(sum[:]) {
		t.Fatalf("valid padded archive -> %d %+v, want 422 with digest %x", code, reply, sum)
	}

	req, _ := http.NewRequest(http.MethodPost, srv.URL+runtimecontract.SyncPath, strings.NewReader("x"))
	req.Header.Set("Content-Type", "application/json")
	resp, _ := http.DefaultClient.Do(req)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("wrong Content-Type -> %d, want 415", resp.StatusCode)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }

func mustRead(p string) string { b, _ := os.ReadFile(p); return string(b) }

func mustGETText(t *testing.T, u string) string {
	t.Helper()
	r, err := http.Get(u)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(r.Body)
	_ = r.Body.Close()
	return string(b)
}
