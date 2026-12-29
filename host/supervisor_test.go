package host_test

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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

func makeArchive(t *testing.T, files map[string]tarEntry, generated []string) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	enc, _ := zstd.NewWriter(&buf, zstd.WithEncoderConcurrency(1))
	tw := tar.NewWriter(enc)
	if len(generated) > 0 {
		b, _ := json.Marshal(runtimecontract.SourcePlan{Generated: generated})
		_ = tw.WriteHeader(&tar.Header{Name: runtimecontract.SourcePlanPath, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(b))})
		_, _ = tw.Write(b)
	}
	for name, e := range files {
		mode := e.mode
		if mode == 0 {
			mode = 0o644
		}
		if e.symlink != "" {
			_ = tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeSymlink, Mode: 0o777, Linkname: e.symlink})
		} else {
			_ = tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: mode, Size: int64(len(e.content))})
			_, _ = tw.Write([]byte(e.content))
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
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
	u := baseURL + runtimecontract.SyncPath
	if query != "" {
		u += "?" + query
	}
	req, _ := http.NewRequest(http.MethodPost, u, bytes.NewReader(body))
	req.Header.Set(protocol.HeaderContentType, runtimecontract.SourceMediaType)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST sync: %v", err)
	}
	defer resp.Body.Close()
	var reply runtimecontract.SyncReply
	_ = json.NewDecoder(resp.Body).Decode(&reply)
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
  res.writeHead(404); res.end();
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
	defer resp.Body.Close()
	var out T
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
	return out
}

func TestSyncSwapFailureIsolationAndEnvReuse(t *testing.T) {
	counter := filepath.Join(t.TempDir(), "npm.log")
	installFakeToolchain(t, map[string]string{"npm": fakeNPMScript(counter, false)})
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
	arcFail, _ := makeArchive(t, map[string]tarEntry{
		"package.json": {content: pkg}, "server.js": {content: "// entry\n"}, "version.json": {content: `{"fail":true}`},
	}, nil)
	if code, reply := postSync(t, srv.URL, "", arcFail); code != http.StatusUnprocessableEntity || !strings.Contains(reply.Output, "BOOM_START") {
		t.Fatalf("expected 422 BOOM_START, got %d %+v", code, reply)
	}
	if rAfter := getJSON[appReply](t, srv.URL+"/hello"); rAfter.PID != r1.PID {
		t.Fatalf("failed save disturbed v1: %+v", rAfter)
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

	t.Run("workspace monorepo installs offline in page dir and preserves nested node_modules", func(t *testing.T) {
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
		}
		arc1, _ := makeArchive(t, files, nil)
		if code, reply := postSync(t, srv.URL, "page=1&mount=/app/", arc1); code != http.StatusOK {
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

func TestPythonEnvAndColdStartRestore(t *testing.T) {
	t.Run("python direct UV_PROJECT_ENVIRONMENT", func(t *testing.T) {
		installFakeToolchain(t, map[string]string{"uv": `
mkdir -p "$UV_PROJECT_ENVIRONMENT/bin"
cat <<'EOF' > "$UV_PROJECT_ENVIRONMENT/bin/python"
#!/usr/bin/env node
if (process.argv.includes("--zygote")) process.exit(2);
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

	t.Run("cold-start restore skips hook and never pushes", func(t *testing.T) {
		installFakeToolchain(t, map[string]string{"npm": fakeNPMScript(filepath.Join(t.TempDir(), "n"), false)})
		hookMarker := filepath.Join(t.TempDir(), "hook-ran")
		arc, dig := makeArchive(t, map[string]tarEntry{
			"package.json": {content: `{"name":"restored"}`}, "server.js": {content: "// entry\n"},
			"version.json":     {content: `{"version":"restored-v1"}`},
			"hooks/pre-deploy": {content: fmt.Sprintf("#!/bin/sh\ntouch %q\n", hookMarker), mode: 0o755},
		}, nil)

		var pushes atomic.Int32
		reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				pushes.Add(1)
				w.WriteHeader(http.StatusForbidden)
				return
			}
			switch r.URL.Path {
			case "/v2/holon/upload/u/app/manifests/sess-1":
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

		srv := startSupervisor(t, host.Config{CheckpointFile: cpFile})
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
		{"symlink cycle", map[string]tarEntry{"a": {symlink: "b"}, "b": {symlink: "a"}}},
		{"reserved .gen", map[string]tarEntry{".gen/evil": {content: "x"}}},
	} {
		arc, _ := makeArchive(t, tc.files, nil)
		if code, _ := postSync(t, srv.URL, "", arc); code != http.StatusBadRequest {
			t.Fatalf("%s -> %d, want 400", tc.name, code)
		}
	}

	req, _ := http.NewRequest(http.MethodPost, srv.URL+runtimecontract.SyncPath, strings.NewReader("x"))
	req.Header.Set("Content-Type", "application/json")
	resp, _ := http.DefaultClient.Do(req)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("wrong Content-Type -> %d, want 415", resp.StatusCode)
	}
}

func TestParallelAppAndPageStart(t *testing.T) {
	const parallelBin = `#!/usr/bin/env node
const http = require("node:http"), fs = require("node:fs"), path = require("node:path"), cp = require("node:child_process");
const role = path.basename(process.argv[1]) === "holon-ui-dev" ? "page" : "app";
const cfg = JSON.parse(fs.readFileSync(path.join(process.cwd(), "plan.json"), "utf8"))[role];
const put = (p, s) => { if (!p) return; fs.writeFileSync(p + ".tmp", s); fs.renameSync(p + ".tmp", p); };
if (cfg.say) process.stderr.write(cfg.say + "\n");
let pids = String(process.pid);
if (cfg.grandchild) {
  const child = cp.spawn(process.execPath, ["-e", 'process.on("SIGTERM",()=>{});setInterval(()=>{},60000)'], { stdio: "ignore" });
  pids += " " + child.pid;
}
put(cfg.pidFile, pids);
put(cfg.touch, "1");
function run() {
  if (cfg.wait && !fs.existsSync(cfg.wait)) { setTimeout(run, 5); return; }
  if (cfg.fail) process.exit(1);
  if (cfg.hang) { setInterval(() => {}, 60000); return; }
  if (role === "page") {
    fs.mkdirSync(path.join(process.cwd(), "dist", "mcp"), { recursive: true });
    fs.writeFileSync(path.join(process.cwd(), "dist", "mcp", "index.html"), "<html>view</html>");
    const { HOST, PORT, HOLON_PAGE_BASE: base, HOLON_PAGE_SOCKET: sock } = process.env;
    const web = http.createServer((req, res) => {
      if (req.url === base + "ui.txt" || req.url === "/ui.txt") {
        res.writeHead(200); res.end(fs.readFileSync(path.join(process.cwd(), "ui", "ui.txt"), "utf8")); return;
      }
      res.writeHead(404); res.end();
    });
    const ctrl = http.createServer((req, res) => { req.resume(); res.writeHead(204); res.end(); });
    web.listen(Number(PORT), HOST, () => { try { fs.unlinkSync(sock); } catch {} ctrl.listen(sock, () => put(cfg.ready, "1")); });
    process.on("SIGTERM", () => { ctrl.close(); web.close(() => process.exit(0)); });
    return;
  }
  const distMcp = path.join(process.cwd(), "dist", "mcp", "index.html");
  const server = http.createServer((req, res) => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ pid: process.pid, distMcp: fs.existsSync(distMcp) }));
  });
  server.listen(Number(process.env.PORT), process.env.HOST, () => {
    put(cfg.ready, "1");
    if (cfg.exitAfter) {
      const poll = () => fs.existsSync(cfg.exitAfter) ? process.exit(1) : setTimeout(poll, 5);
      poll();
    }
  });
  process.on("SIGTERM", () => server.close(() => process.exit(0)));
}
run();
`
	installFakeToolchain(t, map[string]string{"npm": fmt.Sprintf(`mkdir -p node_modules/.bin
cat <<'EOF' > node_modules/.bin/holon-serve
%s
EOF
chmod +x node_modules/.bin/holon-serve
ln -sf holon-serve node_modules/.bin/holon-ui-dev`, parallelBin)})

	srv := startSupervisor(t, host.Config{RootDir: shortTempDir(t)})
	type rolePlan struct {
		Touch      string `json:"touch,omitempty"`
		Wait       string `json:"wait,omitempty"`
		Ready      string `json:"ready,omitempty"`
		ExitAfter  string `json:"exitAfter,omitempty"`
		PIDFile    string `json:"pidFile,omitempty"`
		Say        string `json:"say,omitempty"`
		Grandchild bool   `json:"grandchild,omitempty"`
		Fail       bool   `json:"fail,omitempty"`
		Hang       bool   `json:"hang,omitempty"`
	}
	syncPlan := func(mount, ui string, app, page rolePlan) (int, runtimecontract.SyncReply) {
		t.Helper()
		b, _ := json.Marshal(map[string]rolePlan{"app": app, "page": page})
		arc, _ := makeArchive(t, map[string]tarEntry{
			"package.json":   {content: `{"name":"ui","scripts":{"build":"vite build"}}`},
			"vite.config.ts": {content: `import ui from "holon-ui/vite"; export default { plugins: [ui()] };`},
			"server.js":      {content: "// entry\n"},
			"ui/ui.txt":      {content: ui},
			"plan.json":      {content: string(b)},
		}, nil)
		return postSync(t, srv.URL, "page=1&mount="+mount, arc)
	}

	barDir := t.TempDir()
	appHit, pageHit := filepath.Join(barDir, "app"), filepath.Join(barDir, "page")
	if code, reply := syncPlan("/app/", "UI_V1", rolePlan{Touch: appHit, Wait: pageHit}, rolePlan{Touch: pageHit, Wait: appHit}); code != http.StatusOK {
		t.Fatalf("parallel rendezvous sync: %d %+v", code, reply)
	}
	v1 := getJSON[struct {
		PID     int
		DistMcp bool
	}](t, srv.URL+"/api/hello")
	if !v1.DistMcp {
		t.Fatalf("dist/mcp missing after parallel start: %+v", v1)
	}
	if got := mustGETText(t, srv.URL+"/ui.txt"); got != "UI_V1" {
		t.Fatalf("initial page = %q, want UI_V1", got)
	}

	for _, tc := range []struct {
		name      string
		build     func(dir string) (app, page rolePlan, pidFile string)
		wantOut   string
		forbidOut string
	}{
		{
			name: "page fails after app ready",
			build: func(dir string) (rolePlan, rolePlan, string) {
				ready, pids := filepath.Join(dir, "app.ready"), filepath.Join(dir, "app.pids")
				return rolePlan{Ready: ready, PIDFile: pids, Say: "app-chatter", Grandchild: true},
					rolePlan{Wait: ready, Say: "page-boom", Fail: true},
					pids
			},
			wantOut: "page-boom", forbidOut: "app-chatter",
		},
		{
			name: "app fails after page ready",
			build: func(dir string) (rolePlan, rolePlan, string) {
				ready, pids := filepath.Join(dir, "page.ready"), filepath.Join(dir, "page.pids")
				return rolePlan{Wait: ready, Say: "app-boom", Fail: true},
					rolePlan{Ready: ready, PIDFile: pids, Say: "page-chatter", Grandchild: true},
					pids
			},
			wantOut: "app-boom", forbidOut: "page-chatter",
		},
		{
			name: "app fails while page starts",
			build: func(dir string) (rolePlan, rolePlan, string) {
				started, pids := filepath.Join(dir, "page.started"), filepath.Join(dir, "page.pids")
				return rolePlan{Wait: started, Say: "app-fast-fail", Fail: true},
					rolePlan{Touch: started, PIDFile: pids, Say: "page-chatter", Grandchild: true, Hang: true},
					pids
			},
			wantOut: "app-fast-fail", forbidOut: "page-chatter",
		},
		{
			name: "app exits after ready while page starts",
			build: func(dir string) (rolePlan, rolePlan, string) {
				started, pids := filepath.Join(dir, "page.started"), filepath.Join(dir, "page.pids")
				return rolePlan{ExitAfter: started},
					rolePlan{Touch: started, PIDFile: pids, Say: "page-chatter", Grandchild: true, Hang: true},
					pids
			},
			wantOut: "", forbidOut: "page-chatter",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, page, pidFile := tc.build(t.TempDir())
			code, reply := syncPlan("/v2/", "UI_BROKEN", app, page)
			if code != http.StatusUnprocessableEntity {
				t.Fatalf("status = %d, want 422 (%+v)", code, reply)
			}
			if !strings.Contains(reply.Output, tc.wantOut) || strings.Contains(reply.Output, tc.forbidOut) {
				t.Fatalf("output = %q, want %q and not %q", reply.Output, tc.wantOut, tc.forbidOut)
			}
			fields := strings.Fields(mustRead(pidFile))
			if len(fields) != 2 {
				t.Fatalf("expected sibling + grandchild pids in %s, got %q", pidFile, fields)
			}
			for _, f := range fields {
				pid, _ := strconv.Atoi(f)
				dead := false
				for deadline := time.Now().Add(2 * time.Second); pid > 0 && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					if syscall.Kill(pid, 0) != nil {
						dead = true
						break
					}
				}
				if !dead {
					t.Fatalf("leaked process pid %d after failed parallel sync", pid)
				}
			}
			if cur := getJSON[struct{ PID int }](t, srv.URL+"/api/hello"); cur.PID != v1.PID {
				t.Fatalf("live app disturbed: got pid %d, want %d", cur.PID, v1.PID)
			}
			if got := mustGETText(t, srv.URL+"/ui.txt"); got != "UI_V1" {
				t.Fatalf("live page disturbed: got %q, want UI_V1", got)
			}
		})
	}
}

func waitUntil(t *testing.T, msg string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal(msg)
}

func waitPIDDead(t *testing.T, pid int) {
	t.Helper()
	waitUntil(t, fmt.Sprintf("leaked process pid %d", pid), func() bool { return pid > 0 && syscall.Kill(pid, 0) != nil })
}

func TestPythonZygote(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("linux pidfd required")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}

	const fakePy = `#!/usr/bin/env python3
import http.server, importlib, json, os, signal, socket, subprocess, sys, time
from pathlib import Path

def put(p, s):
    if p:
        Path(p + ".tmp").write_text(s); os.replace(p + ".tmp", p)

def wait_for(p, sec):
    dl = time.monotonic() + sec
    while p and not os.path.exists(p) and time.monotonic() < dl: time.sleep(0.005)

def serve_entry():
    cfg = json.loads(Path("plan.json").read_text())
    mode = cfg.get("mode", "serve")
    if mode == "crash":
        put(cfg.get("touch"), "1"); wait_for(cfg.get("wait"), 2.0)
        sys.stderr.write(cfg.get("say", "boom\n")); sys.stderr.flush(); os._exit(1)
    if mode == "hang":
        gc = subprocess.Popen([sys.executable, "-c", "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"])
        put(cfg.get("pidFile"), f"{os.getpid()} {gc.pid}"); time.sleep(60); os._exit(0)
    import helper
    val = helper.VAL
    def on_term(*_):
        if s := cfg.get("onTermSay"): sys.stderr.write(s); sys.stderr.flush()
        put(cfg.get("onTermMark"), "1")
        if w := cfg.get("onTermWait"):
            wait_for(w, 0.15); sys.stderr.write("old-drain-2\n"); sys.stderr.flush()
        os._exit(0)
    signal.signal(signal.SIGTERM, on_term)
    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"val": val, "pid": os.getpid(), "ppid": os.getppid(), "cwd": os.getcwd(), "pyPath": os.environ.get("PYTHONPATH", "")}).encode()
            self.send_response(200); self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
        def log_message(self, *a): pass
    http.server.HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), H).serve_forever()

if "--zygote" not in sys.argv:
    serve_entry(); sys.exit(0)
if (Path(sys.argv[0]).resolve().parent.parent / "legacy").exists():
    if p := os.environ.get("PROBE_LOG"): open(p, "a").write("1\n")
    sys.exit(2)
sock_path = sys.argv[sys.argv.index("--zygote") + 1]
if p := os.environ.get("ZYGOTE_LOG"): open(p, "a").write(f"{os.getpid()}\n")
in_handoff = False
def reap(*_):
    if not in_handoff:
        try:
            while os.waitpid(-1, os.WNOHANG)[0] > 0: pass
        except ChildProcessError: pass
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
signal.signal(signal.SIGCHLD, reap)
srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(sock_path); srv.listen(16)
try:
    while True:
        conn, _ = srv.accept()
        with conn:
            raw, fds, _, _ = socket.recv_fds(conn, 65536, 2)
            if not raw:
                for fd in fds: os.close(fd)
                continue
            req = json.loads(raw)
            if (Path(req["cwd"]) / "badpid").exists():
                for fd in fds: os.close(fd)
                conn.sendall(b"999999999\n"); conn.recv(1); continue
            in_handoff = True
            try:
                pid = os.fork()
                if pid == 0:
                    srv.close(); conn.close(); os.setpgrp()
                    signal.signal(signal.SIGTERM, signal.SIG_DFL); signal.signal(signal.SIGCHLD, signal.SIG_DFL)
                    for tgt, fd in enumerate(fds[:2], 1): os.dup2(fd, tgt)
                    for fd in set(fds) - {1, 2}: os.close(fd)
                    os.environ.update(req.get("env") or {}); os.chdir(req["cwd"])
                    if pp := (req.get("env") or {}).get("PYTHONPATH"):
                        sys.path[0:0] = [p for p in pp.split(os.pathsep) if p]
                    importlib.invalidate_caches()
                    try: serve_entry()
                    except BaseException:
                        import traceback; traceback.print_exc(); sys.stderr.flush(); os._exit(1)
            finally:
                for fd in fds: os.close(fd)
            acked = False
            try:
                try: os.setpgid(pid, pid)
                except OSError: pass
                conn.sendall(f"{pid}\n".encode()); acked = conn.recv(1) == b"\x01"
            finally:
                if not acked:
                    try: os.killpg(pid, signal.SIGKILL)
                    except OSError: pass
                in_handoff = False; reap()
finally:
    srv.close()
    try: os.unlink(sock_path)
    except OSError: pass
`
	installPyToolchain := func(t *testing.T, zygoteLog, probeLog string) {
		t.Helper()
		t.Setenv("ZYGOTE_LOG", zygoteLog)
		t.Setenv("PROBE_LOG", probeLog)
		installFakeToolchain(t, map[string]string{"uv": fmt.Sprintf(`mkdir -p "$UV_PROJECT_ENVIRONMENT/bin"
grep -q 'legacy = true' pyproject.toml && touch "$UV_PROJECT_ENVIRONMENT/legacy"
cat <<'EOF' > "$UV_PROJECT_ENVIRONMENT/bin/python"
%s
EOF
chmod +x "$UV_PROJECT_ENVIRONMENT/bin/python"`, fakePy)})
	}

	type pyReply struct {
		Val    string `json:"val"`
		PID    int    `json:"pid"`
		PPID   int    `json:"ppid"`
		CWD    string `json:"cwd"`
		PyPath string `json:"pyPath"`
	}
	pyArchive := func(t *testing.T, lock, pyproj, val string, plan map[string]any, extra map[string]tarEntry) []byte {
		t.Helper()
		b, _ := json.Marshal(plan)
		files := map[string]tarEntry{
			"pyproject.toml": {content: pyproj}, "uv.lock": {content: lock},
			"server.py": {content: "# entry\n"}, "src/helper.py": {content: fmt.Sprintf("VAL = %q\n", val)},
			"plan.json": {content: string(b)},
		}
		for k, v := range extra {
			files[k] = v
		}
		arc, _ := makeArchive(t, files, nil)
		return arc
	}
	mustSyncPy := func(t *testing.T, url, lock, pyproj, val string, plan map[string]any) pyReply {
		t.Helper()
		if code, reply := postSync(t, url, "", pyArchive(t, lock, pyproj, val, plan, nil)); code != http.StatusOK {
			t.Fatalf("sync %s: %d %+v", val, code, reply)
		}
		return getJSON[pyReply](t, url+"/")
	}

	t.Run("warm reuse, overlap isolation, pidfd tracking, cancel, and env swap", func(t *testing.T) {
		zLog := filepath.Join(t.TempDir(), "zygote.log")
		installPyToolchain(t, zLog, "")
		srv := startSupervisor(t, host.Config{RootDir: shortTempDir(t)})
		pyproj, lock1, lock2 := "[project]\nname='pyapp'\n", "version = 1\n", "version = 2\n"

		r1 := mustSyncPy(t, srv.URL, lock1, pyproj, "v1", map[string]any{})
		zPIDs := strings.Fields(mustRead(zLog))
		z1, _ := strconv.Atoi(zPIDs[0])
		if len(zPIDs) != 1 || r1.Val != "v1" || r1.PPID != z1 || !strings.HasSuffix(r1.CWD, filepath.Join("gen", "1")) {
			t.Fatalf("unexpected v1: %+v zPIDs=%v", r1, zPIDs)
		}

		drainMark, v4Hit := filepath.Join(t.TempDir(), "drain.mark"), filepath.Join(t.TempDir(), "v4.hit")
		r2 := mustSyncPy(t, srv.URL, lock1, pyproj, "v2", map[string]any{
			"onTermSay": "old-drain\n", "onTermMark": drainMark, "onTermWait": v4Hit,
		})
		if r2.Val != "v2" || r2.PPID != z1 || r2.PID == r1.PID || !strings.HasSuffix(r2.CWD, filepath.Join("gen", "2")) {
			t.Fatalf("unexpected v2: %+v", r2)
		}
		waitPIDDead(t, r1.PID)

		r3 := mustSyncPy(t, srv.URL, lock1, pyproj, "v3", map[string]any{})
		if code, reply := postSync(t, srv.URL, "", pyArchive(t, lock1, pyproj, "v4", map[string]any{
			"mode": "crash", "touch": v4Hit, "wait": drainMark, "say": "Traceback: broken\n",
		}, nil)); code != http.StatusUnprocessableEntity || reply.Output != "Traceback: broken\n" {
			t.Fatalf("overlap crash = %d %q, want 422 %q", code, reply.Output, "Traceback: broken\n")
		}
		if cur := getJSON[pyReply](t, srv.URL+"/"); cur.PID != r3.PID {
			t.Fatalf("v3 disturbed: %+v", cur)
		}

		if code, _ := postSync(t, srv.URL, "", pyArchive(t, lock1, pyproj, "bad", map[string]any{}, map[string]tarEntry{"badpid": {content: "1"}})); code != http.StatusUnprocessableEntity {
			t.Fatalf("badpid = %d, want 422", code)
		}

		_ = syscall.Kill(r3.PID, syscall.SIGKILL)
		waitUntil(t, "pidfd watcher did not clear snapshot after worker SIGKILL", func() bool {
			resp, err := http.Get(srv.URL + "/")
			if err != nil {
				return false
			}
			_ = resp.Body.Close()
			return resp.StatusCode == http.StatusServiceUnavailable
		})
		if r5 := mustSyncPy(t, srv.URL, lock1, pyproj, "v5", map[string]any{}); r5.PPID != z1 {
			t.Fatalf("expected warm zygote %d after crash, got %+v", z1, r5)
		}

		hangPIDs := filepath.Join(t.TempDir(), "hang.pids")
		cancelCtx, cancel := context.WithCancel(context.Background())
		reqDone := make(chan struct{})
		go func() {
			defer close(reqDone)
			req, _ := http.NewRequestWithContext(cancelCtx, http.MethodPost, srv.URL+runtimecontract.SyncPath, bytes.NewReader(pyArchive(t, lock1, pyproj, "hang", map[string]any{"mode": "hang", "pidFile": hangPIDs}, nil)))
			req.Header.Set(protocol.HeaderContentType, runtimecontract.SourceMediaType)
			if resp, _ := http.DefaultClient.Do(req); resp != nil {
				_ = resp.Body.Close()
			}
		}()
		var hpids []string
		waitUntil(t, "hanging worker never wrote pids", func() bool {
			hpids = strings.Fields(mustRead(hangPIDs))
			return len(hpids) == 2
		})
		cancel()
		<-reqDone
		for _, f := range hpids {
			p, _ := strconv.Atoi(f)
			waitPIDDead(t, p)
		}
		if r6 := mustSyncPy(t, srv.URL, lock1, pyproj, "v6", map[string]any{}); r6.PPID != z1 || len(strings.Fields(mustRead(zLog))) != 1 {
			t.Fatalf("expected warm zygote %d after cancel, got %+v (log=%q)", z1, r6, mustRead(zLog))
		}

		if code, _ := postSync(t, srv.URL, "", pyArchive(t, lock2, pyproj, "bad-env", map[string]any{"mode": "crash", "say": "env-boom\n"}, nil)); code != http.StatusUnprocessableEntity {
			t.Fatalf("failed new-env = %d, want 422", code)
		}
		zPIDs = strings.Fields(mustRead(zLog))
		zUncommitted, _ := strconv.Atoi(zPIDs[1])
		waitPIDDead(t, zUncommitted)

		r7 := mustSyncPy(t, srv.URL, lock2, pyproj, "v7", map[string]any{})
		zPIDs = strings.Fields(mustRead(zLog))
		z2, _ := strconv.Atoi(zPIDs[len(zPIDs)-1])
		if r7.PPID != z2 || z2 == z1 {
			t.Fatalf("expected new zygote for lock2: r7=%+v z1=%d z2=%d", r7, z1, z2)
		}
		waitPIDDead(t, z1)
	})

	t.Run("legacy fallback, upgrade re-enable, and Close cleanup", func(t *testing.T) {
		dir := t.TempDir()
		zLog, pLog := filepath.Join(dir, "z.log"), filepath.Join(dir, "p.log")
		installPyToolchain(t, zLog, pLog)
		sup, err := host.NewSupervisor(context.Background(), host.Config{RootDir: shortTempDir(t), StepGrace: 200 * time.Millisecond, StopGrace: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(sup)
		defer srv.Close()

		legacyProj := "[project]\nname='pyapp'\nlegacy = true\n"
		mustSyncPy(t, srv.URL, "v=1\n", legacyProj, "l1", map[string]any{})
		mustSyncPy(t, srv.URL, "v=1\n", legacyProj, "l2", map[string]any{})
		if probes := len(strings.Fields(mustRead(pLog))); probes != 1 {
			t.Fatalf("expected 1 legacy probe, got %d", probes)
		}

		up := mustSyncPy(t, srv.URL, "v=2\n", "[project]\nname='pyapp'\n", "up1", map[string]any{})
		zPID, _ := strconv.Atoi(strings.TrimSpace(mustRead(zLog)))
		if zPID <= 0 || up.PPID != zPID {
			t.Fatalf("upgrade did not enable zygote: up=%+v zPID=%d", up, zPID)
		}

		srv.Close()
		sup.Close()
		waitPIDDead(t, zPID)
		waitPIDDead(t, up.PID)
	})
}

func mustRead(p string) string { b, _ := os.ReadFile(p); return string(b) }

func mustGETText(t *testing.T, u string) string {
	t.Helper()
	r, err := http.Get(u)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return string(b)
}
