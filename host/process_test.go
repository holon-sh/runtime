package host

import (
	"context"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
)

// left names a file outside the source directory, as LEFT to the tools, and returns the pid a tool wrote there.
func left(t *testing.T) func() int {
	file := filepath.Join(t.TempDir(), "left")
	t.Setenv("LEFT", file)
	return func() int {
		data, _ := os.ReadFile(file)
		pid, _ := strconv.Atoi(strings.TrimSpace(string(data)))
		return pid
	}
}

func TestAStepIsAllTheProcessesOfItsGroup(t *testing.T) {
	grace := stepGrace
	stepGrace = time.Second
	t.Cleanup(func() { stepGrace = grace })
	for _, test := range []struct {
		name, install string
		over          bool
	}{
		{"one it did not wait for", "(sleep 0.5; echo late > late) > /dev/null 2>&1 &", true},
		{"a daemon of a group of its own", "setsid sleep 60 &\necho late > late", true},
		{"a daemon", "sleep 600 > /dev/null 2>&1 &\necho $! > $LEFT", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			daemon := left(t)
			held := map[string][]byte{}
			r := run(t, repository(t, held)("session"))
			r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", app("recorded"), false))), false), http.StatusOK, "uv sync\n")
			next := reload(save(held, overlay(source("#!/bin/sh\n"+test.install+"\n", app("next"), false))), false)
			if test.over {
				r.within(5*time.Second, func() { r.post(runtimecontract.ReloadPath, next, http.StatusOK, "uv sync\n") })
				if late := r.holds("late"); late != "late\n" {
					t.Fatalf("the install was over before what it started was: %s", late)
				}
				return
			}
			r.within(5*time.Second, func() {
				reply := r.post(runtimecontract.ReloadPath, next, http.StatusInternalServerError, "uv sync\n")
				if !strings.Contains(reply.Error, "it left sleep running") {
					t.Fatalf("reply %+v", reply)
				}
			})
			if pid := daemon(); pid == 0 || alive(pid) {
				t.Fatalf("process %d of the install outlives it", pid)
			}
			r.poll("recorded")
		})
	}
}

func TestAStepEndsWithItsRequest(t *testing.T) {
	for _, test := range []struct{ name, install string }{
		{"while only what it left runs", "(while kill -0 $PPID; do sleep 0.02; done; exec sh -c 'echo $$ > $LEFT; exec sleep 600') > /dev/null 2>&1 &"},
		{"while it runs, with a daemon of another group", "setsid sleep 60 &\nsleep 600 &\necho $! > $LEFT\nwait"},
	} {
		t.Run(test.name, func(t *testing.T) {
			process := left(t)
			held := map[string][]byte{}
			r := run(t, repository(t, held)("session"))
			r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", app("recorded"), false))), false), http.StatusOK, "uv sync\n")
			ctx, leave := context.WithCancel(t.Context())
			defer leave()
			go r.ask(ctx, runtimecontract.ReloadPath, reload(save(held, overlay(source("#!/bin/sh\necho half > half-installed\n"+test.install+"\n", app("next"), false))), false))
			r.wait("the install", func() bool { return process() != 0 })
			leave()
			r.within(4*time.Second, func() { r.poll("recorded") })
			if alive(process()) {
				t.Fatal("the install outlives its request")
			}
			if half := r.holds("half-installed"); half != "nothing" {
				t.Fatal("the pod went on from an install that was cut short")
			}
		})
	}
}

// TestADaemonOfTheAppsHoldsNothingUp is of an app that leaves a process of another group holding its output, which the
// supervisor neither finds nor ends.
func TestADaemonOfTheAppsHoldsNothingUp(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	leaving := "import subprocess, sys\nsubprocess.Popen(['sleep', '60'], start_new_session=True)\n"
	send := func(main string, status int, output string) {
		t.Helper()
		r.within(4*time.Second, func() {
			r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", main, false))), false), status, output)
		})
	}
	send(leaving+app("first"), http.StatusOK, "uv sync\n")
	send(leaving+app("second"), http.StatusOK, "")
	send(leaving+`print("Traceback: no such tool", file=sys.stderr); raise SystemExit(1)`, http.StatusInternalServerError, "Traceback: no such tool\n")
	r.poll("second")
	r.stop()
	_ = r.exits(4 * time.Second)
}

func TestReplacingAnAppOverlapsItsShutdown(t *testing.T) {
	waitOnTerm := func(mark, waitFor string) string {
		return "import os, signal, time\n" +
			"def _term(*_):\n" +
			"    open(" + strconv.Quote(mark) + ", 'w').write('stopping')\n" +
			"    while not os.path.exists(" + strconv.Quote(waitFor) + "):\n" +
			"        time.sleep(0.01)\n" +
			"    open(" + strconv.Quote(mark) + ", 'w').write('clean')\n" +
			"    os._exit(0)\n" +
			"signal.signal(signal.SIGTERM, _term)\n"
	}
	dir := t.TempDir()
	firstMark, release := filepath.Join(dir, "first"), filepath.Join(dir, "release")
	appMark, pageMark := filepath.Join(dir, "app"), filepath.Join(dir, "page")
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))

	goFiles := func(main string) []byte {
		return reload(save(held, overlay(map[string]string{"go.mod": "module app\n", "server.go": main})), false)
	}
	r.post(runtimecontract.ReloadPath, goFiles(waitOnTerm(firstMark, release)+app("first")), http.StatusOK, "go build\n")
	first := r.pid()

	reloaded := make(chan string, 1)
	go func() { reloaded <- r.ask(t.Context(), runtimecontract.ReloadPath, goFiles(app("second"))) }()
	r.wait("the previous app receives SIGTERM", func() bool { return at(firstMark) != "nothing" })
	r.serves("second")
	if !alive(first) {
		t.Fatal("the next app did not serve until the previous one exited")
	}
	select {
	case early := <-reloaded:
		t.Fatalf("reload answered while the previous app was still stopping: %s", early)
	default:
	}
	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if reply := <-reloaded; !strings.HasPrefix(reply, "200 ") {
		t.Fatalf("reload: %s", reply)
	}
	if alive(first) || at(firstMark) != "clean" {
		t.Fatalf("previous app alive=%v state=%q", alive(first), at(firstMark))
	}

	files := paged(waitOnTerm(pageMark, appMark)+pageServer, waitOnTerm(appMark, pageMark)+app("paged"))
	r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/chat/"), http.StatusOK, "npm install\ngo build\nview\n")
	r.stop()
	_ = r.exits(4 * time.Second)
	if at(appMark) != "clean" || at(pageMark) != "clean" {
		t.Fatalf("app=%q, page=%q", at(appMark), at(pageMark))
	}
}

func TestAppAndPageServerStartInParallel(t *testing.T) {
	pyPaged := func(lock, server, main string) map[string]string {
		files := paged(server, "")
		maps.Copy(files, source(lock, main, true))
		delete(files, "server.go")
		delete(files, "go.mod")
		return files
	}
	waitFor := func(path string) string {
		return "import os, time\nwhile not os.path.exists(" + strconv.Quote(path) + "):\n    time.sleep(0.01)\n"
	}
	writePids := func(path string) string {
		q := strconv.Quote(path)
		return "open(" + q + "+'.tmp', 'w').write(f'{os.getpid()} {_c.pid}')\nos.replace(" + q + "+'.tmp', " + q + ")\n"
	}

	dir := t.TempDir()
	appUp, pageUp := filepath.Join(dir, "app.up"), filepath.Join(dir, "page.up")
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))

	rendezvous := func(mark, other string) string {
		return "import os\nopen(" + strconv.Quote(mark) + ", 'w').close()\n" + waitFor(other)
	}
	first := save(held, overlay(pyPaged("one", rendezvous(pageUp, appUp)+pageServer, rendezvous(appUp, pageUp)+app("first"))))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if reply := r.ask(ctx, runtimecontract.ReloadPath, mounted(first, "/chat/")); !strings.HasPrefix(reply, "200 ") {
		t.Fatalf("parallel start reload: %s", reply)
	}
	r.gets(http.MethodGet, "/", "page /chat/ at its own host")
	r.gets(http.MethodPost, "/mcp", `["first", "app.example", "session.example", "POST", "/mcp"]`)

	for _, tc := range []struct {
		name, lock, pageScript, appScript, wantOutput, wantErr string
	}{
		{
			"page fails after app starts", "two",
			waitFor("$PIDS") + "print('page boom', flush=True)\nraise SystemExit(3)\n",
			"import os, socket, subprocess, time\n_c = subprocess.Popen(['sleep', '60'])\nprint('serving', flush=True)\n" +
				"_s = socket.create_server((os.environ['HOST'], int(os.environ['PORT'])))\n_s.accept()[0].close()\n$WRITE\ntime.sleep(60)\n",
			"uv sync\nnpm install\npage boom\n", "page server exited before ready",
		},
		{
			"app fails after page starts", "three",
			"import os, socket, subprocess, time\n_c = subprocess.Popen(['sleep', '60'])\nprint('page ready', flush=True)\n" +
				"_t = socket.create_server((os.environ['HOST'], int(os.environ['PORT'])))\n" +
				"_u = socket.socket(socket.AF_UNIX)\n_u.bind(os.environ['HOLON_PAGE_SOCKET']); _u.listen(1)\n" +
				"_t.accept()[0].close(); _u.accept()[0].close()\n$WRITE\ntime.sleep(60)\n",
			waitFor("$PIDS") + "print('app boom', flush=True)\nraise SystemExit(1)\n",
			"uv sync\nnpm install\napp boom\n", "application exited before ready",
		},
		{
			"app fails while page starts", "four",
			"import os, subprocess, time\n_c = subprocess.Popen(['sleep', '60'])\n$WRITE\ntime.sleep(60)\n",
			waitFor("$PIDS") + "print('app early', flush=True)\nraise SystemExit(1)\n",
			"uv sync\nnpm install\napp early\n", "application exited before ready",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pids := filepath.Join(t.TempDir(), "pids")
			expand := strings.NewReplacer(strconv.Quote("$PIDS"), strconv.Quote(pids), "$WRITE", writePids(pids)).Replace
			var reply runtimecontract.BuildReply
			r.within(15*time.Second, func() {
				reply = r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(pyPaged(tc.lock, expand(tc.pageScript), expand(tc.appScript)))), "/chat/"), http.StatusInternalServerError, tc.wantOutput)
			})
			if !strings.Contains(reply.Error, tc.wantErr) {
				t.Fatalf("reply %+v", reply)
			}
			data, _ := os.ReadFile(pids)
			fields := strings.Fields(string(data))
			if len(fields) != 2 {
				t.Fatalf("missing sibling pids: %q", data)
			}
			for _, field := range fields {
				if pid, _ := strconv.Atoi(field); pid == 0 || alive(pid) {
					t.Fatalf("sibling process %d leaked", pid)
				}
			}
			r.gets(http.MethodGet, "/", "page /chat/ at its own host")
			r.gets(http.MethodPost, "/mcp", `["first", "app.example", "session.example", "POST", "/mcp"]`)
		})
	}
}

const fakeZygotePython = `#!/usr/bin/env python3
import http.server, json, os, runpy, select, signal, socket, socketserver, sys, time
from contextlib import suppress

if sys.argv[1:4] != ["-m", "holon.serve", "--zygote"]:
    args = sys.argv[3:] if sys.argv[1:3] == ["-m", "holon.serve"] else sys.argv[1:]
    os.execvp("python3", ["python3", *args])

sock_path = sys.argv[4]
open(os.environ["ZYGOTE_PID"], "w").write(str(os.getpid()))
wake_r, wake_w = os.pipe()
os.set_blocking(wake_r, False); os.set_blocking(wake_w, False)
stopping, workers = False, set()

def stop(*_):
    global stopping
    stopping = True

signal.set_wakeup_fd(wake_w, warn_on_full_buffer=False)
signal.signal(signal.SIGTERM, stop); signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGCHLD, lambda *_: None)

def wait(fd=None, timeout=None):
    ready, _, _ = select.select([wake_r] if fd is None else [fd, wake_r], (), (), timeout)
    with suppress(BlockingIOError):
        while os.read(wake_r, 4096):
            pass
    with suppress(ChildProcessError):
        while (pid := os.waitpid(-1, os.WNOHANG)[0]) != 0:
            workers.discard(pid)
    return not stopping and fd in ready

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        with suppress(BrokenPipeError, ConnectionResetError):
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["content-length"])))
        host, port = req.get("host") or "127.0.0.1", req.get("port") or 0
        if port == 0:
            with socket.socket() as s:
                s.bind((host, 0))
                port = s.getsockname()[1]
        sys.stdout.flush(); sys.stderr.flush()
        pid = os.fork()
        if pid == 0:
            os.setpgrp(); signal.set_wakeup_fd(-1)
            for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGCHLD):
                signal.signal(sig, signal.SIG_DFL)
            for fd in (server.fileno(), self.connection.fileno(), wake_r, wake_w):
                os.close(fd)
            os.environ["HOST"], os.environ["PORT"] = host, str(port)
            try:
                runpy.run_path(req["entry"], run_name="__main__")
            except SystemExit as e:
                os._exit(e.code if isinstance(e.code, int) else 1)
            except BaseException as e:
                print(f"Traceback: {e}", file=sys.stderr, flush=True)
                os._exit(1)
            os._exit(0)
        with suppress(OSError):
            os.setpgid(pid, pid)
        workers.add(pid)
        deadline = time.monotonic() + 10.0
        while not stopping and pid in workers and time.monotonic() < deadline:
            try:
                with socket.create_connection((host, port), timeout=0.05):
                    self.reply(200, {"pid": pid, "host": host, "port": port})
                    return
            except OSError:
                wait(timeout=0.02)
        if pid in workers:
            with suppress(ProcessLookupError): os.killpg(pid, signal.SIGKILL)
            with suppress(ChildProcessError): os.waitpid(pid, 0)
            workers.discard(pid)
        self.reply(500, {"error": "worker exited"})

server = socketserver.UnixStreamServer(sock_path, Handler)
try:
    while not stopping:
        if wait(server.fileno()):
            server.handle_request()
finally:
    server.server_close()
    with suppress(OSError): os.unlink(sock_path)
    for pid in list(workers):
        with suppress(ProcessLookupError): os.killpg(pid, signal.SIGTERM)
`

func TestPythonZygoteReloads(t *testing.T) {
	dir := t.TempDir()
	zygotePIDFile := filepath.Join(dir, "zygote.pid")
	legacyProbes := filepath.Join(dir, "legacy.probes")
	zygotePy := filepath.Join(dir, "zygote_python")
	if err := os.WriteFile(zygotePy, []byte(fakeZygotePython), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ZYGOTE_PID", zygotePIDFile)
	t.Setenv("LEGACY_PROBES", legacyProbes)
	t.Setenv("ZYGOTE_PY", zygotePy)

	held := map[string][]byte{}
	r := setup(t, repository(t, held)("session"))
	uvBin := filepath.Join(filepath.SplitList(os.Getenv("PATH"))[0], "uv")
	customUV := `#!/bin/sh
echo "uv $*"
cat pyproject.toml > /dev/null
mkdir -p .venv/bin
if [ "$(cat uv.lock)" = "legacy" ]; then
cat > .venv/bin/python <<'EOF'
#!/bin/sh
if [ "$1" = "-m" ] && [ "$3" = "--zygote" ]; then
    echo probe >> "$LEGACY_PROBES"
    echo "unsupported --zygote" >&2
    exit 2
fi
test "$1" = -m || exec python3 "$@"
shift 2
exec python3 "$@"
EOF
chmod 755 .venv/bin/python
else
cp "$ZYGOTE_PY" .venv/bin/python
chmod 755 .venv/bin/python
fi
`
	if err := os.WriteFile(uvBin, []byte(customUV), 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, stopRun := context.WithCancel(t.Context())
	r.stop, r.exited = stopRun, make(chan struct{})
	go func() { r.err = Run(ctx); close(r.exited) }()
	t.Cleanup(func() { stopRun(); <-r.exited })
	if dial(t.Context(), "tcp", r.address, r.exited) != nil {
		t.Fatalf("runtime exited: %v", r.err)
	}

	readPID := func(path string) int {
		id, _ := strconv.Atoi(strings.TrimSpace(at(path)))
		return id
	}
	waitOnTerm := func(mark, release string) string {
		return "import os, signal, time\n" +
			"def _term(*_):\n" +
			"    open(" + strconv.Quote(mark) + ", 'w').write('stopping')\n" +
			"    while not os.path.exists(" + strconv.Quote(release) + "):\n" +
			"        time.sleep(0.01)\n" +
			"    open(" + strconv.Quote(mark) + ", 'w').write('clean')\n" +
			"    os._exit(0)\n" +
			"signal.signal(signal.SIGTERM, _term)\n"
	}

	firstMark, release := filepath.Join(dir, "first.mark"), filepath.Join(dir, "release")
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("v1", waitOnTerm(firstMark, release)+app("first"), false))), false), http.StatusOK, "uv sync\n")
	r.serves("first")
	z1, w1 := readPID(zygotePIDFile), r.pid()
	if z1 == 0 || w1 == 0 || z1 == w1 || !alive(z1) || !alive(w1) {
		t.Fatalf("z1=%d (alive=%v) w1=%d (alive=%v)", z1, alive(z1), w1, alive(w1))
	}

	reloaded := make(chan string, 1)
	second := save(held, overlay(source("v1", app("second"), false)))
	go func() { reloaded <- r.ask(t.Context(), runtimecontract.ReloadPath, reload(second, false)) }()
	r.wait("previous zygote worker receives SIGTERM", func() bool { return at(firstMark) != "nothing" })
	r.serves("second")
	if !alive(w1) {
		t.Fatal("next worker did not serve while previous worker drained")
	}
	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if reply := <-reloaded; !strings.HasPrefix(reply, "200 ") {
		t.Fatalf("overlapped reload: %s", reply)
	}
	w2 := r.pid()
	if zNow := readPID(zygotePIDFile); zNow != z1 || !alive(z1) || w2 == w1 || alive(w1) || at(firstMark) != "clean" {
		t.Fatalf("z=%d (want %d, alive=%v) w2=%d w1=%d (alive=%v, mark=%q)", zNow, z1, alive(z1), w2, w1, alive(w1), at(firstMark))
	}

	crashing := `import sys; print("Traceback: broken", file=sys.stderr, flush=True); raise SystemExit(1)`
	reply := r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("v1", crashing, false))), false), http.StatusInternalServerError, "Traceback: broken\n")
	if !strings.Contains(reply.Error, "application exited before ready") {
		t.Fatalf("reply %+v", reply)
	}
	r.poll("second")
	if readPID(zygotePIDFile) != z1 || !alive(z1) {
		t.Fatalf("zygote was not reused across failed reload and restore: z1=%d alive=%v now=%d", z1, alive(z1), readPID(zygotePIDFile))
	}

	w2 = r.pid()
	if err := syscall.Kill(w2, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	r.wait("killed worker leaves app unavailable", func() bool {
		status, _ := r.send(http.MethodGet, "/", nil)
		return status == http.StatusServiceUnavailable
	})
	r.post(runtimecontract.ReloadPath, reload(second, false), http.StatusOK, "")
	r.serves("second")
	if readPID(zygotePIDFile) != z1 || !alive(z1) || r.pid() == w2 {
		t.Fatalf("zygote not reused after worker crash: z1=%d now=%d w2=%d w3=%d", z1, readPID(zygotePIDFile), w2, r.pid())
	}

	hangCtx, hangCancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer hangCancel()
	if ans := r.ask(hangCtx, runtimecontract.ReloadPath, reload(save(held, overlay(source("v1", "import time; time.sleep(60)", false))), false)); !strings.Contains(ans, "deadline") {
		t.Fatalf("canceled reload: %s", ans)
	}
	r.poll("second")
	zAfterCancel := readPID(zygotePIDFile)
	if zAfterCancel == z1 || alive(z1) {
		t.Fatalf("canceled reload did not replace stuck zygote: old=%d (alive=%v) new=%d", z1, alive(z1), zAfterCancel)
	}

	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("v2", app("reinstalled"), false))), false), http.StatusOK, "uv sync\n")
	r.serves("reinstalled")
	z2 := readPID(zygotePIDFile)
	if z2 == zAfterCancel || alive(zAfterCancel) || !alive(z2) {
		t.Fatalf("reinstall did not replace zygote: prev=%d (alive=%v) z2=%d (alive=%v)", zAfterCancel, alive(zAfterCancel), z2, alive(z2))
	}

	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("legacy", app("legacy1"), false))), false), http.StatusOK, "uv sync\n")
	r.serves("legacy1")
	if alive(z2) {
		t.Fatalf("reinstall to legacy sdk leaked zygote %d", z2)
	}
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("legacy", app("legacy2"), false))), false), http.StatusOK, "")
	r.serves("legacy2")
	if probes := strings.Fields(at(legacyProbes)); len(probes) != 1 {
		t.Fatalf("legacy --zygote probes = %d, want 1", len(probes))
	}

	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("v3", app("upgraded"), false))), false), http.StatusOK, "uv sync\n")
	r.serves("upgraded")
	z3, wLast := readPID(zygotePIDFile), r.pid()
	if z3 == z2 || !alive(z3) || !alive(wLast) {
		t.Fatalf("upgrade after legacy did not start zygote: z3=%d alive=%v wLast=%d alive=%v", z3, alive(z3), wLast, alive(wLast))
	}

	r.stop()
	_ = r.exits(5 * time.Second)
	if alive(z3) || alive(wLast) {
		t.Fatalf("shutdown leaked processes: z3=%d (alive=%v) wLast=%d (alive=%v)", z3, alive(z3), wLast, alive(wLast))
	}
}
