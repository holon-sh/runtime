package host

import (
	"context"
	"fmt"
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

func waitOnTerm(mark, wait string) string {
	return fmt.Sprintf("import os, signal, time\n"+
		"def _t(*_):\n open(%q,'w').write('s')\n while not os.path.exists(%q): time.sleep(0.01)\n open(%q,'w').write('c'); os._exit(0)\n"+
		"signal.signal(signal.SIGTERM, _t)\n", mark, wait, mark)
}

func TestReplacingAnAppOverlapsItsShutdown(t *testing.T) {
	dir, held := t.TempDir(), map[string][]byte{}
	firstMark, release, appMark, pageMark := filepath.Join(dir, "1"), filepath.Join(dir, "r"), filepath.Join(dir, "a"), filepath.Join(dir, "p")
	r := run(t, repository(t, held)("session"))
	goApp := func(main string) []byte {
		return reload(save(held, overlay(map[string]string{"go.mod": "module app\n", "server.go": main})), false)
	}
	r.post(runtimecontract.ReloadPath, goApp(waitOnTerm(firstMark, release)+app("first")), http.StatusOK, "go build\n")
	first := r.pid()

	reloaded := make(chan string, 1)
	go func() { reloaded <- r.ask(t.Context(), runtimecontract.ReloadPath, goApp(app("second"))) }()
	r.wait("previous app receives SIGTERM", func() bool { return at(firstMark) != "nothing" })
	r.serves("second")
	if !alive(first) {
		t.Fatal("next app waited for previous app to exit")
	}
	select {
	case early := <-reloaded:
		t.Fatalf("reload answered early: %s", early)
	default:
	}
	_ = os.WriteFile(release, nil, 0o600)
	if reply := <-reloaded; !strings.HasPrefix(reply, "200 ") || alive(first) || at(firstMark) != "c" {
		t.Fatalf("reload=%q alive=%v mark=%q", reply, alive(first), at(firstMark))
	}

	files := paged(waitOnTerm(pageMark, appMark)+pageServer, waitOnTerm(appMark, pageMark)+app("paged"))
	r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/chat/"), http.StatusOK, "npm install\ngo build\nview\n")
	r.stop()
	_ = r.exits(4 * time.Second)
	if at(appMark) != "c" || at(pageMark) != "c" {
		t.Fatalf("app=%q page=%q", at(appMark), at(pageMark))
	}
}

func TestAppAndPageServerStartInParallel(t *testing.T) {
	pyPaged := func(lock, server, main string) map[string]string {
		files := source(lock, main, true)
		files["vite.config.ts"], files["page.py"] = `import { holon } from "holon-ui/vite";`, server
		return files
	}
	rendezvous := func(mark, other string) string {
		return fmt.Sprintf("import os, time\nopen(%q,'w').close()\nwhile not os.path.exists(%q): time.sleep(0.01)\n", mark, other)
	}
	sibling := func(pids, ready string) string {
		return fmt.Sprintf("import os, socket, subprocess, time\n_c = subprocess.Popen(['sleep','60'])\nprint('sibling',flush=True)\n%s"+
			"open(%q+'.t','w').write(f'{os.getpid()} {_c.pid}')\nos.replace(%q+'.t',%q)\ntime.sleep(60)\n", ready, pids, pids, pids)
	}
	fail := func(pids, msg string) string {
		return fmt.Sprintf("import os, time\nwhile not os.path.exists(%q): time.sleep(0.01)\nprint(%q,flush=True)\nraise SystemExit(1)\n", pids, msg)
	}
	tcpReady := "socket.create_server((os.environ['HOST'],int(os.environ['PORT']))).accept()[0].close()\n"
	unixReady := "u=socket.socket(socket.AF_UNIX); u.bind(os.environ['HOLON_PAGE_SOCKET']); u.listen(1); u.accept()[0].close()\n"

	dir, held := t.TempDir(), map[string][]byte{}
	appUp, pageUp := filepath.Join(dir, "app.up"), filepath.Join(dir, "page.up")
	r := run(t, repository(t, held)("session"))

	first := save(held, overlay(pyPaged("one", rendezvous(pageUp, appUp)+pageServer, rendezvous(appUp, pageUp)+app("first"))))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if reply := r.ask(ctx, runtimecontract.ReloadPath, mounted(first, "/chat/")); !strings.HasPrefix(reply, "200 ") {
		t.Fatalf("parallel start reload: %s", reply)
	}
	r.gets(http.MethodGet, "/", "page /chat/ at its own host")
	r.gets(http.MethodPost, "/mcp", `["first", "app.example", "session.example", "POST", "/mcp"]`)

	for _, tc := range []struct {
		name, lock string
		pageFails  bool
		ready      string
		msg, err   string
	}{
		{"page fails after app starts", "two", true, tcpReady, "page boom", "page server exited before ready"},
		{"app fails after page starts", "three", false, tcpReady + unixReady, "app boom", "application exited before ready"},
		{"app fails while page starts", "four", false, "", "app early", "application exited before ready"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pids := filepath.Join(t.TempDir(), "pids")
			pageScript, appScript := sibling(pids, tc.ready), fail(pids, tc.msg)
			if tc.pageFails {
				pageScript, appScript = appScript, pageScript
			}
			var reply runtimecontract.BuildReply
			r.within(15*time.Second, func() {
				reply = r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(pyPaged(tc.lock, pageScript, appScript))), "/chat/"), http.StatusInternalServerError, "uv sync\nnpm install\n"+tc.msg+"\n")
			})
			if !strings.Contains(reply.Error, tc.err) {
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
import http.server, json, os, runpy, signal, socket, socketserver, sys, time
from contextlib import suppress

if sys.argv[1:4] != ["-m", "holon.serve", "--zygote"]:
    os.execvp("python3", ["python3", *(sys.argv[3:] if sys.argv[1:3] == ["-m", "holon.serve"] else sys.argv[1:])])
if open("uv.lock").read().strip() == "legacy":
    open(os.environ["LEGACY_PROBES"], "a").write("probe\n")
    print("unsupported --zygote", file=sys.stderr); raise SystemExit(2)

sock_path, workers = sys.argv[4], set()
open(os.environ["ZYGOTE_PID"], "w").write(str(os.getpid()))
signal.signal(signal.SIGCHLD, signal.SIG_IGN)
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        with suppress(OSError):
            self.send_response(status); self.send_header("content-length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["content-length"])))
        host, port = req.get("host") or "127.0.0.1", req.get("port") or 0
        if "# gone" in open(req["entry"]).read():
            return self.reply(200, {"pid": 9999999, "host": host, "port": 1})
        if port == 0:
            with socket.socket() as s:
                s.bind((host, 0)); port = s.getsockname()[1]
        sys.stdout.flush(); sys.stderr.flush()
        pid = os.fork()
        if pid == 0:
            os.setpgrp()
            for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGCHLD): signal.signal(sig, signal.SIG_DFL)
            os.close(server.fileno()); os.close(self.connection.fileno())
            os.environ["HOST"], os.environ["PORT"] = host, str(port)
            try: runpy.run_path(req["entry"], run_name="__main__")
            except SystemExit as e: os._exit(e.code if isinstance(e.code, int) else 1)
            os._exit(0)
        with suppress(OSError): os.setpgid(pid, pid)
        workers.add(pid)
        for _ in range(500):
            try:
                with socket.create_connection((host, port), timeout=0.05):
                    return self.reply(200, {"pid": pid, "host": host, "port": port})
            except OSError:
                try: os.kill(pid, 0)
                except ProcessLookupError: workers.discard(pid); break
                time.sleep(0.02)
        with suppress(ProcessLookupError): os.killpg(pid, signal.SIGKILL)
        self.reply(500, {"error": "worker exited"})

server = socketserver.UnixStreamServer(sock_path, Handler)
try: server.serve_forever(poll_interval=0.05)
finally:
    server.server_close()
    with suppress(OSError): os.unlink(sock_path)
    for pid in workers:
        with suppress(ProcessLookupError): os.killpg(pid, signal.SIGTERM)
`

func TestPythonZygoteReloads(t *testing.T) {
	dir, held := t.TempDir(), map[string][]byte{}
	zygotePIDFile, legacyProbes, zygotePy := filepath.Join(dir, "z.pid"), filepath.Join(dir, "probes"), filepath.Join(dir, "z.py")
	if err := os.WriteFile(zygotePy, []byte(fakeZygotePython), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ZYGOTE_PID", zygotePIDFile)
	t.Setenv("LEGACY_PROBES", legacyProbes)
	t.Setenv("ZYGOTE_PY", zygotePy)

	r := run(t, repository(t, held)("session"))
	uvBin := filepath.Join(filepath.SplitList(os.Getenv("PATH"))[0], "uv")
	if err := os.WriteFile(uvBin, []byte("#!/bin/sh\necho \"uv $*\"\ncat pyproject.toml uv.lock > /dev/null\nmkdir -p .venv/bin && cp \"$ZYGOTE_PY\" .venv/bin/python\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	zygotePID := func() int { id, _ := strconv.Atoi(strings.TrimSpace(at(zygotePIDFile))); return id }
	mustZygote := func(want int) int {
		t.Helper()
		got := zygotePID()
		if got == 0 || !alive(got) || (want != 0 && got != want) {
			t.Fatalf("zygote=%d alive=%v want=%d", got, alive(got), want)
		}
		return got
	}
	savePy := func(lock, main string) []byte { return reload(save(held, overlay(source(lock, main, false))), false) }
	apply := func(lock, main, out, serves string) {
		t.Helper()
		r.post(runtimecontract.ReloadPath, savePy(lock, main), http.StatusOK, out)
		r.serves(serves)
	}

	firstMark, release := filepath.Join(dir, "1"), filepath.Join(dir, "r")
	apply("v1", waitOnTerm(firstMark, release)+app("first"), "uv sync\n", "first")
	z1, w1 := mustZygote(0), r.pid()
	if w1 == 0 || z1 == w1 || !alive(w1) {
		t.Fatalf("z1=%d w1=%d alive=%v", z1, w1, alive(w1))
	}

	reloaded := make(chan string, 1)
	second := savePy("v1", app("second"))
	go func() { reloaded <- r.ask(t.Context(), runtimecontract.ReloadPath, second) }()
	r.wait("previous zygote worker receives SIGTERM", func() bool { return at(firstMark) != "nothing" })
	r.serves("second")
	if !alive(w1) {
		t.Fatal("next worker waited for previous worker")
	}
	_ = os.WriteFile(release, nil, 0o600)
	if reply := <-reloaded; !strings.HasPrefix(reply, "200 ") || mustZygote(z1) != z1 || r.pid() == w1 || alive(w1) || at(firstMark) != "c" {
		t.Fatalf("reload=%q w1=%d alive=%v mark=%q", reply, w1, alive(w1), at(firstMark))
	}

	for _, tc := range []struct{ name, code, out string }{
		{"crashing worker", `import sys; print("Traceback: broken", file=sys.stderr, flush=True); raise SystemExit(1)`, "Traceback: broken\n"},
		{"untrackable worker pid", "# gone\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if reply := r.post(runtimecontract.ReloadPath, savePy("v1", tc.code), http.StatusInternalServerError, tc.out); !strings.Contains(reply.Error, "application exited before ready") {
				t.Fatalf("reply %+v", reply)
			}
			r.poll("second")
			mustZygote(z1)
		})
	}

	w2 := r.pid()
	if err := syscall.Kill(w2, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	r.wait("killed worker leaves app unavailable", func() bool {
		status, _ := r.send(http.MethodGet, "/", nil)
		return status == http.StatusServiceUnavailable
	})
	r.post(runtimecontract.ReloadPath, second, http.StatusOK, "")
	r.serves("second")
	if mustZygote(z1); r.pid() == w2 {
		t.Fatalf("worker not restarted: %d", w2)
	}

	hangStarted := filepath.Join(dir, "hang")
	hangCtx, hangCancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer hangCancel()
	canceled := make(chan string, 1)
	go func() {
		canceled <- r.ask(hangCtx, runtimecontract.ReloadPath, savePy("v1", fmt.Sprintf("import time\nopen(%q,'w').close()\ntime.sleep(60)\n", hangStarted)))
	}()
	r.wait("hanging worker starts", func() bool { return at(hangStarted) != "nothing" })
	hangCancel()
	if ans := <-canceled; !strings.Contains(ans, "canceled") {
		t.Fatalf("canceled reload: %s", ans)
	}
	r.poll("second")
	zAfterCancel := mustZygote(0)
	if zAfterCancel == z1 || alive(z1) {
		t.Fatalf("canceled reload kept stuck zygote %d (alive=%v)", z1, alive(z1))
	}

	apply("v2", app("reinstalled"), "uv sync\n", "reinstalled")
	z2 := mustZygote(0)
	if z2 == zAfterCancel || alive(zAfterCancel) {
		t.Fatalf("reinstall kept zygote %d (alive=%v)", zAfterCancel, alive(zAfterCancel))
	}

	apply("legacy", app("legacy1"), "uv sync\n", "legacy1")
	if alive(z2) {
		t.Fatalf("legacy reinstall leaked zygote %d", z2)
	}
	apply("legacy", app("legacy2"), "", "legacy2")
	if probes := strings.Fields(at(legacyProbes)); len(probes) != 1 {
		t.Fatalf("legacy probes = %d, want 1", len(probes))
	}

	apply("v3", app("upgraded"), "uv sync\n", "upgraded")
	z3, wLast := mustZygote(0), r.pid()
	if z3 == z2 || !alive(wLast) {
		t.Fatalf("upgrade z3=%d wLast=%d alive=%v", z3, wLast, alive(wLast))
	}
	r.stop()
	_ = r.exits(5 * time.Second)
	if alive(z3) || alive(wLast) {
		t.Fatalf("shutdown leaked z3=%d (%v) wLast=%d (%v)", z3, alive(z3), wLast, alive(wLast))
	}
}
