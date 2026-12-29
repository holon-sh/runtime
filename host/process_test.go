package host

import (
	"context"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
	pidOf := func(path string) int {
		data, _ := os.ReadFile(path)
		id, _ := strconv.Atoi(strings.TrimSpace(string(data)))
		return id
	}
	recordGroup := func(selfFile, childFile string) string {
		return "import os, subprocess\n" +
			"_child = subprocess.Popen(['sleep', '60'])\n" +
			"open(" + strconv.Quote(childFile) + ", 'w').write(str(_child.pid))\n" +
			"open(" + strconv.Quote(selfFile) + ", 'w').write(str(os.getpid()))\n"
	}
	waitFor := func(path string) string {
		return "import os, time\nwhile not os.path.exists(" + strconv.Quote(path) + "):\n    time.sleep(0.01)\n"
	}

	dir := t.TempDir()
	appUp, pageUp := filepath.Join(dir, "app.up"), filepath.Join(dir, "page.up")
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))

	rendezvous := func(mark, other string) string {
		return "import os, time\nopen(" + strconv.Quote(mark) + ", 'w').close()\n" + waitFor(other)
	}
	first := save(held, overlay(pyPaged("one", rendezvous(pageUp, appUp)+pageServer, rendezvous(appUp, pageUp)+app("first"))))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if reply := r.ask(ctx, runtimecontract.ReloadPath, mounted(first, "/chat/")); !strings.HasPrefix(reply, "200 ") {
		t.Fatalf("parallel start reload: %s", reply)
	}
	r.gets(http.MethodGet, "/", "page /chat/ at its own host")
	r.gets(http.MethodPost, "/mcp", `["first", "app.example", "session.example", "POST", "/mcp"]`)

	restored := func() {
		t.Helper()
		r.wait("recorded app and page restored", func() bool {
			pageStatus, pageBody := r.send(http.MethodGet, "/", nil)
			appStatus, appBody := r.send(http.MethodPost, "/mcp", nil)
			return pageStatus == http.StatusOK && pageBody == "page /chat/ at its own host" &&
				appStatus == http.StatusOK && strings.Contains(appBody, `"first"`)
		})
	}

	appBound, pageBound := filepath.Join(dir, "app.bound"), filepath.Join(dir, "page.bound")
	appPid, appChild := filepath.Join(dir, "app.pid"), filepath.Join(dir, "app.child")
	pagePid, pageChild := filepath.Join(dir, "page.pid"), filepath.Join(dir, "page.child")
	stuckPid, stuckChild := filepath.Join(dir, "stuck.pid"), filepath.Join(dir, "stuck.child")

	readyApp := recordGroup(appPid, appChild) + strings.Replace(
		app("orphan"),
		`HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), Handler).serve_forever()`,
		`_s = HTTPServer((os.environ["HOST"], int(os.environ["PORT"])), Handler)`+"\n"+
			`_s.handle_request()`+"\n"+
			`open(`+strconv.Quote(appBound)+`, 'w').close()`+"\n"+
			`_s.serve_forever()`,
		1,
	)
	readyPage := recordGroup(pagePid, pageChild) + strings.Replace(
		pageServer,
		"control = ControlServer(os.environ[\"HOLON_PAGE_SOCKET\"], Control)\n"+
			"threading.Thread(target=control.serve_forever, daemon=True).start()\n"+
			"ThreadingHTTPServer((os.environ[\"HOST\"], int(os.environ[\"PORT\"])), Page).serve_forever()",
		"control = ControlServer(os.environ[\"HOLON_PAGE_SOCKET\"], Control)\n"+
			"_http = ThreadingHTTPServer((os.environ[\"HOST\"], int(os.environ[\"PORT\"])), Page)\n"+
			"threading.Thread(target=_http.serve_forever, daemon=True).start()\n"+
			"control.handle_request()\n"+
			"open("+strconv.Quote(pageBound)+", 'w').close()\n"+
			"control.serve_forever()",
		1,
	)

	for _, tc := range []struct {
		name, lock, pageScript, appScript, wantOutput, wantErr, pidFile, childFile string
	}{
		{
			"page fails after app starts", "two",
			waitFor(appBound) + "print('page boom', flush=True)\nraise SystemExit(3)\n", readyApp,
			"uv sync\nnpm install\npage boom\n", "page server exited before ready", appPid, appChild,
		},
		{
			"app fails after page starts", "three",
			readyPage, waitFor(pageBound) + "print('app boom', flush=True)\nraise SystemExit(1)\n",
			"uv sync\nnpm install\napp boom\n", "application exited before ready", pagePid, pageChild,
		},
		{
			"app fails while page starts", "four",
			recordGroup(stuckPid, stuckChild) + "import time\ntime.sleep(60)\n",
			waitFor(stuckPid) + "print('app early', flush=True)\nraise SystemExit(1)\n",
			"uv sync\nnpm install\napp early\n", "application exited before ready", stuckPid, stuckChild,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reply runtimecontract.BuildReply
			r.within(15*time.Second, func() {
				reply = r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(pyPaged(tc.lock, tc.pageScript, tc.appScript))), "/chat/"), http.StatusInternalServerError, tc.wantOutput)
			})
			if !strings.Contains(reply.Error, tc.wantErr) {
				t.Fatalf("reply %+v", reply)
			}
			if pid, child := pidOf(tc.pidFile), pidOf(tc.childFile); pid == 0 || child == 0 || alive(pid) || alive(child) {
				t.Fatalf("sibling process group leaked: pid=%d alive=%v child=%d alive=%v", pid, alive(pid), child, alive(child))
			}
			restored()
		})
	}
}
