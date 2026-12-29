package host

import (
	"context"
	"fmt"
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
