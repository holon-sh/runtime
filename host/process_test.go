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
		pid, _ := strconv.Atoi(strings.TrimSpace(at(file)))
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
	return fmt.Sprintf("import os, signal, time\ndef _t(*_):\n open(%q,'w').write('s')\n while not os.path.exists(%q): time.sleep(0.01)\n open(%q,'w').write('c'); os._exit(0)\nsignal.signal(signal.SIGTERM, _t)\n", mark, wait, mark)
}

func TestReplacingAnAppOverlapsItsShutdown(t *testing.T) {
	dir, held := t.TempDir(), map[string][]byte{}
	firstMark, release, appMark, pageMark := filepath.Join(dir, "1"), filepath.Join(dir, "r"), filepath.Join(dir, "a"), filepath.Join(dir, "p")
	r := run(t, repository(t, held)("session"))
	send := func(main string) []byte {
		return mounted(save(held, overlay(paged(waitOnTerm(pageMark, appMark)+pageServer, main))), "/chat/")
	}
	r.post(runtimecontract.ReloadPath, send(waitOnTerm(firstMark, release)+app("first")), http.StatusOK, "npm install\ngo build\nview\n")
	first, reloaded := r.pid(), make(chan string, 1)
	go func() { reloaded <- r.ask(t.Context(), runtimecontract.ReloadPath, send(waitOnTerm(appMark, pageMark)+app("second"))) }()
	r.wait("previous app receives SIGTERM", func() bool { return at(firstMark) != "nothing" })
	r.gets(http.MethodPost, "/", `["second", "app.example", "session.example", "POST", "/"]`)
	if !alive(first) || len(reloaded) != 0 {
		t.Fatalf("alive=%v early=%d", alive(first), len(reloaded))
	}
	_ = os.WriteFile(release, nil, 0o600)
	if reply := <-reloaded; !strings.HasPrefix(reply, "200 ") || alive(first) || at(firstMark) != "c" {
		t.Fatalf("reload=%q alive=%v mark=%q", reply, alive(first), at(firstMark))
	}
	r.stop()
	_ = r.exits(4 * time.Second)
	if at(appMark) != "c" || at(pageMark) != "c" {
		t.Fatalf("app=%q page=%q", at(appMark), at(pageMark))
	}
}

func TestAppAndPageServerStartInParallel(t *testing.T) {
	dir, held := t.TempDir(), map[string][]byte{}
	appUp, pageUp := filepath.Join(dir, "a"), filepath.Join(dir, "p")
	r := run(t, repository(t, held)("session"))
	send := func(lock, server, main string) []byte {
		files := source(lock, main, true)
		files["vite.config.ts"], files["page.py"] = `import { holon } from "holon-ui/vite";`, server
		return mounted(save(held, overlay(files)), "/chat/")
	}
	meet := func(mark, wait string) string {
		return fmt.Sprintf("import os, time\nopen(%q,'w').close()\nfor _ in range(500):\n if os.path.exists(%q): break\n time.sleep(0.01)\nelse: raise SystemExit(2)\n", mark, wait)
	}
	r.post(runtimecontract.ReloadPath, send("one", meet(pageUp, appUp)+pageServer, meet(appUp, pageUp)+app("first")), http.StatusOK, "uv sync\nnpm install\n")
	r.gets(http.MethodGet, "/", "page /chat/ at its own host")
	r.gets(http.MethodPost, "/mcp", `["first", "app.example", "session.example", "POST", "/mcp"]`)

	tcp := "socket.create_server((os.environ['HOST'],int(os.environ['PORT']))).accept()[0].close()\n"
	unix := "u=socket.socket(socket.AF_UNIX); u.bind(os.environ['HOLON_PAGE_SOCKET']); u.listen(1); u.accept()[0].close()\n"
	for _, tc := range []struct {
		name, lock, ready, err string
		pageFails              bool
	}{
		{"page fails after app starts", "two", tcp, "page server exited before ready", true},
		{"app fails after page starts", "three", tcp + unix, "application exited before ready", false},
		{"app fails while page starts", "four", "", "application exited before ready", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pids := filepath.Join(t.TempDir(), "pids")
			pageScript := fmt.Sprintf("import os, socket, subprocess, time\n_c=subprocess.Popen(['sleep','60'])\nprint('sibling',flush=True)\n%sopen(%q+'.t','w').write(f'{os.getpid()} {_c.pid}')\nos.replace(%q+'.t',%q)\ntime.sleep(60)\n", tc.ready, pids, pids, pids)
			appScript := fmt.Sprintf("import os, time\nwhile not os.path.exists(%q): time.sleep(0.01)\nprint('boom',flush=True)\nraise SystemExit(1)\n", pids)
			if tc.pageFails {
				pageScript, appScript = appScript, pageScript
			}
			r.within(15*time.Second, func() {
				if reply := r.post(runtimecontract.ReloadPath, send(tc.lock, pageScript, appScript), http.StatusInternalServerError, "uv sync\nnpm install\nboom\n"); !strings.Contains(reply.Error, tc.err) {
					t.Fatalf("reply %+v", reply)
				}
			})
			var p0, p1 int
			if n, _ := fmt.Sscanf(at(pids), "%d %d", &p0, &p1); n != 2 || p0 == 0 || p1 == 0 || alive(p0) || alive(p1) {
				t.Fatalf("sibling pids=%q alive=(%v,%v)", at(pids), alive(p0), alive(p1))
			}
			r.gets(http.MethodGet, "/", "page /chat/ at its own host")
			r.gets(http.MethodPost, "/mcp", `["first", "app.example", "session.example", "POST", "/mcp"]`)
		})
	}
}
