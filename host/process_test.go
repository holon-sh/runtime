package host

import (
	"context"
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
		{"one it did not wait for", "(sleep 0.5; echo late > late) &", true},
		{"one it did not wait for, which prints nothing", "(sleep 0.5; echo late > late) > /dev/null 2>&1 &", true},
		{"a daemon of a group of its own", "setsid sleep 60 &\necho late > late", true},
		{"a daemon", "sleep 600 &\necho $! > $LEFT", false},
		{"a daemon that prints nothing", "sleep 600 > /dev/null 2>&1 &\necho $! > $LEFT", false},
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

// TestReplacingAnAppOverlapsItsShutdown checks that a reload starts the next app while the previous one finishes
// handling SIGTERM, waits for the previous one to exit before answering, and stops an app and page server together.
func TestReplacingAnAppOverlapsItsShutdown(t *testing.T) {
	waitOnTerm := func(stopping, release, clean string) string {
		return "import os, signal, time\n" +
			"def _term(*_):\n" +
			"    open(" + strconv.Quote(stopping) + ", 'w').write('1')\n" +
			"    while not os.path.exists(" + strconv.Quote(release) + "):\n" +
			"        time.sleep(0.01)\n" +
			"    open(" + strconv.Quote(clean) + ", 'w').write('clean')\n" +
			"    os._exit(0)\n" +
			"signal.signal(signal.SIGTERM, _term)\n"
	}

	t.Run("next app serves while the previous one stops", func(t *testing.T) {
		dir := t.TempDir()
		stopping, release, clean := filepath.Join(dir, "stopping"), filepath.Join(dir, "release"), filepath.Join(dir, "clean")
		held := map[string][]byte{}
		r := run(t, repository(t, held)("session"))
		// Nothing stands between the pod and a Go app that it stops.
		goApp := func(main string) (string, []byte) {
			digest := save(held, overlay(map[string]string{"go.mod": "module app\n", "server.go": main}))
			return digest, reload(digest, false)
		}
		_, firstBody := goApp(waitOnTerm(stopping, release, clean) + app("first"))
		r.post(runtimecontract.ReloadPath, firstBody, http.StatusOK, "go build\n")
		first := r.pid()

		second, secondBody := goApp(app("second"))
		reloaded := make(chan string, 1)
		go func() { reloaded <- r.ask(t.Context(), runtimecontract.ReloadPath, secondBody) }()
		r.wait("the previous app receives SIGTERM", func() bool { return at(stopping) != "nothing" })
		r.serves("second")
		r.wait("the save is recorded", func() bool {
			got, _, _ := recordedFor(held, "session")
			return got == second
		})
		if !alive(first) {
			t.Fatal("the next app did not serve until the previous one exited")
		}
		select {
		case early := <-reloaded:
			t.Fatalf("reload answered while the previous app was still stopping: %s", early)
		default:
		}
		if err := os.WriteFile(release, []byte("go"), 0o600); err != nil {
			t.Fatal(err)
		}
		if reply := <-reloaded; !strings.HasPrefix(reply, "200 ") {
			t.Fatalf("reload: %s", reply)
		}
		if alive(first) || at(clean) != "clean" {
			t.Fatalf("previous app alive=%v clean=%q", alive(first), at(clean))
		}
	})

	t.Run("app and page server stop concurrently before an install", func(t *testing.T) {
		dir := t.TempDir()
		appStopping, pageStopping := filepath.Join(dir, "app.stopping"), filepath.Join(dir, "page.stopping")
		appClean, pageClean := filepath.Join(dir, "app.clean"), filepath.Join(dir, "page.clean")
		held := map[string][]byte{}
		r := run(t, repository(t, held)("session"))
		files := paged(waitOnTerm(pageStopping, appStopping, pageClean)+pageServer, waitOnTerm(appStopping, pageStopping, appClean)+app("first"))
		r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/chat/"), http.StatusOK, "npm install\ngo build\nview\n")
		// Trigger a reinstall that stops both children; each only exits once the other also received SIGTERM.
		files["package-lock.json"] = "{}\n"
		r.post(runtimecontract.ReloadPath, mounted(save(held, overlay(files)), "/chat/"), http.StatusOK, "npm install\ngo build\nview\n")
		if at(appClean) != "clean" || at(pageClean) != "clean" {
			t.Fatalf("app clean=%q, page clean=%q", at(appClean), at(pageClean))
		}
	})
}
