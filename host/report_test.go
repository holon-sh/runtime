package host

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
)

// cgroup has the supervisor read from files, with what content holds at first, what it reads from the container's control
// group, and names the file as CGROUP to the tools.
func cgroup(t *testing.T, files *[]string, content string) {
	file, before := filepath.Join(t.TempDir(), "cgroup"), *files
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	*files = []string{file}
	t.Cleanup(func() { *files = before })
	t.Setenv("CGROUP", file)
}

func TestWhatIsKilledEndsThePod(t *testing.T) {
	ended := func(t *testing.T, r *running, status int, message string) {
		t.Helper()
		killed, ok := errors.AsType[Killed](r.exits(10 * time.Second))
		if left := at(terminationLog); !ok || killed.Status != status || left != message {
			t.Fatalf("the pod ended with %v and left %q, want status %d and %s", r.err, left, status, message)
		}
	}
	t.Run("an app, by a signal", func(t *testing.T) {
		held := map[string][]byte{}
		r := run(t, repository(t, held)("session"))
		r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", app("first"), false))), false), http.StatusOK, "uv sync\n")
		server := r.pid()
		if leader, err := syscall.Getpgid(server); err != nil || syscall.Kill(leader, syscall.SIGABRT) != nil {
			t.Fatal("the app does not run")
		}
		// Nothing is left of the install that came before it either, so that Kubernetes gives what the app last wrote.
		ended(t, r, 134, "")
		if alive(server) {
			t.Fatal("what the app started outlives it")
		}
	})
	// The install fails as a tool does whose own process the kernel killed, which only the control group's count tells
	// from any other failure. Whoever asked for it is still told how it failed.
	t.Run("an install, for memory", func(t *testing.T) {
		cgroup(t, &oomEvents, "oom_kill_disable 0\nunder_oom 0\noom_kill 0\n")
		held := map[string][]byte{}
		r := run(t, repository(t, held)("session"))
		killed := source("#!/bin/sh\necho oom_kill 1 > $CGROUP\nexit 137\n", app("never"), false)
		reply := r.post(runtimecontract.ReloadPath, reload(save(held, overlay(killed)), false), http.StatusInternalServerError, "uv sync\n")
		if reply.Error != "the install or build failed: killed for memory" {
			t.Fatalf("the reload failed with %q", reply.Error)
		}
		ended(t, r, 137, `{"phase":"install","cause":"memory"}`)
	})
}

func TestPeak(t *testing.T) {
	cgroup(t, &memoryLimits, "268435456\n")
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	peak := func() (reply struct{ MemoryMiB, LimitMiB int64 }) {
		t.Helper()
		status, data := r.send(http.MethodPost, peakPath, nil)
		if err := json.Unmarshal([]byte(data), &reply); err != nil || status != http.StatusOK || reply.LimitMiB != 256 {
			t.Fatalf("%d %s, want a limit of 256 MiB", status, data)
		}
		return reply
	}
	if before := peak(); before.MemoryMiB != 0 {
		t.Fatalf("%d MiB before any app ran", before.MemoryMiB)
	}
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", app("first"), false))), false), http.StatusOK, "uv sync\n")
	running := peak()
	if running.MemoryMiB == 0 {
		t.Fatal("a running app has used no memory")
	}
	// An app that fails to start leaves none running, and what the one before it used still counts.
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", "raise SystemExit(3)", false))), false), http.StatusInternalServerError, "")
	if after := peak(); after.MemoryMiB < running.MemoryMiB {
		t.Fatalf("%d MiB after the app that used %d MiB was stopped", after.MemoryMiB, running.MemoryMiB)
	}
}
