package reaper_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/runtime/pkg/reaper"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "reap":
			os.Exit(reaper.Main(os.Args[2:]))
		case "helper-parent-sigkill":
			os.Exit(runHelperParentSIGKILL())
		}
	}
	os.Exit(m.Run())
}

func TestRunStepSuccessAndOutput(t *testing.T) {
	var out bytes.Buffer
	err := reaper.RunStep(context.Background(), "", "", []string{"sh", "-c", "echo hello-out; echo hello-err >&2"}, nil, &out, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("RunStep failed: %v (output=%q)", err, out.String())
	}
	got := out.String()
	if !strings.Contains(got, "hello-out") || !strings.Contains(got, "hello-err") {
		t.Fatalf("unexpected output: %q", got)
	}
}

func TestRunStepBareCommandInCustomEnvPATH(t *testing.T) {
	base := t.TempDir()
	customBin := filepath.Join(base, "custom-bin")
	if err := os.MkdirAll(customBin, 0o755); err != nil {
		t.Fatal(err)
	}
	toolName := "my-unique-reaper-tool-999"
	toolScript := "#!/bin/sh\necho CUSTOM_TOOL:$1\n"
	if err := os.WriteFile(filepath.Join(customBin, toolName), []byte(toolScript), 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. Absolute PATH entry in env resolves bare argv[0] not present in parent PATH.
	var out bytes.Buffer
	customEnv := []string{"PATH=" + customBin + ":/usr/bin:/bin"}
	if err := reaper.RunStep(context.Background(), "", "", []string{toolName, "ok"}, customEnv, &out, 200*time.Millisecond); err != nil {
		t.Fatalf("RunStep bare command in custom env PATH failed: %v (output=%q)", err, out.String())
	}
	if strings.TrimSpace(out.String()) != "CUSTOM_TOOL:ok" {
		t.Fatalf("unexpected output: %q", out.String())
	}

	// 2. Relative PATH entry in env resolves relative to dir on non-Linux (Linux reap
	//    delegates to os/exec.Command, which enforces Go's exec.ErrDot policy).
	if runtime.GOOS != "linux" {
		workDir := filepath.Join(base, "work")
		relBin := filepath.Join(workDir, ".venv", "bin")
		if err := os.MkdirAll(relBin, 0o755); err != nil {
			t.Fatal(err)
		}
		relTool := "my-rel-venv-tool-999"
		if err := os.WriteFile(filepath.Join(relBin, relTool), []byte("#!/bin/sh\necho REL_TOOL_OK\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		out.Reset()
		if err := reaper.RunStep(context.Background(), "", workDir, []string{relTool}, []string{"PATH=.venv/bin:/usr/bin:/bin"}, &out, 200*time.Millisecond); err != nil {
			t.Fatalf("RunStep bare command in relative env PATH failed: %v (output=%q)", err, out.String())
		}
		if strings.TrimSpace(out.String()) != "REL_TOOL_OK" {
			t.Fatalf("unexpected relative PATH output: %q", out.String())
		}
	}

	// 3. Bare command absent from custom env PATH must fail instead of falling back to parent PATH.
	emptyBin := filepath.Join(base, "empty-bin")
	if err := os.MkdirAll(emptyBin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := reaper.RunStep(context.Background(), "", "", []string{"sh", "-c", "true"}, []string{"PATH=" + emptyBin}, nil, 200*time.Millisecond); err == nil {
		t.Fatal("expected failure when sh is absent from custom env PATH")
	}
}

func TestRunStepNonZeroExitPreservesCode(t *testing.T) {
	var out bytes.Buffer
	err := reaper.RunStep(context.Background(), "", "", []string{"sh", "-c", "echo failing; exit 7"}, nil, &out, 2*time.Second)
	if err == nil {
		t.Fatal("expected error for non-zero exit")
	}
	var re *reaper.ExitError
	if !errors.As(err, &re) || re.Code != 7 || re.ExitCode() != 7 {
		t.Fatalf("expected *reaper.ExitError with code 7, got %T: %v", err, err)
	}
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 7 {
		t.Fatalf("expected wrapped *exec.ExitError with code 7, got %T: %v", err, err)
	}
}

func TestRunStepContextCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	t0 := time.Now()
	err := reaper.RunStep(ctx, "", "", []string{"sh", "-c", "sleep 30"}, nil, nil, 50*time.Millisecond)
	elapsed := time.Since(t0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("cancel teardown took too long: %v", elapsed)
	}
}

func TestStartProcessStopIdempotent(t *testing.T) {
	proc, err := reaper.StartProcess(context.Background(), "", "", []string{"sh", "-c", "sleep 30"}, nil, nil, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	time.Sleep(30 * time.Millisecond)

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := proc.Stop(); err != nil {
				t.Errorf("Stop returned error: %v", err)
			}
		}()
	}
	wg.Wait()

	select {
	case doneErr := <-proc.Done():
		if doneErr == nil {
			t.Fatal("expected non-nil terminal error after Stop")
		}
	case <-time.After(time.Second):
		t.Fatal("Done channel did not close after Stop")
	}
	if proc.Err() == nil {
		t.Fatal("expected non-nil Err() after Stop")
	}
}

func requireLinuxPython(t *testing.T) string {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("linux-only subreaper test")
	}
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}
	return py
}

func findTaggedProcs(marker string) []int {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	myPID := os.Getpid()
	needle := []byte(marker)
	var found []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 || pid == myPID {
			continue
		}
		data, err := os.ReadFile(filepath.Join("/proc", e.Name(), "environ"))
		if err != nil {
			continue
		}
		if bytes.Contains(data, needle) {
			found = append(found, pid)
		}
	}
	return found
}

func cleanupPIDs(pids []int) {
	for _, pid := range pids {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
}

// Double-fork setsid daemon with prctl(PR_SET_NAME, "") (empty comm), ignoring SIGTERM,
// holding stdout/stderr open.
const pyDoubleForkDaemon = `
import ctypes, os, signal, sys, time
libc = ctypes.CDLL("libc.so.6")
PR_SET_NAME = 15
p = os.fork()
if p == 0:
    os.setsid()
    p2 = os.fork()
    if p2 == 0:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        libc.prctl(PR_SET_NAME, ctypes.c_char_p(b""), 0, 0, 0)
        time.sleep(60)
        os._exit(0)
    os._exit(0)
os.waitpid(p, 0)
print("READY", flush=True)
time.sleep(60)
`

const pyFailExit3WithDaemon = `
import ctypes, os, signal, sys, time
libc = ctypes.CDLL("libc.so.6")
PR_SET_NAME = 15
p = os.fork()
if p == 0:
    os.setsid()
    p2 = os.fork()
    if p2 == 0:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        libc.prctl(PR_SET_NAME, ctypes.c_char_p(b""), 0, 0, 0)
        time.sleep(60)
        os._exit(0)
    os._exit(0)
os.waitpid(p, 0)
time.sleep(0.02)
sys.stdout.write(f"EXIT_NS={time.time_ns()}\n")
sys.stdout.flush()
sys.exit(3)
`

const pyForkStorm = `
import ctypes, os, signal, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
libc = ctypes.CDLL("libc.so.6")
PR_SET_NAME = 15

def worker(depth):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    if depth % 2 == 0:
        try:
            os.setsid()
        except OSError:
            pass
    libc.prctl(PR_SET_NAME, ctypes.c_char_p(b"" if depth == 1 else b"a) (b"), 0, 0, 0)
    end = time.monotonic() + 10.0
    spawned = 0
    while time.monotonic() < end:
        if depth < 2 and spawned < 8:
            try:
                p = os.fork()
                if p == 0:
                    worker(depth + 1)
                    os._exit(0)
                spawned += 1
            except OSError:
                pass
        time.sleep(0.01)

for _ in range(4):
    p = os.fork()
    if p == 0:
        worker(0)
        os._exit(0)
print("STORM_READY", flush=True)
time.sleep(10)
`

func TestReaperDoubleForkSetsidAndEmptyComm(t *testing.T) {
	py := requireLinuxPython(t)
	marker := fmt.Sprintf("REAPER_SETSID_%d", time.Now().UnixNano())
	env := append(os.Environ(), "REAPER_TEST_MARKER="+marker)

	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()

	proc, err := reaper.StartProcess(context.Background(), "", "", []string{py, "-c", pyDoubleForkDaemon}, env, pw, nil, 50*time.Millisecond)
	_ = pw.Close()
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}

	buf := make([]byte, 32)
	if _, err := pr.Read(buf); err != nil {
		_ = proc.Stop()
		t.Fatalf("waiting for daemon readiness: %v", err)
	}
	time.Sleep(30 * time.Millisecond)

	before := findTaggedProcs(marker)
	if len(before) < 2 {
		_ = proc.Stop()
		cleanupPIDs(findTaggedProcs(marker))
		t.Fatalf("expected direct child + setsid empty-comm daemon in /proc, got %v", before)
	}
	foundEmptyComm := false
	for _, pid := range before {
		if stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)); err == nil && bytes.Contains(stat, []byte(" () ")) {
			foundEmptyComm = true
		}
	}
	if !foundEmptyComm {
		t.Logf("note: tagged procs=%v (empty comm check)", before)
	}

	t0 := time.Now()
	if err := proc.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	elapsed := time.Since(t0)

	survivors := findTaggedProcs(marker)
	if len(survivors) != 0 {
		cleanupPIDs(survivors)
		t.Fatalf("leaked processes after Stop: %v", survivors)
	}
	t.Logf("reaped %d processes (including setsid empty-comm daemon) in %v", len(before), elapsed.Round(time.Millisecond))
}

func TestReaperFailedStepZeroGrace(t *testing.T) {
	py := requireLinuxPython(t)
	marker := fmt.Sprintf("REAPER_FAIL3_%d", time.Now().UnixNano())
	env := append(os.Environ(), "REAPER_TEST_MARKER="+marker)

	var out bytes.Buffer
	err := reaper.RunStep(context.Background(), "", "", []string{py, "-c", pyFailExit3WithDaemon}, env, &out, 5*time.Second)
	endNS := time.Now().UnixNano()

	if err == nil {
		t.Fatal("expected exit code 3 error")
	}
	var re *reaper.ExitError
	if !errors.As(err, &re) || re.Code != 3 {
		t.Fatalf("expected ExitError code 3, got %T: %v", err, err)
	}
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 3 {
		t.Fatalf("expected wrapped *exec.ExitError code 3, got %T: %v", err, err)
	}

	survivors := findTaggedProcs(marker)
	if len(survivors) != 0 {
		cleanupPIDs(survivors)
		t.Fatalf("leaked processes after failed step: %v", survivors)
	}

	var exitNS int64
	for _, line := range strings.Split(out.String(), "\n") {
		if val, ok := strings.CutPrefix(strings.TrimSpace(line), "EXIT_NS="); ok {
			exitNS, _ = strconv.ParseInt(val, 10, 64)
		}
	}
	if exitNS == 0 {
		t.Fatalf("missing EXIT_NS in output: %q", out.String())
	}
	teardown := time.Duration(endNS - exitNS)
	if teardown >= 2*time.Second {
		t.Fatalf("failed step teardown took %v (want <2s with 0ms grace vs 5s grace)", teardown)
	}
	t.Logf("failed step (exit 3) reaped setsid empty-comm daemon in %.2fms", float64(teardown)/1e6)
}

func TestReaperActiveForkStorm(t *testing.T) {
	py := requireLinuxPython(t)
	marker := fmt.Sprintf("REAPER_STORM_%d", time.Now().UnixNano())
	env := append(os.Environ(), "REAPER_TEST_MARKER="+marker)

	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()

	proc, err := reaper.StartProcess(context.Background(), "", "", []string{py, "-c", pyForkStorm}, env, pw, nil, 50*time.Millisecond)
	_ = pw.Close()
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}

	buf := make([]byte, 32)
	if _, err := pr.Read(buf); err != nil {
		_ = proc.Stop()
		t.Fatalf("waiting for storm start: %v", err)
	}
	time.Sleep(120 * time.Millisecond)

	before := findTaggedProcs(marker)
	if len(before) < 6 {
		_ = proc.Stop()
		cleanupPIDs(findTaggedProcs(marker))
		t.Fatalf("expected active fork storm (>=6 procs), got %d", len(before))
	}

	t0 := time.Now()
	if err := proc.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	elapsed := time.Since(t0)

	survivors := findTaggedProcs(marker)
	if len(survivors) != 0 {
		cleanupPIDs(survivors)
		t.Fatalf("fork storm left %d survivors: %v", len(survivors), survivors)
	}
	t.Logf("active fork storm (%d processes) reaped to 0 survivors in %v", len(before), elapsed.Round(time.Millisecond))
}

func runHelperParentSIGKILL() int {
	py := os.Getenv("HELPER_PY")
	marker := os.Getenv("HELPER_MARKER")
	env := append(os.Environ(), "REAPER_TEST_MARKER="+marker)

	pr, pw, err := os.Pipe()
	if err != nil {
		return 1
	}
	proc, err := reaper.StartProcess(context.Background(), "", "", []string{py, "-c", pyDoubleForkDaemon}, env, pw, nil, 50*time.Millisecond)
	_ = pw.Close()
	if err != nil {
		return 2
	}
	buf := make([]byte, 32)
	_, _ = pr.Read(buf)
	_ = pr.Close()

	_, _ = fmt.Println("PARENT_READY")
	time.Sleep(30 * time.Second)
	_ = proc.Stop()
	return 0
}

func TestReaperParentSIGKILLDeathPipe(t *testing.T) {
	py := requireLinuxPython(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	marker := fmt.Sprintf("REAPER_PARENT_KILL_%d", time.Now().UnixNano())

	cmd := exec.Command(exe, "helper-parent-sigkill")
	cmd.Env = append(os.Environ(), "HELPER_PY="+py, "HELPER_MARKER="+marker)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper parent: %v", err)
	}

	buf := make([]byte, 64)
	n, err := stdout.Read(buf)
	if err != nil || !strings.Contains(string(buf[:n]), "PARENT_READY") {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		cleanupPIDs(findTaggedProcs(marker))
		t.Fatalf("helper parent did not report ready: %q (%v)", string(buf[:n]), err)
	}
	time.Sleep(40 * time.Millisecond)

	before := findTaggedProcs(marker)
	if len(before) < 2 {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		cleanupPIDs(findTaggedProcs(marker))
		t.Fatalf("expected daemon running before SIGKILL, got %v", before)
	}

	t0 := time.Now()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("SIGKILL parent: %v", err)
	}
	_ = cmd.Wait()

	deadline := time.Now().Add(250 * time.Millisecond)
	var after []int
	for {
		after = findTaggedProcs(marker)
		if len(after) == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	elapsed := time.Since(t0)
	if len(after) != 0 {
		cleanupPIDs(after)
		t.Fatalf("parent SIGKILL left survivors after %v: %v", elapsed, after)
	}
	if elapsed >= 250*time.Millisecond {
		t.Fatalf("death-pipe cleanup took %v (want <250ms)", elapsed)
	}
	t.Logf("parent SIGKILL triggered FD 3 death-pipe teardown of %d procs in %v", len(before), elapsed.Round(time.Millisecond))
}

func TestReaperGoThreadChurnNoSpuriousKill(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("linux-only Pdeathsig regression test")
	}

	var proc *reaper.ManagedProcess
	var startErr error
	started := make(chan struct{})

	// Intentionally lock this goroutine to an OS thread and return without
	// unlocking so the Go runtime terminates the OS thread. With Pdeathsig this
	// would murder the healthy child (golang/go#27505); death-pipe FD 3 is immune.
	go func() {
		runtime.LockOSThread()
		proc, startErr = reaper.StartProcess(context.Background(), "", "", []string{"sh", "-c", "sleep 30"}, nil, nil, nil, 50*time.Millisecond)
		close(started)
	}()
	<-started
	if startErr != nil {
		t.Fatalf("StartProcess: %v", startErr)
	}
	defer func() { _ = proc.Stop() }()

	// Churn 20 additional OS threads that lock and exit.
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runtime.LockOSThread()
			time.Sleep(5 * time.Millisecond)
		}()
	}
	wg.Wait()

	select {
	case err := <-proc.Done():
		t.Fatalf("child was spuriously killed during Go OS-thread churn: %v", err)
	case <-time.After(350 * time.Millisecond):
	}

	if err := proc.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestReaperChildDoesNotInheritDeathPipeFD(t *testing.T) {
	py := requireLinuxPython(t)
	var out bytes.Buffer
	script := `
import errno, os, sys
try:
    os.fstat(3)
    print("LEAKED_FD_3")
    sys.exit(1)
except OSError as e:
    if e.errno != errno.EBADF:
        raise
    print("FD_3_CLOSED")
`
	if err := reaper.RunStep(context.Background(), "", "", []string{py, "-c", script}, nil, &out, 100*time.Millisecond); err != nil {
		t.Fatalf("FD 3 leaked to child: %v (output=%q)", err, out.String())
	}
	if !strings.Contains(out.String(), "FD_3_CLOSED") {
		t.Fatalf("unexpected output: %q", out.String())
	}
}

func TestReaperExitZeroWithLingeringHelper(t *testing.T) {
	py := requireLinuxPython(t)
	marker := fmt.Sprintf("REAPER_EXIT0_HELPER_%d", time.Now().UnixNano())
	env := append(os.Environ(), "REAPER_TEST_MARKER="+marker)

	// Direct child spawns a setsid helper that ignores SIGTERM, then direct child exits 0.
	// Reaper must wait up to grace (60ms), then SIGKILL the helper and still return nil (exit 0).
	script := `
import os, signal, sys, time
p = os.fork()
if p == 0:
    os.setsid()
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    time.sleep(60)
    os._exit(0)
sys.exit(0)
`
	t0 := time.Now()
	err := reaper.RunStep(context.Background(), "", "", []string{py, "-c", script}, env, nil, 60*time.Millisecond)
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("expected nil error for exit 0 step with lingering helper, got %v", err)
	}
	if elapsed < 50*time.Millisecond {
		t.Fatalf("expected grace wait (~60ms) before SIGKILL on exit 0, elapsed=%v", elapsed)
	}
	survivors := findTaggedProcs(marker)
	if len(survivors) != 0 {
		cleanupPIDs(survivors)
		t.Fatalf("lingering helper survived after exit 0: %v", survivors)
	}
}
