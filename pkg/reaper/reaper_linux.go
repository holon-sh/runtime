//go:build linux

package reaper

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func defaultExecutable() (string, error) {
	if _, err := os.Stat("/proc/self/exe"); err == nil {
		return "/proc/self/exe", nil
	}
	return os.Executable()
}

func startPlatform(exe string, dir string, argv, env []string, stdout, stderr io.Writer, grace time.Duration) (*ManagedProcess, error) {
	if exe == "" {
		var err error
		exe, err = defaultExecutable()
		if err != nil {
			return nil, fmt.Errorf("reaper: resolve executable: %w", err)
		}
	}

	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("reaper: create death pipe: %w", err)
	}

	reapArgs := make([]string, 0, 4+len(argv))
	reapArgs = append(reapArgs, "reap", "--parent-fd=3", "--grace="+grace.String(), "--")
	reapArgs = append(reapArgs, argv...)

	cmd := exec.Command(exe, reapArgs...)
	cmd.Dir = dir
	cmd.Env = env
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.ExtraFiles = []*os.File{rPipe}
	// Never set Pdeathsig: Linux binds PR_SET_PDEATHSIG to the spawning OS
	// thread rather than the parent process (golang/go#27505). The inherited
	// death-pipe FD 3 handles parent SIGKILL without spurious thread-exit kills.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		_ = rPipe.Close()
		_ = wPipe.Close()
		return nil, err
	}
	_ = rPipe.Close()

	proc := newManagedProcess(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = wPipe.Close()
	})

	go func() {
		waitErr := cmd.Wait()
		_ = wPipe.Close()
		proc.finish(wrapExitErr(waitErr))
	}()

	return proc, nil
}

// Main is the entrypoint for `<binary> reap --parent-fd=3 --grace=5s -- <argv...>`.
func Main(args []string) int {
	fs := flag.NewFlagSet("reap", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	parentFD := fs.Int("parent-fd", -1, "inherited parent death-pipe file descriptor")
	grace := fs.Duration("grace", 5*time.Second, "grace period before SIGKILL sweep")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	cmdArgs := fs.Args()
	if len(cmdArgs) > 0 && cmdArgs[0] == "--" {
		cmdArgs = cmdArgs[1:]
	}
	if len(cmdArgs) == 0 {
		_, _ = fmt.Fprintln(os.Stderr, "reap: missing command")
		return 2
	}
	if *grace < 0 {
		*grace = 0
	}

	// Prevent the target process and its descendants from inheriting the death-pipe FD.
	if *parentFD >= 0 {
		unix.CloseOnExec(*parentFD)
	}

	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "reap: PR_SET_CHILD_SUBREAPER failed: %v\n", err)
		return 126
	}

	sigCh := make(chan os.Signal, 16)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT, syscall.SIGCHLD)
	defer signal.Stop(sigCh)

	parentDead := make(chan struct{})
	if *parentFD >= 0 {
		f := os.NewFile(uintptr(*parentFD), "parent-death-pipe")
		go func() {
			defer f.Close()
			var buf [1]byte
			_, _ = f.Read(buf[:])
			close(parentDead)
		}()
	}

	// Bail out before spawning if stop/death already arrived.
	select {
	case sig := <-sigCh:
		if s, ok := sig.(syscall.Signal); ok && (s == syscall.SIGTERM || s == syscall.SIGINT) {
			return 128 + int(s)
		}
	case <-parentDead:
		return 143
	default:
	}

	cmd := exec.Command(cmdArgs[0], cmdArgs[1:]...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "reap: start %s: %v\n", cmdArgs[0], err)
		return 127
	}
	// Never call cmd.Wait(): this loop is the sole owner of Wait4(-1, WNOHANG).
	childPID := cmd.Process.Pid
	myPID := os.Getpid()
	myPGID, _ := unix.Getpgid(myPID)

	childExited := false
	exitCode := 0
	stopRequested := false

	reapAvailable := func() (allGone bool) {
		for {
			var ws unix.WaitStatus
			wpid, err := unix.Wait4(-1, &ws, unix.WNOHANG, nil)
			if errors.Is(err, unix.ECHILD) {
				return true
			}
			if err != nil {
				if errors.Is(err, unix.EINTR) {
					continue
				}
				return false
			}
			if wpid == 0 {
				return false
			}
			if wpid == childPID {
				childExited = true
				if !stopRequested {
					switch {
					case ws.Exited():
						exitCode = ws.ExitStatus()
					case ws.Signaled():
						exitCode = 128 + int(ws.Signal())
					default:
						exitCode = 1
					}
				}
			}
		}
	}

	// Phase 1: wait for direct child exit, stop signal, or parent death-pipe EOF.
	poll := time.NewTicker(50 * time.Millisecond)
	defer poll.Stop()
	for !childExited && !stopRequested {
		allGone := reapAvailable()
		if childExited && allGone {
			return exitCode
		}
		if childExited {
			break
		}
		select {
		case sig := <-sigCh:
			if s, ok := sig.(syscall.Signal); ok && (s == syscall.SIGTERM || s == syscall.SIGINT) {
				stopRequested = true
				exitCode = 128 + int(s)
			}
		case <-parentDead:
			stopRequested = true
			exitCode = 143
		case <-poll.C:
		}
	}

	// Re-check immediately; if no descendants remain, return without touching /proc.
	if reapAvailable() && childExited {
		return exitCode
	}

	// Phase 2: graceful SIGTERM when requested or when the direct child exited 0
	// with lingering background helpers. Non-zero direct child exit uses 0ms grace.
	effectiveGrace := *grace
	if childExited && exitCode != 0 && !stopRequested {
		effectiveGrace = 0
	}

	if effectiveGrace > 0 {
		if !childExited {
			_ = unix.Kill(-childPID, unix.SIGTERM)
		}
		signalDescendants(listDescendants(myPID), myPGID, unix.SIGTERM)

		timer := time.NewTimer(effectiveGrace)
		defer timer.Stop()
		gracePoll := time.NewTicker(10 * time.Millisecond)
		defer gracePoll.Stop()

	graceLoop:
		for {
			if reapAvailable() && childExited {
				return exitCode
			}
			select {
			case <-sigCh:
			case <-gracePoll.C:
			case <-timer.C:
				break graceLoop
			}
		}
	}

	// Phase 3: forced SIGKILL sweep across newly discovered descendants until
	// Wait4 reports ECHILD and two consecutive /proc scans find zero survivors.
	_ = unix.Kill(-childPID, unix.SIGKILL)
	sweepPoll := time.NewTicker(2 * time.Millisecond)
	defer sweepPoll.Stop()

	cleanPasses := 0
	for {
		allGone := reapAvailable()
		desc := listDescendants(myPID)
		if allGone && len(desc) == 0 {
			cleanPasses++
			if cleanPasses >= 2 {
				break
			}
			continue
		}
		cleanPasses = 0
		if !childExited {
			_ = unix.Kill(-childPID, unix.SIGKILL)
		}
		signalDescendants(desc, myPGID, unix.SIGKILL)
		_ = reapAvailable()

		select {
		case <-sigCh:
		case <-sweepPoll.C:
		}
	}
	return exitCode
}

type procInfo struct {
	pid  int
	pgid int
}

func signalDescendants(desc []procInfo, myPGID int, sig unix.Signal) {
	killedPGID := make(map[int]struct{}, len(desc))
	for _, d := range desc {
		if d.pgid > 0 && d.pgid != myPGID {
			if _, ok := killedPGID[d.pgid]; !ok {
				killedPGID[d.pgid] = struct{}{}
				_ = unix.Kill(-d.pgid, sig)
			}
		}
		_ = unix.Kill(d.pid, sig)
	}
}

// listDescendants enumerates every descendant of rootPID by combining
// /proc/<rootPID>/task/*/children (across all thread TIDs) with a full
// /proc/[0-9]*/stat integer-ppid process-tree walk.
func listDescendants(rootPID int) []procInfo {
	direct := taskChildren(rootPID)
	childrenByPPID, infoByPID := procStatTree()

	visited := make(map[int]struct{})
	queue := make([]int, 0, len(direct)+len(childrenByPPID[rootPID]))
	enqueue := func(pid int) {
		if pid <= 0 || pid == rootPID {
			return
		}
		if _, seen := visited[pid]; seen {
			return
		}
		visited[pid] = struct{}{}
		queue = append(queue, pid)
	}

	for _, pid := range direct {
		enqueue(pid)
	}
	for _, info := range childrenByPPID[rootPID] {
		enqueue(info.pid)
	}

	out := make([]procInfo, 0, len(queue))
	for head := 0; head < len(queue); head++ {
		pid := queue[head]
		info, ok := infoByPID[pid]
		if !ok {
			pgid, _ := unix.Getpgid(pid)
			info = procInfo{pid: pid, pgid: pgid}
		}
		out = append(out, info)
		for _, child := range childrenByPPID[pid] {
			enqueue(child.pid)
		}
	}
	slices.SortFunc(out, func(a, b procInfo) int { return a.pid - b.pid })
	return out
}

func taskChildren(pid int) []int {
	paths, err := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/children", pid))
	if err != nil || len(paths) == 0 {
		return nil
	}
	var out []int
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		for _, field := range strings.Fields(string(data)) {
			if childPID, err := strconv.Atoi(field); err == nil && childPID > 0 {
				out = append(out, childPID)
			}
		}
	}
	return out
}

func procStatTree() (map[int][]procInfo, map[int]procInfo) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, nil
	}
	byPPID := make(map[int][]procInfo)
	byPID := make(map[int]procInfo)
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 {
			continue
		}
		data, err := os.ReadFile(filepath.Join("/proc", e.Name(), "stat"))
		if err != nil {
			continue
		}
		parsedPID, ppid, pgid, _, ok := parseProcStat(data)
		if !ok {
			continue
		}
		info := procInfo{pid: parsedPID, pgid: pgid}
		byPID[parsedPID] = info
		byPPID[ppid] = append(byPPID[ppid], info)
	}
	return byPPID, byPID
}

// parseProcStat parses "<pid> (<comm>) <state> <ppid> <pgrp> ..." from /proc/<pid>/stat.
// It locates the last ')' so empty comm "()" and comms containing spaces,
// parentheses, or newlines never misalign fields.
func parseProcStat(data []byte) (pid, ppid, pgid int, state byte, ok bool) {
	open := bytes.IndexByte(data, '(')
	close := bytes.LastIndexByte(data, ')')
	if open <= 0 || close <= open || close+2 >= len(data) {
		return 0, 0, 0, 0, false
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data[:open])))
	if err != nil || pid <= 0 {
		return 0, 0, 0, 0, false
	}
	fields := strings.Fields(string(data[close+1:]))
	if len(fields) < 3 || len(fields[0]) == 0 {
		return 0, 0, 0, 0, false
	}
	ppid, err = strconv.Atoi(fields[1])
	if err != nil {
		return 0, 0, 0, 0, false
	}
	pgid, err = strconv.Atoi(fields[2])
	if err != nil {
		return 0, 0, 0, 0, false
	}
	return pid, ppid, pgid, fields[0][0], true
}
