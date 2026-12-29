//go:build !linux

package reaper

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func startPlatform(_ string, dir string, argv, env []string, stdout, stderr io.Writer, grace time.Duration) (*ManagedProcess, error) {
	resolved, handled, err := resolveInEnvPath(dir, argv[0], env)
	if err != nil {
		return nil, err
	}
	var cmd *exec.Cmd
	if handled {
		cmd = &exec.Cmd{
			Path: resolved,
			Args: slices.Clone(argv),
		}
	} else {
		cmd = exec.Command(argv[0], argv[1:]...)
	}
	cmd.Dir = dir
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	closeWriters, drain, err := attachPipes(cmd, stdout, stderr)
	if err != nil {
		return nil, err
	}
	err = cmd.Start()
	closeWriters()
	if err != nil {
		drain()
		return nil, err
	}

	pid := cmd.Process.Pid
	doneWait := make(chan struct{})
	stopCh := make(chan struct{})

	proc := newManagedProcess(func() {
		close(stopCh)
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		if grace > 0 {
			timer := time.NewTimer(grace)
			defer timer.Stop()
			select {
			case <-doneWait:
				return
			case <-timer.C:
			}
		}
		_ = syscall.Kill(-pid, syscall.SIGKILL)
	})

	go func() {
		waitErr := cmd.Wait()
		close(doneWait)

		var ee *exec.ExitError
		nonZero := waitErr != nil && (!errors.As(waitErr, &ee) || ee.ExitCode() != 0)
		select {
		case <-stopCh:
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		default:
			if nonZero {
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			} else if syscall.Kill(-pid, 0) == nil {
				_ = syscall.Kill(-pid, syscall.SIGTERM)
				if grace > 0 {
					deadline := time.Now().Add(grace)
					for time.Now().Before(deadline) && syscall.Kill(-pid, 0) == nil {
						time.Sleep(10 * time.Millisecond)
					}
				}
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			}
		}
		drain()
		proc.finish(wrapExitErr(waitErr))
	}()

	return proc, nil
}

// attachPipes connects stdout/stderr through pipes owned by the caller so a
// lingering background process holding stdio cannot hang cmd.Wait on non-Linux.
func attachPipes(cmd *exec.Cmd, stdout, stderr io.Writer) (closeWriters func(), drain func(), err error) {
	var wg sync.WaitGroup
	var readers []*os.File
	var writers []*os.File

	closeWriters = func() {
		for _, w := range writers {
			_ = w.Close()
		}
		writers = nil
	}

	makePipe := func(dst io.Writer) (*os.File, error) {
		if dst == nil {
			return nil, nil
		}
		r, w, pipeErr := os.Pipe()
		if pipeErr != nil {
			return nil, pipeErr
		}
		readers = append(readers, r)
		writers = append(writers, w)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer r.Close()
			_, _ = io.Copy(dst, r)
		}()
		return w, nil
	}

	outW, err := makePipe(stdout)
	if err != nil {
		closeWriters()
		return func() {}, func() {}, err
	}
	var errW *os.File
	if stderr != nil && sameWriter(stdout, stderr) {
		errW = outW
	} else {
		errW, err = makePipe(stderr)
		if err != nil {
			closeWriters()
			return func() {}, func() {}, err
		}
	}
	cmd.Stdout = outW
	cmd.Stderr = errW

	drain = func() {
		for _, r := range readers {
			_ = r.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		}
		wg.Wait()
	}
	return closeWriters, drain, nil
}

func sameWriter(a, b io.Writer) (same bool) {
	defer func() {
		if recover() != nil {
			same = false
		}
	}()
	return a == b
}

func resolveInEnvPath(dir, file string, env []string) (string, bool, error) {
	if strings.ContainsRune(file, filepath.Separator) {
		return file, false, nil
	}
	pathVal, hasPath := lookupEnv(env, "PATH")
	if !hasPath {
		return file, false, nil
	}
	for _, entry := range filepath.SplitList(pathVal) {
		if entry == "" {
			entry = "."
		}
		searchDir := entry
		if !filepath.IsAbs(searchDir) && dir != "" {
			searchDir = filepath.Join(dir, searchDir)
		}
		candidate := filepath.Join(searchDir, file)
		info, err := os.Stat(candidate)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&0o111 == 0 {
			continue
		}
		if unix.Access(candidate, unix.X_OK) != nil {
			continue
		}
		if !filepath.IsAbs(candidate) {
			if abs, absErr := filepath.Abs(candidate); absErr == nil {
				candidate = abs
			}
		}
		return candidate, true, nil
	}
	return "", true, &exec.Error{Name: file, Err: exec.ErrNotFound}
}

func lookupEnv(env []string, key string) (string, bool) {
	prefix := key + "="
	for i := len(env) - 1; i >= 0; i-- {
		if val, ok := strings.CutPrefix(env[i], prefix); ok {
			return val, true
		}
	}
	return "", false
}

// Main provides a process-group fallback for `<binary> reap` on non-Linux systems.
func Main(args []string) int {
	fs := flag.NewFlagSet("reap", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	_ = fs.Int("parent-fd", -1, "unused on non-Linux")
	grace := fs.Duration("grace", 5*time.Second, "grace period before SIGKILL")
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
	proc, err := startPlatform("", "", cmdArgs, nil, os.Stdout, os.Stderr, *grace)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "reap: %v\n", err)
		return 127
	}
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigCh)

	select {
	case err = <-proc.Done():
	case sig := <-sigCh:
		_ = proc.Stop()
		if s, ok := sig.(syscall.Signal); ok {
			return 128 + int(s)
		}
		return 143
	}
	if err == nil {
		return 0
	}
	var ee *ExitError
	if errors.As(err, &ee) {
		return ee.Code
	}
	return 1
}
