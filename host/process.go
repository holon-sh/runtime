package host

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// child represents a supervised process group. Container PID 1 (tini) reaps any
// orphaned descendants once the process group is signaled and drained.
type child struct {
	done     chan error
	exited   chan struct{}
	stopOnce sync.Once
	stopFn   func()
}

func (c *child) Done() <-chan error { return c.done }

func (c *child) Stop() {
	if c != nil {
		c.stopOnce.Do(c.stopFn)
		<-c.exited
	}
}

func startChild(ctx context.Context, dir string, argv, env []string, stdout, stderr io.Writer, grace time.Duration) (*child, error) {
	return startProc(ctx, dir, argv, env, stdout, stderr, grace, false)
}

func openPipes(stdout, stderr io.Writer) (outW, errW *os.File, wait func(), err error) {
	outR, outW, err := os.Pipe()
	if err != nil {
		return nil, nil, nil, err
	}
	var errR *os.File
	if stderr != nil && stderr != stdout {
		errR, errW, err = os.Pipe()
		if err != nil {
			_ = outR.Close()
			_ = outW.Close()
			return nil, nil, nil, err
		}
	} else {
		errW = outW
	}
	var ioWG sync.WaitGroup
	pump := func(r *os.File, w io.Writer) {
		ioWG.Go(func() {
			defer r.Close()
			if w == nil {
				w = io.Discard
			}
			_, _ = io.Copy(w, r)
		})
	}
	pump(outR, stdout)
	if errR != nil {
		pump(errR, stderr)
	}
	return outW, errW, ioWG.Wait, nil
}

func newChild(ctx context.Context, pgid int, waited <-chan struct{}, grace time.Duration) *child {
	c := &child{done: make(chan error, 1), exited: make(chan struct{})}
	c.stopFn = func() {
		_ = syscall.Kill(-pgid, syscall.SIGTERM)
		if grace > 0 {
			timer := time.NewTimer(grace)
			defer timer.Stop()
			select {
			case <-waited:
			case <-timer.C:
			}
		}
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		drainPGID(pgid)
	}
	if ctx != nil && ctx.Done() != nil {
		stopCancel := context.AfterFunc(ctx, func() { c.stopOnce.Do(c.stopFn) })
		go func() { <-c.exited; stopCancel() }()
	}
	return c
}

func startProc(ctx context.Context, dir string, argv, env []string, stdout, stderr io.Writer, grace time.Duration, waitGroup bool) (*child, error) {
	if len(argv) == 0 {
		return nil, errors.New("empty command")
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	outW, errW, drainPipes, err := openPipes(stdout, stderr)
	if err != nil {
		return nil, err
	}

	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = dir, env, outW, errW
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	startErr := cmd.Start()
	_ = outW.Close()
	if errW != outW {
		_ = errW.Close()
	}
	if startErr != nil {
		drainPipes()
		return nil, startErr
	}

	pgid, waited := cmd.Process.Pid, make(chan struct{})
	c := newChild(ctx, pgid, waited, grace)
	go func() {
		err := cmd.Wait()
		close(waited)
		if waitGroup && grace > 0 && (ctx == nil || ctx.Err() == nil) {
			deadline := time.Now().Add(grace)
			for pgidAlive(pgid) && time.Now().Before(deadline) {
				if ctx != nil && ctx.Err() != nil {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err == nil && pgidAlive(pgid) {
				err = errors.New("step left descendant processes running past grace period")
			}
		}
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		drainPGID(pgid)
		drainPipes()
		if err != nil {
			c.done <- err
		}
		close(c.done)
		close(c.exited)
	}()
	return c, nil
}

func runStep(ctx context.Context, dir string, argv, env []string, out io.Writer, grace time.Duration) error {
	c, err := startProc(ctx, dir, argv, env, out, out, grace, true)
	if err != nil {
		return fmt.Errorf("%s failed: %w", commandLine(argv), err)
	}
	err = <-c.Done()
	if ctx != nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("%s failed: %w", commandLine(argv), err)
	}
	return nil
}

// commandLine formats argv as one line, replacing multiline arguments with an ellipsis.
func commandLine(argv []string) string {
	words := make([]string, len(argv))
	for i, w := range argv {
		if strings.Contains(w, "\n") {
			w = "..."
		}
		words[i] = w
	}
	return strings.Join(words, " ")
}

func drainPGID(pgid int) {
	for deadline := time.Now().Add(2 * time.Second); pgidAlive(pgid) && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
	}
}

// pgidAlive reports whether any non-zombie process remains in pgid.
// On Linux it scans /proc/[0-9]*/stat using the last ')' so empty comm "()" or
// comms containing spaces/parentheses never misalign the integer pgrp field.
func pgidAlive(pgid int) bool {
	if runtime.GOOS != "linux" {
		return syscall.Kill(-pgid, 0) == nil
	}
	entries, _ := os.ReadDir("/proc")
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		data, err := os.ReadFile(filepath.Join("/proc", e.Name(), "stat"))
		if err != nil {
			continue
		}
		if end := bytes.LastIndexByte(data, ')'); end > 0 && end+2 < len(data) {
			fields := strings.Fields(string(data[end+1:]))
			if len(fields) >= 3 && fields[0] != "Z" {
				if p, err := strconv.Atoi(fields[2]); err == nil && p == pgid {
					return true
				}
			}
		}
	}
	return false
}
