package host

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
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
	if len(argv) == 0 {
		return nil, errors.New("empty command")
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	if resolved, ok, err := lookPathInEnv(dir, argv[0], env); err != nil {
		return nil, err
	} else if ok {
		cmd = &exec.Cmd{Path: resolved, Args: slices.Clone(argv)}
	}
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = dir, env, stdout, stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}

	pgid, waited := cmd.Process.Pid, make(chan struct{})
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
	go func() {
		err := cmd.Wait()
		close(waited)
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		drainPGID(pgid)
		if err != nil {
			c.done <- err
		}
		close(c.done)
		close(c.exited)
	}()
	return c, nil
}

func runStep(ctx context.Context, dir string, argv, env []string, out io.Writer, grace time.Duration) error {
	c, err := startChild(ctx, dir, argv, env, out, out, grace)
	if err != nil {
		return err
	}
	err = <-c.Done()
	if ctx != nil && ctx.Err() != nil && err != nil {
		return ctx.Err()
	}
	return err
}

func drainPGID(pgid int) {
	if runtime.GOOS != "linux" {
		return
	}
	for deadline := time.Now().Add(2 * time.Second); pgidAlive(pgid) && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
	}
}

// pgidAlive scans /proc/[0-9]*/stat using the last ')' so empty comm "()" or
// comms containing spaces/parentheses never misalign the integer pgrp field.
func pgidAlive(pgid int) bool {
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

func lookPathInEnv(dir, file string, env []string) (string, bool, error) {
	if file == "" || file == "." || file == ".." || strings.ContainsAny(file, `/\`) {
		return file, false, nil
	}
	for i := len(env) - 1; i >= 0; i-- {
		pathVal, ok := strings.CutPrefix(env[i], "PATH=")
		if !ok {
			continue
		}
		for _, entry := range filepath.SplitList(pathVal) {
			if !filepath.IsAbs(entry) && dir != "" {
				entry = filepath.Join(dir, entry)
			}
			for _, e := range readDir(entry) {
				if e.Name() != file {
					continue
				}
				cand := filepath.Join(entry, e.Name())
				if info, err := os.Stat(cand); err == nil && info.Mode().IsRegular() && info.Mode()&0o111 != 0 {
					if abs, err := filepath.Abs(cand); err == nil {
						return abs, true, nil
					}
					return cand, true, nil
				}
			}
		}
		return "", true, &exec.Error{Name: file, Err: exec.ErrNotFound}
	}
	return file, false, nil
}
