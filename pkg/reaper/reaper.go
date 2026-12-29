package reaper

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"sync"
	"time"
)

// ExitError reports a non-zero exit status from a reaped process while
// preserving the underlying *exec.ExitError for callers using errors.As.
type ExitError struct {
	Code int
	Err  error
}

func (e *ExitError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return fmt.Sprintf("exit status %d", e.Code)
}

func (e *ExitError) ExitCode() int { return e.Code }

func (e *ExitError) Unwrap() error { return e.Err }

func wrapExitErr(err error) error {
	if err == nil {
		return nil
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return &ExitError{Code: ee.ExitCode(), Err: ee}
	}
	return err
}

// ManagedProcess represents a running process tree supervised by the reaper.
type ManagedProcess struct {
	done     chan error
	exited   chan struct{}
	stopOnce sync.Once
	stopFn   func()

	mu  sync.Mutex
	err error
}

func newManagedProcess(stopFn func()) *ManagedProcess {
	return &ManagedProcess{
		done:   make(chan error, 1),
		exited: make(chan struct{}),
		stopFn: stopFn,
	}
}

func (p *ManagedProcess) finish(err error) {
	p.mu.Lock()
	p.err = err
	p.mu.Unlock()
	if err != nil {
		p.done <- err
	}
	close(p.done)
	close(p.exited)
}

// Done returns a channel that yields the terminal error (if any) and closes
// once the managed process and all of its descendants have been reaped.
func (p *ManagedProcess) Done() <-chan error {
	return p.done
}

// Err returns the terminal error of the managed process once it has exited.
func (p *ManagedProcess) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

// Stop terminates the managed process and its entire descendant tree, waiting
// until all descendants have been reaped. It is safe to call multiple times.
func (p *ManagedProcess) Stop() error {
	if p == nil {
		return nil
	}
	p.stopOnce.Do(p.stopFn)
	<-p.exited
	return nil
}

// StartProcess launches argv inside a supervised process subtree.
// On Linux it invokes `<exe> reap --parent-fd=3 --grace=<grace> -- <argv...>`.
// When exe is empty it defaults to the current executable.
func StartProcess(ctx context.Context, exe string, dir string, argv, env []string, stdout, stderr io.Writer, grace time.Duration) (*ManagedProcess, error) {
	if len(argv) == 0 {
		return nil, errors.New("reaper: empty argv")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if grace < 0 {
		grace = 0
	}
	proc, err := startPlatform(exe, dir, argv, env, stdout, stderr, grace)
	if err != nil {
		return nil, err
	}
	if ctx != nil && ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				proc.stopOnce.Do(proc.stopFn)
			case <-proc.exited:
			}
		}()
	}
	return proc, nil
}

// RunStep runs argv to completion inside a supervised process subtree,
// combining stdout and stderr into out and reaping all descendants before returning.
func RunStep(ctx context.Context, exe string, dir string, argv, env []string, out io.Writer, grace time.Duration) error {
	var w io.Writer
	if out != nil {
		w = &lockedWriter{w: out}
	}
	proc, err := StartProcess(ctx, exe, dir, argv, env, w, w, grace)
	if err != nil {
		return err
	}
	err = <-proc.Done()
	if ctx != nil && ctx.Err() != nil && err != nil {
		return ctx.Err()
	}
	return err
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
