//go:build linux

package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

var (
	pythonServe = []string{".venv/bin/python", "-m", "holon.serve"}
	// workerVars differ between workers of one zygote. They inherit the rest of its environment.
	workerVars = []string{"HOST", "PORT", "PWD", "PATH", "PYTHONPATH"}
)

// forkTimeout bounds the wait for a zygote that does not answer. The app then starts cold.
const forkTimeout = 3 * time.Second

type pyZygote struct {
	proc  *child
	pyEnv string
	sock  string
}

// keepZygote stops the zygote unless it runs in pyEnv.
func (s *Supervisor) keepZygote(pyEnv string) {
	if z := s.actor.zygote; z != nil && z.pyEnv != pyEnv {
		s.actor.zygote = nil
		z.proc.Stop()
		_ = os.Remove(z.sock)
	}
}

// startZygote reports whether a zygote now runs in pyEnv, and remembers an SDK that has none.
func (s *Supervisor) startZygote(ctx context.Context, pyEnv string, env []string) bool {
	z := &pyZygote{pyEnv: pyEnv, sock: s.dir("run", fmt.Sprintf("zygote-%d.sock", s.stageSeq.Add(1)))}
	s.actor.zygote = z
	argv := []string{filepath.Join(pyEnv, "bin", "python"), "-m", "holon.serve", "--zygote", z.sock}
	var err error
	// The zygote has no grace to stop, because it may be stuck and has nothing to finish.
	z.proc, err = startProc(s.ctx, pyEnv, argv, setEnvMap(env, nil, []string{"PYTHONPATH"}), io.Discard, io.Discard, 0, false)
	if err == nil {
		err = waitReady(ctx, "unix", z.sock, z.proc.Done())
	}
	if err == nil {
		return true
	}
	s.keepZygote("")
	if ctx.Err() == nil {
		s.actor.coldPyEnv = pyEnv
	}
	return false
}

// forkWorker starts a holon.serve command from the zygote of pyEnv. It returns nil when the command needs a cold start.
func (s *Supervisor) forkWorker(ctx context.Context, pyEnv, dir string, argv, env []string, stdout, stderr io.Writer) *child {
	if pyEnv == "" || pyEnv == s.actor.coldPyEnv || !slices.Equal(argv[:len(argv)-1], pythonServe) {
		return nil
	}
	s.keepZygote(pyEnv)
	started := s.actor.zygote == nil
	if started && !s.startZygote(ctx, pyEnv, env) {
		return nil
	}
	outW, errW, drainPipes, err := openPipes(stdout, stderr)
	if err != nil {
		return nil
	}
	workerEnv := map[string]string{}
	for _, kv := range env {
		if k, v, _ := strings.Cut(kv, "="); slices.Contains(workerVars, k) {
			workerEnv[k] = v
		}
	}
	request, _ := json.Marshal(map[string]any{"entry": argv[len(argv)-1], "cwd": dir, "env": workerEnv})
	pid, wait, err := s.actor.zygote.fork(ctx, request, outW, errW)
	_ = outW.Close()
	_ = errW.Close()
	if err != nil {
		s.keepZygote("")
		drainPipes()
		if started && ctx.Err() == nil {
			s.actor.coldPyEnv = pyEnv
		}
		return nil
	}
	return newChild(s.ctx, pid, s.cfg.StopGrace, drainPipes, wait)
}

// fork returns a new worker and a function that waits for it to end. The worker runs no app code until the last byte
// tells it that its pidfd is open, and exits if the connection closes first.
func (z *pyZygote) fork(ctx context.Context, request []byte, stdout, stderr *os.File) (pid int, wait func() error, err error) {
	ctx, cancel := context.WithTimeout(ctx, forkTimeout)
	defer cancel()
	rawConn, err := new(net.Dialer).DialContext(ctx, "unix", z.sock)
	if err != nil {
		return 0, nil, err
	}
	conn, fd := rawConn.(*net.UnixConn), -1
	release := func() { _, _ = conn.Close(), unix.Close(fd) }
	defer func() {
		if err != nil {
			release()
		}
	}()
	defer context.AfterFunc(ctx, func() { _ = conn.Close() })()
	if _, _, err = conn.WriteMsgUnix(request, unix.UnixRights(int(stdout.Fd()), int(stderr.Fd())), nil); err != nil {
		return 0, nil, err
	}
	if _, err = fmt.Fscanf(conn, "%d\n", &pid); err != nil {
		return 0, nil, err
	}
	if fd, err = unix.PidfdOpen(pid, 0); err != nil {
		return 0, nil, err
	}
	if _, err = conn.Write([]byte{1}); err != nil {
		return 0, nil, err
	}
	return pid, func() error {
		defer release()
		pfd := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		for {
			if _, err := unix.Poll(pfd, -1); err == nil {
				return exitError(conn)
			}
			time.Sleep(10 * time.Millisecond) // EINTR or ENOMEM
		}
	}, nil
}

// exitError describes how a worker ended as exec.Cmd.Wait does. Only the zygote, its parent, can read the wait status.
func exitError(conn net.Conn) error {
	var status unix.WaitStatus
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := fmt.Fscanf(conn, "exit %d\n", &status); err != nil {
		return errors.New("exited") // the zygote has ended or is stuck
	}
	switch {
	case status.Signaled():
		return fmt.Errorf("signal: %s", status.Signal())
	case status.ExitStatus() != 0:
		return fmt.Errorf("exit status %d", status.ExitStatus())
	}
	return nil
}
