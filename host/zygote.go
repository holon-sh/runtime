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
	z.proc, err = startProc(s.ctx, pyEnv, argv, setEnvMap(env, nil, []string{"PYTHONPATH"}), io.Discard, io.Discard, s.cfg.StopGrace, false)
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
	if s.actor.zygote == nil && !s.startZygote(ctx, pyEnv, env) {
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
	pid, fd, err := s.actor.zygote.fork(ctx, request, outW, errW)
	_ = outW.Close()
	_ = errW.Close()
	if err != nil {
		s.keepZygote("")
		drainPipes()
		return nil
	}
	return newChild(s.ctx, pid, s.cfg.StopGrace, drainPipes, func() error {
		defer func() { _ = unix.Close(fd) }()
		pfd := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		for {
			if _, err := unix.Poll(pfd, -1); err == nil {
				return errors.New("exited")
			}
			time.Sleep(10 * time.Millisecond) // EINTR or ENOMEM
		}
	})
}

// fork returns a new worker and a pidfd for it. The worker runs no app code until the last byte tells it that the pidfd
// is open, and exits if the connection closes first.
func (z *pyZygote) fork(ctx context.Context, request []byte, stdout, stderr *os.File) (pid, fd int, err error) {
	rawConn, err := new(net.Dialer).DialContext(ctx, "unix", z.sock)
	if err != nil {
		return 0, 0, err
	}
	defer rawConn.Close()
	defer context.AfterFunc(ctx, func() { _ = rawConn.Close() })()
	conn := rawConn.(*net.UnixConn)
	if _, _, err = conn.WriteMsgUnix(request, unix.UnixRights(int(stdout.Fd()), int(stderr.Fd())), nil); err != nil {
		return 0, 0, err
	}
	if _, err = fmt.Fscan(conn, &pid); err != nil {
		return 0, 0, err
	}
	if fd, err = unix.PidfdOpen(pid, 0); err != nil {
		return 0, 0, err
	}
	if _, err = conn.Write([]byte{1}); err != nil {
		_ = unix.Close(fd)
	}
	return pid, fd, err
}
