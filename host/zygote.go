//go:build linux

package host

import (
	"cmp"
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
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var pythonServe = []string{".venv/bin/python", "-m", "holon.serve"}

type pyZygote struct {
	proc  *child
	pyEnv string
	sock  string
}

func (s *Supervisor) stopZygote() {
	z := s.actor.zygote
	s.actor.zygote = nil
	if z == nil {
		return
	}
	z.proc.Stop()
	if z.sock != "" {
		_ = os.Remove(z.sock)
	}
}

func (s *Supervisor) spawnApp(ctx context.Context, genDir, pyEnvDir, nodeEnvDir string, argv, appEnv []string, output *outputTail) (*child, string, error) {
	if pyEnvDir == "" || len(argv) != 4 || !slices.Equal(argv[:3], pythonServe) {
		s.stopZygote()
		return s.spawnService(ctx, genDir, nodeEnvDir, argv, appEnv, "", output)
	}
	if z := s.actor.zygote; z != nil {
		switch {
		case z.pyEnv != pyEnvDir:
			s.stopZygote()
		case z.proc == nil:
			return s.spawnService(ctx, genDir, nodeEnvDir, argv, appEnv, "", output)
		default:
			select {
			case <-z.proc.Done():
				s.stopZygote()
			default:
			}
		}
	}
	if s.actor.zygote == nil {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		sock := s.dir("run", fmt.Sprintf("zygote-%d.sock", s.stageSeq.Add(1)))
		_ = os.Remove(sock)
		zArgv := []string{filepath.Join(pyEnvDir, "bin", "python"), "-m", "holon.serve", "--zygote", sock}
		zEnv := setEnvMap(appEnv, map[string]string{"PWD": pyEnvDir, "TMPDIR": s.dir("tmp"), "HOME": s.dir("home")}, []string{"PYTHONPATH", "HOST", "PORT"})
		proc, err := startChild(s.ctx, pyEnvDir, zArgv, zEnv, io.Discard, io.Discard, s.cfg.StopGrace)
		if err == nil {
			if err = waitReady(ctx, "unix", sock, proc.Done()); err != nil {
				proc.Stop()
			}
		}
		if err != nil {
			_ = os.Remove(sock)
			if ctx.Err() != nil {
				return nil, "", err
			}
			s.actor.zygote = &pyZygote{pyEnv: pyEnvDir}
			return s.spawnService(ctx, genDir, nodeEnvDir, argv, appEnv, "", output)
		}
		s.actor.zygote = &pyZygote{proc: proc, pyEnv: pyEnvDir, sock: sock}
	}
	return s.reloadZygote(ctx, genDir, argv[3], appEnv, output)
}

func (s *Supervisor) reloadZygote(ctx context.Context, genDir, entry string, appEnv []string, output *outputTail) (*child, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	addr, err := loopbackAddr()
	if err != nil {
		return nil, "", err
	}
	rawConn, err := new(net.Dialer).DialContext(ctx, "unix", s.actor.zygote.sock)
	if err != nil {
		s.stopZygote()
		return nil, "", cmp.Or(ctx.Err(), fmt.Errorf("exited before ready: %w", err))
	}
	conn := rawConn.(*net.UnixConn)
	defer conn.Close()
	stopConn := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopConn()

	var startBuf outputTail
	outCap := newDetachWriter(&startBuf, os.Stdout)
	errCap := newDetachWriter(&startBuf, os.Stderr)
	outW, errW, drainPipes, err := openPipes(outCap, errCap)
	if err != nil {
		return nil, "", err
	}

	host, port, _ := net.SplitHostPort(addr)
	workerEnv := map[string]string{"HOST": host, "PORT": port, "PWD": genDir}
	for _, kv := range appEnv {
		if k, v, ok := strings.Cut(kv, "="); ok && (k == "PYTHONPATH" || k == "PATH") {
			workerEnv[k] = v
		}
	}
	payload, _ := json.Marshal(map[string]any{"entry": entry, "cwd": genDir, "env": workerEnv})
	_, _, err = conn.WriteMsgUnix(payload, unix.UnixRights(int(outW.Fd()), int(errW.Fd())), nil)
	_ = outW.Close()
	_ = errW.Close()

	var pid int
	if err == nil {
		_, err = fmt.Fscan(conn, &pid)
	}
	fail := func(err error) (*child, string, error) {
		drainPipes()
		_, _ = io.WriteString(output, startBuf.String())
		return nil, "", cmp.Or(ctx.Err(), fmt.Errorf("exited before ready: %w", err))
	}
	if err != nil || pid <= 0 {
		_ = conn.Close()
		s.stopZygote()
		return fail(cmp.Or(err, errors.New("invalid pid")))
	}
	fd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		_ = conn.Close()
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		drainPGID(pid)
		return fail(err)
	}
	if _, err := conn.Write([]byte{1}); err != nil {
		_ = conn.Close()
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		drainPGID(pid)
		_ = unix.Close(fd)
		s.stopZygote()
		return fail(err)
	}
	stopConn()
	_ = conn.Close()

	return finishStart(ctx, watchWorker(s.ctx, pid, fd, s.cfg.StopGrace, drainPipes), addr, "", outCap, errCap, &startBuf, output)
}

func watchWorker(ctx context.Context, pid, fd int, grace time.Duration, drainPipes func()) *child {
	waited := make(chan struct{})
	c := newChild(ctx, pid, waited, grace)
	go func() {
		pfd := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		for _, err := unix.Poll(pfd, -1); err == syscall.EINTR; _, err = unix.Poll(pfd, -1) {
		}
		close(waited)
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		drainPGID(pid)
		_ = unix.Close(fd)
		drainPipes()
		c.done <- errors.New("exited")
		close(c.done)
		close(c.exited)
	}()
	return c
}
