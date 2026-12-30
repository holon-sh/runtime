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
	if z := s.actor.zygote; z != nil {
		s.actor.zygote = nil
		z.proc.Stop()
		_ = os.Remove(z.sock)
	}
}

func (s *Supervisor) spawnApp(ctx context.Context, genDir, pyEnvDir, nodeEnvDir string, argv, appEnv []string, output *outputTail) (*child, string, error) {
	if pyEnvDir == "" || len(argv) != 4 || !slices.Equal(argv[:3], pythonServe) {
		s.stopZygote()
		return s.spawnService(ctx, genDir, nodeEnvDir, argv, appEnv, "", output)
	}
	if z := s.actor.zygote; z != nil {
		stale := z.pyEnv != pyEnvDir
		if z.proc != nil {
			select {
			case <-z.proc.exited:
				stale = true
			default:
			}
		}
		if stale {
			s.stopZygote()
		}
	}
	if s.actor.zygote == nil {
		if err := s.startZygote(ctx, pyEnvDir, appEnv); err != nil {
			return nil, "", err
		}
	}
	if s.actor.zygote.proc == nil {
		return s.spawnService(ctx, genDir, nodeEnvDir, argv, appEnv, "", output)
	}
	return s.reloadZygote(ctx, genDir, argv[3], appEnv, output)
}

func (s *Supervisor) startZygote(ctx context.Context, pyEnvDir string, appEnv []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sock := s.dir("run", fmt.Sprintf("zygote-%d.sock", s.stageSeq.Add(1)))
	argv := []string{filepath.Join(pyEnvDir, "bin", "python"), "-m", "holon.serve", "--zygote", sock}
	env := setEnvMap(appEnv, map[string]string{"PWD": pyEnvDir, "TMPDIR": s.dir("tmp"), "HOME": s.dir("home")}, []string{"PYTHONPATH", "HOST", "PORT"})
	proc, err := startChild(s.ctx, pyEnvDir, argv, env, io.Discard, io.Discard, s.cfg.StopGrace)
	if err == nil {
		err = waitReady(ctx, "unix", sock, proc.Done())
	}
	if err != nil {
		proc.Stop()
		_ = os.Remove(sock)
		if ctx.Err() != nil {
			return err
		}
		s.actor.zygote = &pyZygote{pyEnv: pyEnvDir}
		return nil
	}
	s.actor.zygote = &pyZygote{proc: proc, pyEnv: pyEnvDir, sock: sock}
	return nil
}

func (s *Supervisor) reloadZygote(ctx context.Context, genDir, entry string, appEnv []string, output *outputTail) (*child, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	addr, err := s.allocAddr()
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
	n, _, err := conn.WriteMsgUnix(payload, unix.UnixRights(int(outW.Fd()), int(errW.Fd())), nil)
	_ = outW.Close()
	_ = errW.Close()

	if err == nil && n < len(payload) {
		err = io.ErrShortWrite
	}
	var pid int
	if err == nil {
		_, err = fmt.Fscan(conn, &pid)
	}
	if err == nil && pid <= 1 {
		err = errors.New("invalid pid")
	}
	fail := func(err error) (*child, string, error) {
		drainPipes()
		_, _ = io.WriteString(output, startBuf.String())
		return nil, "", cmp.Or(ctx.Err(), fmt.Errorf("exited before ready: %w", err))
	}
	if err != nil {
		_ = conn.Close()
		s.stopZygote()
		return fail(err)
	}
	fd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		_ = conn.Close()
		killPGID(pid)
		return fail(err)
	}
	if _, err := conn.Write([]byte{1}); err != nil {
		_ = conn.Close()
		killPGID(pid)
		_ = unix.Close(fd)
		s.stopZygote()
		return fail(err)
	}
	stopConn()
	_ = conn.Close()

	return finishStart(ctx, watchWorker(s.ctx, pid, fd, s.cfg.StopGrace, drainPipes), addr, "", outCap, errCap, &startBuf, output)
}

func watchWorker(ctx context.Context, pid, fd int, grace time.Duration, drainPipes func()) *child {
	return newChild(ctx, pid, grace, drainPipes, func() error {
		defer func() { _ = unix.Close(fd) }()
		pfd := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		for {
			switch _, err := unix.Poll(pfd, -1); err {
			case syscall.EINTR:
			case syscall.ENOMEM:
				time.Sleep(10 * time.Millisecond)
			default:
				return errors.New("exited")
			}
		}
	})
}
