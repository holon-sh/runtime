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
	"slices"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var (
	pythonServe = []string{".venv/bin/python", "-m", "holon.serve"}
	noZygote    = new(child)
)

func (s *supervisor) dropZygote() *child {
	z := s.zygote
	s.zygote = nil
	if z == noZygote {
		return nil
	}
	return z
}

func (s *supervisor) spawnApp(ctx context.Context, argv []string, output io.Writer) (*child, error) {
	if len(argv) != 4 || !slices.Equal(argv[:3], pythonServe) {
		stop(s.dropZygote())
		return s.spawn(ctx, "application", argv, output)
	}
	if s.zygote == noZygote {
		return s.spawn(ctx, "application", argv, output)
	}
	if s.zygote != nil {
		select {
		case <-s.zygote.done:
			s.zygote = nil
		default:
		}
	}
	if s.zygote == nil {
		sock := s.root + ".zygote.sock"
		_ = os.Remove(sock)
		c, err := s.startChild(ctx, "zygote", "unix", sock, append(argv[:3:3], "--zygote", sock), os.Stdout, os.Stderr)
		if err != nil {
			if ctx.Err() != nil {
				return nil, err
			}
			s.zygote = noZygote
			return s.spawn(ctx, "application", argv, output)
		}
		s.zygote = c
	}
	return s.reloadZygote(ctx, argv[3], output)
}

func (s *supervisor) reloadZygote(ctx context.Context, entry string, output io.Writer) (*child, error) {
	address, err := loopbackAddress()
	if err != nil {
		return nil, err
	}
	rawConn, err := new(net.Dialer).DialContext(ctx, "unix", s.zygote.address)
	if err != nil {
		stop(s.dropZygote())
		return nil, cmp.Or(ctx.Err(), fmt.Errorf("application exited before ready: %w", err))
	}
	conn := rawConn.(*net.UnixConn)
	defer func() { _ = conn.Close() }()
	stopConn := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopConn()
	out, errs, passed, err := pipes(io.MultiWriter(output, os.Stdout), io.MultiWriter(output, os.Stderr))
	if err != nil {
		return nil, err
	}
	host, port, _ := net.SplitHostPort(address)
	payload, _ := json.Marshal(map[string]any{"entry": entry, "env": map[string]string{"HOST": host, "PORT": port}})
	_, _, err = conn.WriteMsgUnix(payload, unix.UnixRights(int(out.Fd()), int(errs.Fd())), nil)
	_ = out.Close()
	_ = errs.Close()
	var pid int
	if err == nil {
		_, err = fmt.Fscan(conn, &pid)
	}
	if err != nil || pid <= 0 {
		passed()
		stop(s.dropZygote())
		return nil, cmp.Or(ctx.Err(), fmt.Errorf("application exited before ready: %w", cmp.Or(err, errors.New("invalid pid"))))
	}
	fd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		passed()
		return nil, fmt.Errorf("application exited before ready: %w", err)
	}
	if _, err := conn.Write([]byte{1}); err != nil {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		_ = unix.Close(fd)
		passed()
		stop(s.dropZygote())
		return nil, cmp.Or(ctx.Err(), fmt.Errorf("application exited before ready: %w", err))
	}
	stopConn()
	_ = conn.Close()
	return watchWorker(ctx, pid, fd, address, passed)
}

func watchWorker(ctx context.Context, pid, fd int, address string, passed func()) (*child, error) {
	alive, cancel := context.WithCancel(context.Background())
	c := &child{name: "application", address: address, exited: "exited", cancel: cancel, done: make(chan struct{})}
	stopCancel := context.AfterFunc(alive, func() {
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		select {
		case <-c.done:
		case <-time.After(5 * time.Second):
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	})
	go func() {
		pfd := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		for _, err := unix.Poll(pfd, -1); err == syscall.EINTR; _, err = unix.Poll(pfd, -1) {
		}
		stopCancel()
		cancel()
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		_ = unix.Close(fd)
		passed()
		close(c.done)
	}()
	if err := c.accepts(ctx, "tcp", address); err != nil {
		return nil, err
	}
	return c, nil
}
