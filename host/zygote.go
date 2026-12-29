package host

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/holon-sh/protocol"
	"golang.org/x/sys/unix"
)

var (
	pythonServe = []string{".venv/bin/python", "-m", "holon.serve"}
	noZygote    = new(zygote)
)

type zygote struct {
	*child
	control  *http.Client
	out, err tee
}

type tee struct {
	mu sync.Mutex
	to io.Writer
}

func (t *tee) set(to io.Writer) {
	t.mu.Lock()
	t.to = to
	t.mu.Unlock()
}

func (t *tee) Write(p []byte) (int, error) {
	t.mu.Lock()
	to := t.to
	t.mu.Unlock()
	return to.Write(p)
}

func (s *supervisor) dropZygote() *child {
	z := s.zygote
	s.zygote = nil
	if z == nil {
		return nil
	}
	return z.child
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
		z := &zygote{control: controlClient(sock), out: tee{to: io.Discard}, err: tee{to: io.Discard}}
		c, err := s.startChild(ctx, "zygote", "unix", sock, append(slices.Clone(pythonServe), "--zygote", sock), &z.out, &z.err)
		if err != nil {
			if ctx.Err() != nil {
				return nil, err
			}
			s.zygote = noZygote
			return s.spawn(ctx, "application", argv, output)
		}
		z.child, s.zygote = c, z
	}
	return s.reloadZygote(ctx, argv[3], output)
}

func (s *supervisor) reloadZygote(ctx context.Context, entry string, output io.Writer) (*child, error) {
	z := s.zygote
	z.out.set(io.MultiWriter(output, os.Stdout))
	z.err.set(io.MultiWriter(output, os.Stderr))
	defer func() {
		z.out.set(os.Stdout)
		z.err.set(os.Stderr)
	}()
	body, _ := json.Marshal(struct {
		Entry string `json:"entry"`
		Host  string `json:"host"`
		Port  int    `json:"port"`
	}{Entry: entry, Host: "127.0.0.1"})
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://zygote/reload", bytes.NewReader(body))
	request.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	response, err := z.control.Do(request)
	if err != nil {
		stop(s.dropZygote())
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("application exited before ready: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	var reply struct {
		PID   int    `json:"pid"`
		Host  string `json:"host"`
		Port  int    `json:"port"`
		Error string `json:"error"`
	}
	if err := json.UnmarshalRead(response.Body, &reply); err == nil {
		if response.StatusCode == http.StatusOK && reply.PID > 0 && reply.Port > 0 {
			return watchWorker(reply.PID, net.JoinHostPort(cmp.Or(reply.Host, "127.0.0.1"), strconv.Itoa(reply.Port))), nil
		}
		if response.StatusCode == http.StatusInternalServerError {
			time.Sleep(20 * time.Millisecond)
			return nil, fmt.Errorf("application exited before ready: %s", cmp.Or(reply.Error, response.Status))
		}
	}
	stop(s.dropZygote())
	return nil, fmt.Errorf("application exited before ready: %s", response.Status)
}

func watchWorker(pid int, address string) *child {
	done := make(chan struct{})
	fd, err := unix.PidfdOpen(pid, unix.PIDFD_NONBLOCK)
	if err != nil {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		close(done)
		return &child{name: "application", address: address, exited: "exited", cancel: func() {}, done: done}
	}
	f := os.NewFile(uintptr(fd), "pidfd")
	alive, cancel := context.WithCancel(context.Background())
	c := &child{name: "application", address: address, exited: "exited", cancel: cancel, done: done}
	stopCancel := context.AfterFunc(alive, func() {
		_ = syscall.Kill(-pid, syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	})
	go func() {
		if rc, err := f.SyscallConn(); err == nil {
			_ = rc.Read(func(u uintptr) bool {
				pfd := []unix.PollFd{{Fd: int32(u), Events: unix.POLLIN}}
				n, _ := unix.Poll(pfd, 0)
				return n != 0
			})
		}
		stopCancel()
		cancel()
		_ = f.Close()
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		close(done)
	}()
	return c
}
