package host

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
)

// stepGrace is how long the processes a step's first one left running have to finish.
var stepGrace = 10 * time.Second

// errCut marks a step that was ended before it was over.
var errCut = errors.New("cut short")

// run runs commands one after another until tools ends, and starts none once ctx has ended. A step that was cut short
// leaves no directory to go on from, nor does a build's step that failed: a reload goes on from what one left, as in a
// working directory, but a build must not ship it.
func (s *supervisor) run(ctx, tools context.Context, commands [][]string, output io.Writer) error {
	for _, argv := range commands {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.finish(tools, argv, output, output); err != nil {
			s.held.torn = s.held.profile == recipe.Deployment || errors.Is(err, errCut)
			return fmt.Errorf("the install or build failed: %w", err)
		}
	}
	return nil
}

// finish runs a step, which is all the processes of its group, also those its first one did not wait for: what they
// make is the step's result. The step fails if ctx ends, or if any of them still runs after stepGrace, and none of
// them outlives it.
func (s *supervisor) finish(ctx context.Context, argv []string, stdout, stderr io.Writer) error {
	command := s.command(ctx, argv)
	passed, err := start(command, stdout, stderr)
	if err != nil {
		return err
	}
	err = command.Wait()
	patience := time.Now().Add(stepGrace)
	for left := remains(command.Process.Pid); left != ""; left = remains(command.Process.Pid) {
		if time.Now().After(patience) {
			err = fmt.Errorf("%w: it left %s running, which had not ended %s later", errCut, left, stepGrace)
		}
		if ctx.Err() != nil || errors.Is(err, errCut) {
			_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
		}
		time.Sleep(20 * time.Millisecond)
	}
	passed()
	if ctx.Err() != nil {
		return fmt.Errorf("%w: %w", errCut, ctx.Err())
	}
	return err
}

// remains names a process of the group that still runs, or nothing. One that has exited and that nothing has waited
// for does not run, unless it has threads left.
func remains(group int) string {
	if syscall.Kill(-group, 0) != nil {
		return ""
	}
	processes, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, name := range processes {
		data, _ := os.ReadFile(name)
		// The name, which may hold anything, is in parentheses. Then come the state, the parent, the process group
		// and, as the eighteenth, the number of threads.
		stat := string(data)
		open, end := strings.IndexByte(stat, '('), strings.LastIndexByte(stat, ')')
		if fields := strings.Fields(stat[end+1:]); len(fields) > 17 && fields[2] == fmt.Sprint(group) && (fields[0] != "Z" || fields[17] != "1") {
			return stat[open+1 : end]
		}
	}
	return ""
}

// command runs argv in the source directory, in a process group of its own that ends with ctx.
func (s *supervisor) command(ctx context.Context, argv []string, env ...string) *exec.Cmd {
	command := exec.CommandContext(ctx, argv[0], argv[1:]...)
	command.Dir, command.Env = s.root, append(append(os.Environ(), "PWD="+s.root), env...)
	if s.held.profile == recipe.Deployment {
		command.Env = append(command.Env, "SOURCE_DATE_EPOCH=0")
	}
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGKILL) }
	return command
}

// start starts command and passes what it prints on to stdout and stderr. The command writes to pipes of the
// supervisor's, so its exit is known at once, whatever it left holding them. passed returns when all that was printed
// before it was called is passed on, or five seconds later if stdout or stderr takes nothing more.
func start(command *exec.Cmd, stdout, stderr io.Writer) (passed func(), err error) {
	var passing sync.WaitGroup
	var readers []*os.File
	onto := func(to io.Writer) *os.File {
		reader, writer, failed := os.Pipe()
		if failed != nil {
			err = failed
			return nil
		}
		readers = append(readers, reader)
		passing.Add(1)
		go pass(to, reader, passing.Done)
		return writer
	}
	out := onto(stdout)
	errs := out
	if stderr != stdout {
		errs = onto(stderr)
	}
	if err == nil {
		command.Stdout, command.Stderr = out, errs
		err = command.Start()
	}
	_ = out.Close()
	_ = errs.Close()
	return func() {
		for _, reader := range readers {
			_ = reader.SetReadDeadline(time.Now())
		}
		done := make(chan struct{})
		go func() { passing.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	}, err
}

// pass writes what comes through the pipe to to, until the pipe is closed or reader gets a deadline. At a deadline it
// writes what the pipe holds then. What comes later is of a process that outlived the one that was started, which
// must not block on a full pipe.
func pass(to io.Writer, reader *os.File, passed func()) {
	defer func() { _ = reader.Close() }()
	// A pipe holds no more than this.
	buffer := make([]byte, 64<<10)
	for {
		n, err := reader.Read(buffer)
		_, _ = to.Write(buffer[:n])
		if errors.Is(err, os.ErrDeadlineExceeded) {
			_ = reader.SetReadDeadline(time.Time{})
			if pipe, err := reader.SyscallConn(); err == nil {
				_ = pipe.Read(func(fd uintptr) bool { n, _ = syscall.Read(int(fd), buffer); return true })
				_, _ = to.Write(buffer[:max(n, 0)])
			}
			passed()
			_, _ = io.Copy(io.Discard, reader)
			return
		}
		if err != nil {
			passed()
			return
		}
	}
}

const tailBytes = 4 << 10

// tail keeps the end of what was written to it: at most tailBytes, from a line's start if a whole line fits.
type tail struct {
	mu   sync.Mutex
	kept []byte
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.kept = append(t.kept, p...)
	if extra := len(t.kept) - tailBytes; extra > 0 {
		t.kept = t.kept[extra:]
		if cut := bytes.IndexByte(t.kept, '\n'); cut >= 0 && cut < len(t.kept)-1 {
			t.kept = t.kept[cut+1:]
		}
	}
	return len(p), nil
}

func (t *tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.kept)
}

type child struct {
	*httputil.ReverseProxy
	// running is what the app was started for: its overlay and whether its page was built.
	running runtimecontract.Reload
	cancel  context.CancelFunc
	done    chan struct{}
}

// launch starts the app and waits until it accepts connections. What the app prints goes to the pod's log, and to
// output for whoever asked for the app.
func (s *supervisor) launch(ctx context.Context, running runtimecontract.Reload, argv []string, output io.Writer) error {
	address, err := loopbackAddress()
	if err != nil {
		return err
	}
	target := &url.URL{Scheme: "http", Host: address}
	alive, cancel := context.WithCancel(context.Background())
	c := &child{running: running, cancel: cancel, done: make(chan struct{})}
	command := s.command(alive, argv, "HOST=127.0.0.1", "PORT="+target.Port())
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGTERM) }
	command.WaitDelay = 5 * time.Second
	passed, err := start(command, io.MultiWriter(output, os.Stdout), io.MultiWriter(output, os.Stderr))
	if err != nil {
		cancel()
		return fmt.Errorf("start application: %w", err)
	}
	go func() {
		_ = command.Wait()
		_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
		passed()
		close(c.done)
	}()
	if err := dial(ctx, address, c.done); err != nil {
		c.stop()
		if ctx.Err() != nil {
			return fault{errors.New("application did not become ready"), http.StatusGatewayTimeout}
		}
		return fmt.Errorf("application exited before ready: %v", command.ProcessState)
	}
	c.ReverseProxy = &httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.Host = p.In.Host
			p.Out.Header["X-Forwarded-Host"] = p.In.Header["X-Forwarded-Host"]
			p.Out.Header["X-Forwarded-Proto"] = p.In.Header["X-Forwarded-Proto"]
		},
		Transport: s.client.Transport, FlushInterval: -1, ErrorLog: log.New(io.Discard, "", 0),
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "Application unavailable", http.StatusBadGateway)
		},
	}
	s.app.Store(c)
	go func() {
		<-c.done
		if s.app.CompareAndSwap(c, nil) {
			fmt.Fprintln(os.Stderr, "application exited:", command.ProcessState)
		}
	}()
	return nil
}

// dial waits until address accepts connections, or fails once done closes or ctx ends.
func dial(ctx context.Context, address string, done <-chan struct{}) error {
	for {
		if connection, err := new(net.Dialer).DialContext(ctx, "tcp", address); err == nil {
			_ = connection.Close()
			return nil
		}
		select {
		case <-done:
			return errors.New("exited before ready")
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// stop asks the app's process group to end, kills what remains of it after five seconds, and waits for the app.
func (c *child) stop() {
	if c != nil {
		c.cancel()
		<-c.done
	}
}

// loopbackAddress reserves a free loopback port for the app.
func loopbackAddress() (string, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	return listener.Addr().String(), listener.Close()
}
