package host

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
)

// stepGrace is how long the processes a step's first one left running have to finish.
var stepGrace = 10 * time.Second

// errCut marks a step that was ended before it was over.
var errCut = errors.New("cut short")

// run runs commands one after another until ctx ends. While the pod returns to its record, it starts none once a request
// waits that the return gives way to. A step that was cut short leaves no directory to go on from, nor does a build's
// step that failed: a reload goes on from what one left, as in a working directory, but a build must not ship it.
func (s *supervisor) run(ctx context.Context, commands [][]string, output io.Writer) error {
	for _, argv := range commands {
		if s.returning && s.waiting.Load() != 0 {
			return errGaveWay
		}
		if err := s.finish(ctx, argv, output, output); err != nil {
			s.held.torn = s.held.profile == recipe.Deployment || errors.Is(err, errCut)
			return fmt.Errorf("%s failed: %w", line(argv), err)
		}
	}
	return nil
}

// line is argv as one line, to name the command by. An argument of several lines, such as the program that runs a hook,
// shows as an ellipsis.
func line(argv []string) string {
	var words []string
	for _, word := range argv {
		if strings.Contains(word, "\n") {
			word = "..."
		}
		words = append(words, word)
	}
	return strings.Join(words, " ")
}

// install runs commands in the project that is there, and notes what they open of it.
func (s *supervisor) install(ctx context.Context, commands [][]string, output io.Writer) error {
	watcher, _ := unix.InotifyInit1(unix.IN_CLOEXEC)
	defer func() { _ = unix.Close(watcher) }()
	watches := map[string]int{}
	for name := range s.held.entries {
		// Linking to a file instead of copying it does not open it, but changes its attributes.
		watches[name], _ = unix.InotifyAddWatch(watcher, filepath.Join(s.root, name), unix.IN_OPEN|unix.IN_ATTRIB|unix.IN_ONESHOT|unix.IN_DONT_FOLLOW)
	}
	err := s.run(ctx, commands, output)
	for name, watch := range watches {
		// A watch that fired is gone, and one that could not be set never was there. Nothing shows who follows a link.
		if _, err := unix.InotifyRmWatch(watcher, uint32(watch)); err != nil || s.held.entries[name].mode.Type() == fs.ModeSymlink {
			s.held.opened[name] = true
		}
	}
	return err
}

// finish runs a step, which is all the processes of its group, also those its first one did not wait for: what they
// make is the step's result. The step fails if ctx ends, or if any of them still runs after stepGrace, and none of
// them outlives it.
func (s *supervisor) finish(ctx context.Context, argv []string, stdout, stderr io.Writer) error {
	command := s.command(ctx, argv)
	passed, err := start(command, stdout, stderr)
	if err != nil {
		passed()
		return err
	}
	err = command.Wait()
	patience := time.Now().Add(stepGrace)
	for left := remains(command.Process.Pid); left != ""; left = remains(command.Process.Pid) {
		if ctx.Err() != nil || time.Now().After(patience) {
			err = fmt.Errorf("%w: it left %s running, which had not ended %s later", errCut, left, stepGrace)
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
// supervisor's: exec's own would keep Wait until the last process that holds them has ended. passed returns when all
// that was printed is passed on. A process that outlives the command and still holds a pipe finds it closed soon after.
func start(command *exec.Cmd, stdout, stderr io.Writer) (func(), error) {
	out, errs, passed, err := pipes(stdout, stderr)
	if err != nil {
		return passed, err
	}
	command.Stdout, command.Stderr = out, errs
	err = command.Start()
	_ = out.Close()
	_ = errs.Close()
	return passed, err
}

func pipes(stdout, stderr io.Writer) (out, errs *os.File, passed func(), err error) {
	var passing sync.WaitGroup
	var readers []*os.File
	pipe := func(to io.Writer) *os.File {
		reader, writer, failed := os.Pipe()
		if failed != nil {
			err = failed
			return nil
		}
		readers = append(readers, reader)
		passing.Go(func() {
			_, _ = io.Copy(to, reader)
			_ = reader.Close()
		})
		return writer
	}
	out = pipe(stdout)
	errs = out
	if stderr != stdout {
		errs = pipe(stderr)
	}
	passed = func() {
		for _, reader := range readers {
			_ = reader.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		}
		passing.Wait()
	}
	if err != nil {
		_ = out.Close()
		_ = errs.Close()
		passed()
	}
	return out, errs, passed, err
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

// child is a process that answers requests: the app, or the development server of its page.
type child struct {
	http.Handler
	name, address string
	// running is the reload that the app runs, without the hook, and the Mount of what a page server serves. The loop
	// alone uses it.
	running runtimecontract.Reload
	exited  string
	cancel  context.CancelFunc
	done    chan struct{}
}

var discardLog = log.New(io.Discard, "", 0)

func (s *supervisor) launch(ctx context.Context, running runtimecontract.Reload, steps recipe.Recipe, startApp bool, output io.Writer) error {
	startPage := s.paged.Load() && s.page.Load() == nil
	if !startApp && !startPage {
		return nil
	}
	return s.unasked(ctx, func(ctx context.Context) error {
		g, ctx := errgroup.WithContext(ctx)
		var app, page *child
		var appErr error
		var appSaid, pageSaid tail
		if startApp {
			g.Go(func() error {
				app, appErr = s.spawnApp(ctx, steps.Start, &appSaid)
				return appErr
			})
		}
		if startPage {
			g.Go(func() (err error) {
				page, err = s.spawnPage(ctx, steps.Serve, running.Mount, &pageSaid)
				return err
			})
		}
		if err := g.Wait(); err != nil {
			stop(app, page)
			said := &pageSaid
			if err == appErr {
				said = &appSaid
			}
			_, _ = io.WriteString(output, said.String())
			return err
		}
		if app != nil {
			app.serve(&s.app, running, s.appHandler(&url.URL{Scheme: "http", Host: app.address}))
		}
		if page != nil {
			page.serve(&s.page, runtimecontract.Reload{Mount: running.Mount}, s.pageHandler(&url.URL{Scheme: "http", Host: page.address, Path: running.Mount}))
		}
		return nil
	})
}

func (s *supervisor) appHandler(target *url.URL) http.Handler {
	return &httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.Host = p.In.Host
			p.Out.Header["X-Forwarded-Host"] = p.In.Header["X-Forwarded-Host"]
			p.Out.Header["X-Forwarded-Proto"] = p.In.Header["X-Forwarded-Proto"]
		},
		Transport: s.client.Transport, FlushInterval: -1, ErrorLog: discardLog,
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "Application unavailable", http.StatusBadGateway)
		},
	}
}

func (s *supervisor) startChild(ctx context.Context, name, network, address string, argv []string, stdout, stderr io.Writer, env ...string) (*child, error) {
	alive, cancel := context.WithCancel(context.Background())
	command := s.command(alive, argv, env...)
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGTERM) }
	command.WaitDelay = 5 * time.Second
	passed, err := start(command, stdout, stderr)
	if err != nil {
		cancel()
		passed()
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	c := &child{name: name, address: address, cancel: cancel, done: make(chan struct{})}
	go func() {
		_ = command.Wait()
		_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
		passed()
		c.exited = fmt.Sprint(command.ProcessState)
		close(c.done)
	}()
	if err := c.accepts(ctx, network, address); err != nil {
		return nil, err
	}
	return c, nil
}

func (s *supervisor) spawn(ctx context.Context, name string, argv []string, output io.Writer, env ...string) (*child, error) {
	address, err := loopbackAddress()
	if err != nil {
		return nil, err
	}
	host, port, _ := net.SplitHostPort(address)
	return s.startChild(ctx, name, "tcp", address, argv, io.MultiWriter(output, os.Stdout), io.MultiWriter(output, os.Stderr), append(env, "HOST="+host, "PORT="+port)...)
}

// accepts waits until the child accepts connections at address, and stops one that does not.
func (c *child) accepts(ctx context.Context, network, address string) error {
	if dial(ctx, network, address, c.done) == nil {
		return nil
	}
	stop(c)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%s exited before ready: %s", c.name, c.exited)
}

// serve has the child answer the requests for slot with handler, until it exits or the loop takes it out of there.
func (c *child) serve(slot *atomic.Pointer[child], running runtimecontract.Reload, handler http.Handler) {
	c.running, c.Handler = running, handler
	slot.Store(c)
	go func() {
		<-c.done
		if slot.CompareAndSwap(c, nil) {
			fmt.Fprintln(os.Stderr, c.name, "exited:", c.exited)
		}
	}()
}

// dial waits until address accepts connections, or fails once done closes or ctx ends.
func dial(ctx context.Context, network, address string, done <-chan struct{}) error {
	for {
		if connection, err := new(net.Dialer).DialContext(ctx, network, address); err == nil {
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

func stop(children ...*child) {
	var live []*child
	for _, c := range children {
		if c != nil {
			c.cancel()
			live = append(live, c)
		}
	}
	for _, c := range live {
		<-c.done
	}
}

// loopbackAddress reserves a free loopback port for a child.
func loopbackAddress() (string, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	return listener.Addr().String(), listener.Close()
}
