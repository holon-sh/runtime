package host

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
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
			return fmt.Errorf("the install or build failed: %w", err)
		}
	}
	return nil
}

// basis is what a step went by: the entries there were when it last ran to its end, nil if it did not, and the paths among
// them that it opened, in that run or in one before. A step may find that what it made is current without opening again
// what it made that from.
type basis struct {
	entries map[string]entry
	opened  map[string]bool
}

// stands reports whether the step would only repeat its last run if now is what there is, because it opened nothing that
// differs. Nothing shows which files a step looked for that were not there. A script of the project's own may look
// anywhere. What installs its packages looks at the top, and in the directories where it opened something.
func (b *basis) stands(now map[string]entry, anywhere bool) bool {
	differs := since(b.entries, now)
	return b.entries != nil && !slices.ContainsFunc(slices.Concat(differs.Changed, differs.Removed), func(name string) bool {
		_, was := b.entries[name]
		_, is := now[name]
		if b.opened[name] || was && is {
			return b.opened[name]
		}
		at := filepath.Dir(name)
		for at != "." && !b.entries[at].mode.IsDir() {
			at = filepath.Dir(at)
		}
		return anywhere || at == "." || b.opened[at]
	})
}

// step runs commands, which find entries in the source directory, and notes what they went by.
func (s *supervisor) step(ctx context.Context, b *basis, entries map[string]entry, commands [][]string, output io.Writer) error {
	if b.entries = nil; b.opened == nil {
		b.opened = map[string]bool{}
	}
	watcher, _ := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	defer func() { _ = unix.Close(watcher) }()
	watched := map[uint32]string{}
	for name, brought := range entries {
		// A tool that links to a file instead of copying it does not open it, but that changes the file's attributes.
		watch, err := unix.InotifyAddWatch(watcher, filepath.Join(s.root, name), unix.IN_OPEN|unix.IN_ATTRIB|unix.IN_ONESHOT|unix.IN_DONT_FOLLOW)
		watched[uint32(watch)] = name
		// Nothing shows who reads a link. What cannot be watched counts as opened.
		b.opened[name] = b.opened[name] || err != nil || brought.mode.Type() == fs.ModeSymlink
	}
	err := s.run(ctx, commands, output)
	events := make([]byte, 64<<10)
	for n, _ := unix.Read(watcher, events); n > 0; n, _ = unix.Read(watcher, events) {
		// https://man7.org/linux/man-pages/man7/inotify.7.html
		for event := events[:n]; len(event) > 0; event = event[unix.SizeofInotifyEvent+binary.NativeEndian.Uint32(event[12:]):] {
			names := []string{watched[binary.NativeEndian.Uint32(event)]}
			if binary.NativeEndian.Uint32(event[4:])&unix.IN_Q_OVERFLOW != 0 {
				names = slices.Collect(maps.Keys(entries))
			}
			for _, name := range names {
				b.opened[name], b.opened[filepath.Dir(name)] = true, true
			}
		}
	}
	// A run that failed may have left something that the next one goes on from.
	if err == nil {
		b.entries = entries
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
// supervisor's: exec's own would keep Wait until the last process that holds them has ended. passed returns when all
// that was printed is passed on. A process that outlives the command and still holds a pipe finds it closed soon after.
func start(command *exec.Cmd, stdout, stderr io.Writer) (passed func(), err error) {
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
	out := pipe(stdout)
	errs := out
	if stderr != stdout {
		errs = pipe(stderr)
	}
	if err == nil {
		command.Stdout, command.Stderr = out, errs
		err = command.Start()
	}
	_ = out.Close()
	_ = errs.Close()
	return func() {
		for _, reader := range readers {
			_ = reader.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		}
		passing.Wait()
	}, err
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
	command *exec.Cmd
	cancel  context.CancelFunc
	done    chan struct{}
}

// launch starts the app and waits until it accepts connections.
func (s *supervisor) launch(ctx context.Context, running runtimecontract.Reload, argv []string, output io.Writer) error {
	app, err := s.spawn("application", argv, output)
	if err == nil {
		err = app.accepts(ctx, "tcp", app.address)
	}
	if err != nil {
		return err
	}
	target := &url.URL{Scheme: "http", Host: app.address}
	app.serve(&s.app, running, &httputil.ReverseProxy{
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
	})
	return nil
}

// spawn starts argv in the source directory, with a loopback HOST and PORT of its own. What it prints goes to the pod's
// log, and to output for whoever asked for it.
func (s *supervisor) spawn(name string, argv []string, output io.Writer, env ...string) (*child, error) {
	address, err := loopbackAddress()
	if err != nil {
		return nil, err
	}
	host, port, _ := net.SplitHostPort(address)
	alive, cancel := context.WithCancel(context.Background())
	command := s.command(alive, argv, append(env, "HOST="+host, "PORT="+port)...)
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGTERM) }
	command.WaitDelay = 5 * time.Second
	passed, err := start(command, io.MultiWriter(output, os.Stdout), io.MultiWriter(output, os.Stderr))
	if err != nil {
		cancel()
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	c := &child{name: name, address: address, command: command, cancel: cancel, done: make(chan struct{})}
	go func() {
		_ = command.Wait()
		_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
		passed()
		close(c.done)
	}()
	return c, nil
}

// accepts waits until the child accepts connections at address, and stops one that does not.
func (c *child) accepts(ctx context.Context, network, address string) error {
	err := dial(ctx, network, address, c.done)
	if err == nil {
		return nil
	}
	c.stop()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%s exited before ready: %v", c.name, c.command.ProcessState)
}

// serve has the child answer the requests for slot with handler, until it exits or the loop takes it out of there.
func (c *child) serve(slot *atomic.Pointer[child], running runtimecontract.Reload, handler http.Handler) {
	c.running, c.Handler = running, handler
	slot.Store(c)
	go func() {
		<-c.done
		if slot.CompareAndSwap(c, nil) {
			fmt.Fprintln(os.Stderr, c.name, "exited:", c.command.ProcessState)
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

// stop asks the child's process group to end, kills what remains of it after five seconds, and waits for the child.
func (c *child) stop() {
	if c != nil {
		c.cancel()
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
