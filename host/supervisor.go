package host

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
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
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/opencontainers/go-digest"
	"oras.land/oras-go/v2/registry/remote"
)

// reloadDirEnv names the directory the development image unpacks the app's source into, and seedEnv the directory
// whose contents it starts from: the toolchains.
const (
	reloadDirEnv = "HOLON_RELOAD_DIR"
	seedEnv      = "HOLON_SOURCE_SEED"
)

type supervisor struct {
	root   string
	client *http.Client
	// app is the running app, which requests are proxied to.
	app atomic.Pointer[child]
	// asked carries the requests whose overlays are staged to the loop, which alone changes the source directory,
	// the app, and the fields below.
	asked chan *job
	held  tree
	// seeded names what the seed puts in the source directory: the toolchains, which no overlay may take the place
	// of. It does not change.
	seeded []string
	// unstartable is the reload that last failed by itself. The pod does not return to it unasked.
	unstartable runtimecontract.Reload
}

// job is a reload or a build that was asked for, with its overlay staged.
type job struct {
	ctx    context.Context
	place  runtimecontract.OverlayRecord
	token  string
	reload runtimecontract.Reload
	// build is what a build asks for, and nil for a reload.
	build *runtimecontract.Build
	next  *staged
	done  chan answer
}

type answer struct {
	status int
	err    error
	reply  runtimecontract.BuildReply
}

// errUnusable marks a source directory the supervisor could neither change nor empty.
var errUnusable = errors.New("the source directory could not be changed")

// Run serves PORT and proxies it to the app, which it starts in the source directory with a loopback HOST and PORT of
// the app's own. The app starts from the overlay this pod's session recorded, or else from the first reload.
func Run(ctx context.Context) error {
	root := os.Getenv(reloadDirEnv)
	if !filepath.IsAbs(root) {
		return errors.New(reloadDirEnv + " must name the source directory")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	s := &supervisor{root: root, client: &http.Client{Transport: transport}, asked: make(chan *job)}
	// A writable volume outlives the container, and what an earlier boot left there is of no use.
	left, _ := filepath.Glob(filepath.Join(filepath.Dir(root), ".[bn]*-*"))
	for _, name := range left {
		if err := remove(name); err != nil {
			return err
		}
	}
	seeded, err := os.ReadDir(os.Getenv(seedEnv))
	if err != nil {
		return err
	}
	for _, entry := range seeded {
		s.seeded = append(s.seeded, entry.Name())
	}
	if err := s.empty(); err != nil {
		return err
	}
	if _, err := where(); err != nil {
		return err
	}
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", ":"+cmp.Or(os.Getenv("PORT"), "3000"))
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler: s, ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	err = s.loop(ctx, served)
	_ = server.Close()
	s.app.Swap(nil).stop()
	return err
}

// loop is the one owner of the source directory and the app. It does what is asked, one request at a time, and
// whenever nothing is asked and no app runs, it returns to the overlay the pod recorded. It ends with the server, or
// over something it cannot put right in place: the container then starts again from nothing.
func (s *supervisor) loop(ctx context.Context, served <-chan error) error {
	for {
		var next *job
		if s.app.Load() == nil {
			var err error
			if next, err = s.restore(ctx); err != nil {
				return err
			}
		}
		if next == nil {
			select {
			case next = <-s.asked:
			case err := <-served:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := s.do(next); err != nil {
			return err
		}
	}
}

// restore reloads the overlay this pod recorded, which is the last one it started and recorded: at boot, and after a
// request that left no app running. It gives way to a request, which it returns: at once where that costs nothing,
// and at the end of a tool that is running, or when the request's patience ends if that is sooner.
func (s *supervisor) restore(ctx context.Context) (*job, error) {
	place, err := where()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	tools, cut := context.WithCancel(context.WithoutCancel(ctx))
	defer cut()
	over, gave := make(chan struct{}), make(chan *job, 1)
	go func() {
		select {
		case asked := <-s.asked:
			cancel()
			patient := context.AfterFunc(asked.ctx, cut)
			<-over
			patient()
			gave <- asked
		case <-ctx.Done():
			cut()
			<-over
			gave <- nil
		case <-over:
			gave <- nil
		}
	}()
	repository := s.repository(place, place.Repository, place.Token)
	var reply runtimecontract.BuildReply
	status := http.StatusOK
	last, err := recorded(ctx, repository, place.Tag)
	if err != nil {
		status = http.StatusBadGateway
	}
	if err == nil && last != nil && *last != s.unstartable {
		var next *staged
		if next, status, err = s.stage(ctx, repository, digest.Digest(last.Source), recipe.Development); err == nil {
			status, err = s.reload(ctx, tools, next, *last, &reply)
		}
	}
	close(over)
	asked := <-gave
	switch {
	case ctx.Err() != nil || err == nil:
		return asked, nil
	case status == http.StatusBadGateway || errors.Is(err, errUnusable):
		return nil, fmt.Errorf("recorded overlay: %w", err)
	}
	s.unstartable = *last
	fmt.Fprint(os.Stderr, reply.Output)
	fmt.Fprintln(os.Stderr, "application did not start:", err)
	return asked, nil
}

// do answers a request whose overlay is staged. A reload that starts is recorded before it is answered, by the pod
// and in the pod's one order of things, so the record and the pod never name different overlays.
func (s *supervisor) do(asked *job) error {
	defer func() { _ = remove(asked.next.dir) }()
	if asked.ctx.Err() != nil {
		return nil
	}
	var a answer
	repository := s.repository(asked.place, asked.place.Repository, asked.token)
	if asked.build != nil {
		a.status, a.err = s.build(asked.ctx, repository, s.repository(asked.place, protocol.BaseRepository, asked.token), asked.next, *asked.build, &a.reply)
	} else {
		a.status, a.err = s.reload(asked.ctx, asked.ctx, asked.next, asked.reload, &a.reply)
		if a.err == nil {
			// The app runs, whether or not who asked for it is still there.
			recording, cancel := context.WithTimeout(context.WithoutCancel(asked.ctx), 30*time.Second)
			if err := record(recording, repository, asked.place.Tag, asked.reload); err != nil {
				a.status, a.err = http.StatusBadGateway, fmt.Errorf("record the save: %w", err)
				s.app.Swap(nil).stop()
			}
			cancel()
		}
		if a.err == nil || asked.ctx.Err() == nil {
			s.unstartable = runtimecontract.Reload{}
		}
		if a.err != nil && asked.ctx.Err() == nil {
			s.unstartable = runtimecontract.Reload{Source: asked.reload.Source, Page: asked.reload.Page}
		}
	}
	asked.done <- a
	if errors.Is(a.err, errUnusable) {
		return a.err
	}
	return nil
}

func (s *supervisor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != runtimecontract.ReloadPath && r.URL.Path != runtimecontract.BuildPath {
		if app := s.app.Load(); app != nil {
			app.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Retry-After", "1")
		http.Error(w, "Application restarting", http.StatusServiceUnavailable)
		return
	}
	a := s.ask(r)
	if a == nil {
		return
	}
	if a.err != nil {
		a.reply.Error = a.err.Error()
	}
	data, _ := json.Marshal(a.reply)
	w.Header().Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(a.status)
	_, _ = w.Write(data)
}

// ask reads what r asks, stages its overlay, and has the loop do it. All that can be refused without the source
// directory is refused here, where it costs the app and the loop nothing. It returns nothing if r's client left.
func (s *supervisor) ask(r *http.Request) *answer {
	// A request this supervisor does not know is refused whole: an API and a pod of different versions fail, and
	// never do half of what was asked.
	asked := &job{ctx: r.Context(), token: r.Header.Get(runtimecontract.RegistryTokenHeader), done: make(chan answer, 1)}
	profile := recipe.Development
	body, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, 64<<10))
	if err == nil && r.URL.Path == runtimecontract.BuildPath {
		asked.build, profile = new(runtimecontract.Build), recipe.Deployment
		err = protocol.DecodeJSONStrict(body, asked.build)
		asked.reload = runtimecontract.Reload{Source: asked.build.Source, Page: asked.build.Page}
	} else if err == nil {
		err = protocol.DecodeJSONStrict(body, &asked.reload)
	}
	if err == nil && !protocol.ValidDigest(asked.reload.Source) {
		err = errors.New("source must be the digest of an overlay")
	}
	if err != nil {
		return &answer{status: http.StatusBadRequest, err: err}
	}
	if asked.place, err = where(); err != nil {
		return &answer{status: http.StatusInternalServerError, err: err}
	}
	var status int
	if asked.next, status, err = s.stage(r.Context(), s.repository(asked.place, asked.place.Repository, asked.token), digest.Digest(asked.reload.Source), profile); err != nil {
		return &answer{status: status, err: err}
	}
	select {
	case s.asked <- asked:
	case <-r.Context().Done():
		_ = remove(asked.next.dir)
		return nil
	}
	select {
	case a := <-asked.done:
		return &a
	case <-r.Context().Done():
		return nil
	}
}

// reload replaces the app with one running asked's overlay, which next holds, and returns once it accepts connections.
// An overlay whose install or build fails, or whose app does not start, leaves no app, and the loop then returns to
// the overlay the pod recorded. The app's hook runs only where asked, which the pod's own return never does. The
// app's tools run until tools ends, which is no sooner than ctx does.
func (s *supervisor) reload(ctx, tools context.Context, next *staged, asked runtimecontract.Reload, reply *runtimecontract.BuildReply) (int, error) {
	running := runtimecontract.Reload{Source: asked.Source, Page: asked.Page}
	if app := s.app.Load(); app != nil && app.running == running {
		return http.StatusOK, remove(next.dir)
	}
	var output tail
	status := http.StatusInternalServerError
	err := s.prepare(ctx, tools, next, asked.Page, asked.Hook, &output)
	if err == nil {
		status, err = s.launch(ctx, running, next.steps.Start, &output)
	}
	reply.Output = string(output)
	if err != nil {
		return status, err
	}
	return http.StatusOK, nil
}

const buildEnvironment = "SOURCE_DATE_EPOCH=0"

// build prepares the overlay next holds as a deployment runs it, and then, as asked, runs a command there and freezes
// the source directory into an image. It leaves no app.
func (s *supervisor) build(ctx context.Context, repository, base *remote.Repository, next *staged, asked runtimecontract.Build, reply *runtimecontract.BuildReply) (int, error) {
	var output tail
	if err := s.prepare(ctx, ctx, next, asked.Page, false, &output, buildEnvironment); err != nil {
		reply.Output = string(output)
		return http.StatusInternalServerError, err
	}
	if len(asked.Run) != 0 {
		command := s.command(ctx, asked.Run, buildEnvironment)
		var stdout bytes.Buffer
		var stderr tail
		command.Stdout, command.Stderr = &stdout, &stderr
		err := finish(ctx, command)
		s.held.torn = ctx.Err() != nil
		if command.ProcessState == nil || ctx.Err() != nil {
			return http.StatusInternalServerError, fmt.Errorf("the run command: %w", err)
		}
		reply.Ran = &runtimecontract.Ran{ExitCode: command.ProcessState.ExitCode(), Stdout: stdout.String(), Stderr: string(stderr)}
	}
	if asked.Freeze != nil {
		image, err := s.freeze(ctx, repository, base, next, asked, &output)
		if err != nil {
			reply.Output = string(output)
			return http.StatusBadGateway, fmt.Errorf("freeze the app: %w", err)
		}
		reply.Image = image.String()
	}
	return http.StatusOK, nil
}

// prepare stops the app, makes the source directory hold next's overlay, and runs the steps of next's recipe that are
// due: the install when what decides it changed, or cannot be known without installing, then the page's build and
// the hook where asked. The directory is a working directory, which the app's tools go on from, with two exceptions
// that start it from the seed: a build is of its source alone, and what a tool that was cut short left is not to be
// gone on from.
func (s *supervisor) prepare(ctx, tools context.Context, next *staged, page, hook bool, output io.Writer, env ...string) error {
	s.app.Swap(nil).stop()
	var err error
	if s.held.torn || s.held.profile != next.profile || next.profile == recipe.Deployment && s.held.source != next.source {
		err = s.empty()
	}
	if err == nil {
		err = s.apply(next)
	}
	if err != nil {
		s.held.torn = true
		return fmt.Errorf("%w: %w", errUnusable, err)
	}
	installed := s.held.installed
	s.held = tree{source: next.source, profile: next.profile, entries: next.entries, torn: true}
	if next.steps.Open || next.install != installed {
		installed = ""
		if err = s.run(ctx, tools, next.steps.Install, output, env...); err == nil {
			installed = next.install
		}
	}
	var after [][]string
	if page {
		after = next.steps.Build
	}
	if hook && next.steps.Hook != nil {
		after = append(after[:len(after):len(after)], next.steps.Hook)
	}
	if err == nil {
		err = s.run(ctx, tools, after, output, env...)
	}
	s.held.installed, s.held.torn = installed, tools.Err() != nil
	if err != nil {
		return fmt.Errorf("the install or build failed: %w", err)
	}
	return nil
}

// launch starts the app and waits until it accepts connections. What an app that does not get there printed goes to
// output, for whoever asked for it.
func (s *supervisor) launch(ctx context.Context, running runtimecontract.Reload, start []string, output io.Writer) (int, error) {
	address, err := loopbackAddress()
	if err != nil {
		return http.StatusInternalServerError, err
	}
	target := &url.URL{Scheme: "http", Host: address}
	alive, cancel := context.WithCancel(context.Background())
	c := &child{running: running, cancel: cancel, done: make(chan struct{})}
	command := s.command(alive, start, "HOST=127.0.0.1", "PORT="+target.Port())
	starting := &startup{}
	stdout, stderr := starting.onto(os.Stdout), starting.onto(os.Stderr)
	command.Stdout, command.Stderr = stdout, stderr
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGTERM) }
	command.WaitDelay = 5 * time.Second
	err = command.Start()
	if stdout != os.Stdout {
		_ = stdout.Close()
	}
	if stderr != os.Stderr {
		_ = stderr.Close()
	}
	if err != nil {
		cancel()
		return http.StatusInternalServerError, fmt.Errorf("start application: %w", err)
	}
	go func() {
		_ = command.Wait()
		_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
		// What the app printed last is in the pod's log before the app counts as gone.
		starting.written(command.WaitDelay)
		close(c.done)
	}()
	if err := dial(ctx, address, c.done); err != nil {
		c.stop()
		_, _ = output.Write(starting.end(true))
		if ctx.Err() != nil {
			return http.StatusGatewayTimeout, errors.New("application did not become ready")
		}
		return http.StatusInternalServerError, fmt.Errorf("application exited before ready: %v", command.ProcessState)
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
	starting.end(false)
	s.app.Store(c)
	go func() {
		<-c.done
		if s.app.CompareAndSwap(c, nil) {
			fmt.Fprintln(os.Stderr, "application exited:", command.ProcessState)
		}
	}()
	return http.StatusOK, nil
}

// where reads where the platform keeps this app's overlays. The platform renews the record's token, so each use reads
// it again.
func where() (runtimecontract.OverlayRecord, error) {
	var record runtimecontract.OverlayRecord
	data, _ := os.ReadFile(os.Getenv(runtimecontract.OverlayFileEnv))
	if protocol.DecodeJSONNonNull(data, &record) != nil || record.Location() == nil {
		return record, errors.New("invalid " + runtimecontract.OverlayFileEnv)
	}
	return record, nil
}

// run runs commands one after another until tools ends, and starts none once ctx has ended.
func (s *supervisor) run(ctx, tools context.Context, commands [][]string, output io.Writer, env ...string) error {
	for _, argv := range commands {
		if err := ctx.Err(); err != nil {
			return err
		}
		command := s.command(tools, argv, env...)
		command.Stdout, command.Stderr = output, output
		if err := finish(tools, command); err != nil {
			return err
		}
	}
	return nil
}

// finish runs command until nothing of its process group is left, or ctx ends and ends them. A step is all the
// processes it started, also those its first one did not wait for: what they make is the step's result.
func finish(ctx context.Context, command *exec.Cmd) error {
	err := command.Run()
	if command.Process == nil {
		return err
	}
	for lives(command.Process.Pid) {
		select {
		case <-ctx.Done():
			_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	return err
}

// lives reports whether a process of the process group still runs.
func lives(group int) bool {
	processes, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, name := range processes {
		stat, _ := os.ReadFile(name)
		// The fields after the command's name, which may hold anything: state, parent, process group.
		_, fields, _ := bytes.Cut(stat, []byte(") "))
		if parts := bytes.Fields(fields); len(parts) > 2 && string(parts[0]) != "Z" && string(parts[2]) == strconv.Itoa(group) {
			return true
		}
	}
	return false
}

func (s *supervisor) command(ctx context.Context, argv []string, env ...string) *exec.Cmd {
	command := exec.CommandContext(ctx, argv[0], argv[1:]...)
	command.Dir, command.Env = s.root, append(append(os.Environ(), "PWD="+s.root), env...)
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGKILL) }
	return command
}

// startup passes an app's output on, and keeps the end of it until the app is ready. It reads the output from pipes
// of its own, so that the app's exit is known at once, whatever the app left holding them.
type startup struct {
	mu     sync.Mutex
	kept   tail
	ended  bool
	copies sync.WaitGroup
}

func (s *startup) onto(log *os.File) *os.File {
	reader, writer, err := os.Pipe()
	if err != nil {
		return log
	}
	s.copies.Go(func() {
		buffer := make([]byte, 32<<10)
		for {
			n, err := reader.Read(buffer)
			s.mu.Lock()
			if !s.ended {
				_, _ = s.kept.Write(buffer[:n])
			}
			s.mu.Unlock()
			if _, _ = log.Write(buffer[:n]); err != nil {
				_ = reader.Close()
				return
			}
		}
	})
	return writer
}

// written waits until all the app printed is passed on, and no longer than patience: what the app left running
// outside its process group can hold its output open.
func (s *startup) written(patience time.Duration) {
	written := make(chan struct{})
	go func() { s.copies.Wait(); close(written) }()
	select {
	case <-written:
	case <-time.After(patience):
	}
}

// end stops keeping the app's output and returns what was kept.
func (s *startup) end(exited bool) []byte {
	if exited {
		s.written(time.Second)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ended = true
	return s.kept
}

type child struct {
	*httputil.ReverseProxy
	// running is what the app was started for: its overlay and whether its page was built.
	running runtimecontract.Reload
	cancel  context.CancelFunc
	done    chan struct{}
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

const tailBytes = 4 << 10

// tail keeps the end of what was written to it: at most tailBytes, from a line's start if a whole line fits.
type tail []byte

func (t *tail) Write(p []byte) (int, error) {
	*t = append(*t, p...)
	if extra := len(*t) - tailBytes; extra > 0 {
		*t = (*t)[extra:]
		if cut := bytes.IndexByte(*t, '\n'); cut >= 0 && cut < len(*t)-1 {
			*t = (*t)[cut+1:]
		}
	}
	return len(p), nil
}
