package host

import (
	"archive/tar"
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
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/opencontainers/go-digest"
	"oras.land/oras-go/v2/errdef"
)

// reloadDirEnv names the directory the development image unpacks the app's source into.
const reloadDirEnv = "HOLON_RELOAD_DIR"

type supervisor struct {
	root            string
	client, control *http.Client
	record          runtimecontract.OverlayRecord
	turn            chan struct{}
	// app and page are the children that serve requests, and nil while they are down.
	app, page atomic.Pointer[child]
	// paged is the page of the plan that page serves, or nil when the app serves its page itself.
	paged atomic.Pointer[runtimecontract.Page]
	// source names what the source directory holds of the overlays, and is empty while that is unknown.
	source    digest.Digest
	written   map[string]bool
	installed runtimecontract.Install
}

// Run serves PORT and proxies it to the app, which it starts in the source directory with a loopback HOST and PORT of
// the app's own. The app starts from the overlay the platform recorded, or else from the first reload. When the app's
// plan names a development server for its page, Run starts that too, and proxies to it the requests for the page.
func Run(ctx context.Context) error {
	root := os.Getenv(reloadDirEnv)
	if !filepath.IsAbs(root) {
		return errors.New(reloadDirEnv + " must name the source directory")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	s := &supervisor{root: root, client: &http.Client{Transport: transport}, control: controlClient(socket(root)), turn: make(chan struct{}, 1)}
	// A writable volume outlives the container, and overlays from before this boot are of no use.
	if err := s.empty(); err != nil {
		return err
	}
	recorded, _ := os.ReadFile(os.Getenv(runtimecontract.OverlayFileEnv))
	if protocol.DecodeJSONNonNull(recorded, &s.record) != nil || s.record.Location() == nil {
		return errors.New("invalid " + runtimecontract.OverlayFileEnv)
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
	s.turn <- struct{}{}
	go func() { served <- server.Serve(listener) }()
	if err = s.boot(ctx); errors.Is(err, errdef.ErrNotFound) {
		err = nil
	}
	<-s.turn
	if err == nil {
		select {
		case err = <-served:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	_ = server.Close()
	s.stop()
	return err
}

func (s *supervisor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if handle := s.change(r); handle != nil {
		select {
		case s.turn <- struct{}{}:
		case <-r.Context().Done():
			return
		}
		defer func() { <-s.turn }()
		var reply runtimecontract.BuildReply
		status, err := handle(r, &reply)
		if err != nil {
			reply.Error = err.Error()
		}
		w.Header().Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(reply)
		return
	}
	mcp := r.URL.Path == "/mcp" || strings.HasPrefix(r.URL.Path, "/mcp/")
	if !mcp && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
		s.forward(w, r, s.front)
		return
	}
	if mcp && r.Header.Get("Mcp-Method") == "resources/read" && s.readView(w, r) {
		return
	}
	s.forward(w, r, s.app.Load)
}

// front returns the child that serves the page.
func (s *supervisor) front() *child {
	if s.paged.Load() != nil {
		return s.page.Load()
	}
	return s.app.Load()
}

// forward has the child that find returns answer r.
func (s *supervisor) forward(w http.ResponseWriter, r *http.Request, find func() *child) {
	// Unless told otherwise, the server closes r's body as soon as an answer begins. A proxy that has yet to see the body
	// end takes that for a failure, and cuts the answer short.
	_ = http.NewResponseController(w).EnableFullDuplex()
	c := s.await(r.Context(), find)
	if c == nil {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "Not running until the next reload or sync starts it", http.StatusServiceUnavailable)
		return
	}
	c.ServeHTTP(w, r)
}

// await returns the child that find returns. Without one it first waits for the turn, which whatever is replacing the
// child holds until the new one accepts connections.
func (s *supervisor) await(ctx context.Context, find func() *child) *child {
	if c := find(); c != nil {
		return c
	}
	select {
	case s.turn <- struct{}{}:
		defer func() { <-s.turn }()
		return find()
	case <-ctx.Done():
		return nil
	}
}

// change returns what handles a request to change the app, one of which runs at a time, or nil for any other request.
func (s *supervisor) change(r *http.Request) func(*http.Request, *runtimecontract.BuildReply) (int, error) {
	if r.Method != http.MethodPost {
		return nil
	}
	switch r.URL.Path {
	case runtimecontract.ReloadPath:
		return s.reload
	case runtimecontract.SyncPath:
		return s.sync
	case runtimecontract.BuildPath:
		return s.build
	}
	return nil
}

// reload replaces the app with one running from the posted overlay, and answers once it accepts connections. An app
// that does not start stays down until the next reload or sync.
func (s *supervisor) reload(r *http.Request, reply *runtimecontract.BuildReply) (int, error) {
	overlay, err := os.CreateTemp(filepath.Dir(s.root), ".blob-*")
	if err != nil {
		return http.StatusInternalServerError, err
	}
	defer func() { _ = overlay.Close() }()
	_ = os.Remove(overlay.Name())
	digester := digest.SHA256.Digester()
	if _, err := io.Copy(io.MultiWriter(overlay, digester.Hash()), r.Body); err != nil {
		return http.StatusBadRequest, fmt.Errorf("read source: %w", err)
	}
	if named := digester.Digest(); named != s.source {
		s.stop()
		_, _ = overlay.Seek(0, io.SeekStart)
		if err := s.unpack(overlay, named); err != nil {
			return http.StatusBadRequest, err
		}
	}
	return s.launch(r.Context(), delta{}, reply)
}

// sync makes the source that the posted overlay of changed files makes of the one held, and replaces only what cannot
// run on with it.
func (s *supervisor) sync(r *http.Request, reply *runtimecontract.BuildReply) (int, error) {
	overlay, err := decompress(r.Body)
	if err != nil {
		return http.StatusInternalServerError, err
	}
	defer overlay.Close()
	archive := tar.NewReader(overlay)
	change, err := readSync(archive)
	if err != nil {
		return http.StatusBadRequest, fmt.Errorf("read the sync: %w", err)
	}
	var applied delta
	if source := digest.Digest(change.Source); source != s.source {
		if s.source == "" || digest.Digest(change.Base) != s.source {
			return http.StatusConflict, errors.New("the runtime does not hold the source that the sync changes")
		}
		if applied, err = s.apply(archive, change.Removed, source); err != nil {
			return http.StatusBadRequest, err
		}
	}
	return s.launch(r.Context(), applied, reply)
}

var selectNode = [][]string{{"fnm", "use", "--install-if-missing"}}

// launch installs what the source held needs, starts the page server, and builds and starts the app, in that order,
// because a build may read what the page server writes when it starts. It replaces the children that applied outdates
// and starts those that are down, so the next change does what a failure left undone.
func (s *supervisor) launch(ctx context.Context, applied delta, reply *runtimecontract.BuildReply) (int, error) {
	if s.source == "" {
		return http.StatusOK, nil
	}
	var plan runtimecontract.Plan
	if err := s.decode(runtimecontract.PlanFile, &plan); err != nil {
		s.stop()
		return http.StatusInternalServerError, fmt.Errorf("read the plan: %w", err)
	}
	plan.Install.Commands = slices.Concat(selectNode, plan.Install.Commands)
	app, page := outdated(plan, s.installed, s.paged.Load(), applied)
	var ending *child
	if app {
		ending = s.app.Swap(nil)
	}
	if page || s.page.Load() != nil && s.tell(ctx, applied) != nil {
		s.page.Swap(nil).stop()
	}
	s.paged.Store(plan.Page)
	ending.stop()

	var output tail
	if !reflect.DeepEqual(plan.Install, s.installed) {
		s.installed = runtimecontract.Install{}
		if err := s.run(ctx, plan.Install.Commands, &output); err != nil {
			reply.Output = string(output)
			return http.StatusInternalServerError, fmt.Errorf("the install or build failed: %w", err)
		}
		s.installed = plan.Install
	}
	var failed error
	var said tail
	if plan.Page != nil && s.page.Load() == nil {
		said, failed = s.startPage(ctx, *plan.Page)
	}
	if s.app.Load() == nil {
		err := s.run(ctx, plan.Prepare, &output)
		if err != nil {
			err = fmt.Errorf("the install or build failed: %w", err)
		} else {
			err = s.startApp(ctx, plan.Start)
		}
		failed = errors.Join(failed, err)
	}
	reply.Output = string(output) + string(said)
	if failed != nil {
		return http.StatusInternalServerError, failed
	}
	return http.StatusOK, nil
}

// outdated reports which children cannot run on after a change. The page server is told of changed files instead:
//
//	what changed                     app       page server
//	the install                      replaced  replaced
//	the page in the plan             replaced  replaced
//	a file outside the page's paths  replaced  told
//	a file in the page's paths       kept      told
func outdated(plan runtimecontract.Plan, installed runtimecontract.Install, paged *runtimecontract.Page, applied delta) (app, page bool) {
	if !reflect.DeepEqual(plan.Install, installed) || !reflect.DeepEqual(plan.Page, paged) {
		return true, true
	}
	return slices.ContainsFunc(slices.Concat(applied.Changed, applied.Removed), func(name string) bool {
		return plan.Page == nil || !slices.ContainsFunc(plan.Page.Paths, func(within string) bool {
			return name == within || strings.HasPrefix(name, within+"/")
		})
	}), false
}

func (s *supervisor) startApp(ctx context.Context, argv []string) error {
	app, err := s.start("application", argv, os.Stdout, os.Stderr)
	if err == nil {
		err = app.ready(ctx, "tcp", app.address)
	}
	if err != nil {
		return err
	}
	target := &url.URL{Scheme: "http", Host: app.address}
	app.serve(&s.app, &httputil.ReverseProxy{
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

const buildEnvironment = "SOURCE_DATE_EPOCH=0"

func (s *supervisor) build(r *http.Request, reply *runtimecontract.BuildReply) (int, error) {
	staged := &supervisor{root: s.root + ".build"}
	defer func() { _ = os.RemoveAll(staged.root) }()
	if err := staged.empty(); err != nil {
		return http.StatusInternalServerError, err
	}
	var plan runtimecontract.Plan
	var build runtimecontract.Build
	err := staged.unpack(r.Body, "")
	if err == nil {
		err = errors.Join(staged.decode(runtimecontract.PlanFile, &plan), staged.decode(runtimecontract.BuildFile, &build))
	}
	if err != nil {
		return http.StatusBadRequest, err
	}
	s.stop()
	s.source, s.written, s.installed = "", staged.written, runtimecontract.Install{}
	if err := errors.Join(os.RemoveAll(s.root), os.Rename(staged.root, s.root)); err != nil {
		return http.StatusInternalServerError, err
	}
	var output tail
	if err := s.run(r.Context(), slices.Concat(selectNode, plan.Install.Commands, plan.Prepare), &output, buildEnvironment); err != nil {
		reply.Output = string(output)
		return http.StatusInternalServerError, fmt.Errorf("the install or build failed: %w", err)
	}
	var image digest.Digest
	if build.Freeze != nil {
		image, err = s.freeze(r.Context(), r.Header.Get(runtimecontract.BuildTokenHeader), build.Freeze.Dependencies)
		if err != nil {
			return http.StatusInternalServerError, fmt.Errorf("freeze the app: %w", err)
		}
	}
	if len(build.Run) != 0 {
		command := s.command(r.Context(), build.Run, buildEnvironment)
		var stderr tail
		command.Stderr = &stderr
		stdout, err := command.Output()
		if command.ProcessState == nil {
			return http.StatusInternalServerError, fmt.Errorf("start the run command: %w", err)
		}
		reply.Ran = &runtimecontract.Ran{ExitCode: command.ProcessState.ExitCode(), Stdout: string(stdout), Stderr: string(stderr)}
	}
	reply.Image = image.String()
	return http.StatusOK, nil
}

func (s *supervisor) empty() error {
	return errors.Join(os.RemoveAll(s.root), os.MkdirAll(s.root, 0o700), os.CopyFS(s.root, os.DirFS(os.Getenv("HOLON_SOURCE_SEED"))))
}

func (s *supervisor) decode(name string, value any) error {
	data, err := os.ReadFile(filepath.Join(s.root, name))
	if err != nil {
		return err
	}
	return protocol.DecodeJSONStrict(data, value)
}

func (s *supervisor) run(ctx context.Context, commands [][]string, output io.Writer, env ...string) error {
	for _, argv := range commands {
		command := s.command(ctx, argv, env...)
		command.Stdout, command.Stderr = output, output
		if err := command.Run(); err != nil {
			return err
		}
	}
	return nil
}

func (s *supervisor) command(ctx context.Context, argv []string, env ...string) *exec.Cmd {
	if len(argv) == 0 {
		return &exec.Cmd{Err: errors.New("the plan has an empty command")}
	}
	command := exec.CommandContext(ctx, argv[0], argv[1:]...)
	command.Dir, command.Env = s.root, append(append(os.Environ(), "PWD="+s.root), env...)
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGKILL) }
	return command
}

// child is a process that serves requests: the app, or the server of its page.
type child struct {
	http.Handler
	name, address string
	command       *exec.Cmd
	cancel        context.CancelFunc
	done          chan struct{}
}

// start runs argv in the source directory, with a loopback HOST and PORT of its own.
func (s *supervisor) start(name string, argv []string, stdout, stderr io.Writer, env ...string) (*child, error) {
	address, err := loopbackAddress()
	if err != nil {
		return nil, err
	}
	host, port, _ := net.SplitHostPort(address)
	running, cancel := context.WithCancel(context.Background())
	command := s.command(running, argv, append(env, "HOST="+host, "PORT="+port)...)
	command.Stdout, command.Stderr = stdout, stderr
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGTERM) }
	command.WaitDelay = 5 * time.Second
	c := &child{name: name, address: address, command: command, cancel: cancel, done: make(chan struct{})}
	if err := command.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	go func() {
		_ = command.Wait()
		_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
		close(c.done)
	}()
	return c, nil
}

// ready waits until the child accepts connections at address, and stops a child that does not.
func (c *child) ready(ctx context.Context, network, address string) error {
	err := dial(ctx, network, address, c.done)
	if err == nil {
		return nil
	}
	c.stop()
	if ctx.Err() != nil {
		return fmt.Errorf("%s did not become ready", c.name)
	}
	return fmt.Errorf("%s exited before ready: %v", c.name, c.command.ProcessState)
}

// serve has the child answer the requests for slot with handler until it exits.
func (c *child) serve(slot *atomic.Pointer[child], handler http.Handler) {
	c.Handler = handler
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

// stop leaves no child running.
func (s *supervisor) stop() {
	s.app.Swap(nil).stop()
	s.page.Swap(nil).stop()
}

// loopbackAddress reserves a free loopback port for a child.
func loopbackAddress() (string, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	return listener.Addr().String(), listener.Close()
}

const tailBytes = 4 << 10

// tail keeps the end of what was written to it: at most tailBytes, from a line's start once it has dropped any.
type tail []byte

func (t *tail) Write(p []byte) (int, error) {
	*t = append(*t, p...)
	if extra := len(*t) - tailBytes; extra > 0 {
		*t = (*t)[extra:]
		if _, rest, found := bytes.Cut(*t, []byte("\n")); found {
			*t = rest
		}
	}
	return len(p), nil
}
