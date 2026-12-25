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
	root   string
	client *http.Client
	turn   chan struct{}
	app    atomic.Pointer[child]
	record runtimecontract.OverlayRecord
	// source names what the source directory holds of the overlays, and is empty while that is unknown.
	source    digest.Digest
	written   map[string]bool
	installed runtimecontract.Install
}

// Run serves PORT and proxies it to the app, which it starts in the source directory with a loopback HOST and PORT of
// the app's own. The app starts from the overlay the platform recorded, or else from the first reload.
func Run(ctx context.Context) error {
	root := os.Getenv(reloadDirEnv)
	if !filepath.IsAbs(root) {
		return errors.New(reloadDirEnv + " must name the source directory")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	s := &supervisor{root: root, client: &http.Client{Transport: transport}, turn: make(chan struct{}, 1)}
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
	s.app.Swap(nil).stop()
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
	app := s.app.Load()
	if app == nil {
		// Whatever is replacing the app holds the turn until the new one accepts connections.
		select {
		case s.turn <- struct{}{}:
			app = s.app.Load()
			<-s.turn
		case <-r.Context().Done():
			return
		}
	}
	if app == nil {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "Application is not running", http.StatusServiceUnavailable)
		return
	}
	app.ServeHTTP(w, r)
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
		s.app.Swap(nil).stop()
		_, _ = overlay.Seek(0, io.SeekStart)
		if err := s.unpack(overlay, named); err != nil {
			return http.StatusBadRequest, err
		}
	}
	return s.launch(r.Context(), reply)
}

// sync replaces the app as reload does, with the source that the posted overlay of changed files makes of the one held.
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
	if source := digest.Digest(change.Source); source != s.source {
		if s.source == "" || digest.Digest(change.Base) != s.source {
			return http.StatusConflict, errors.New("the runtime does not hold the source that the sync changes")
		}
		if err := s.apply(archive, change.Removed, source); err != nil {
			return http.StatusBadRequest, err
		}
		s.app.Swap(nil).stop()
	}
	return s.launch(r.Context(), reply)
}

var selectNode = [][]string{{"fnm", "use", "--install-if-missing"}}

// launch starts the app from the source held, if there is one and the app does not run already.
func (s *supervisor) launch(ctx context.Context, reply *runtimecontract.BuildReply) (int, error) {
	if s.source == "" || s.app.Load() != nil {
		return http.StatusOK, nil
	}
	var output tail
	var plan runtimecontract.Plan
	err := s.decode(runtimecontract.PlanFile, &plan)
	plan.Install.Commands = slices.Concat(selectNode, plan.Install.Commands)
	if err == nil && !reflect.DeepEqual(plan.Install, s.installed) {
		s.installed = runtimecontract.Install{}
		if err = s.run(ctx, plan.Install.Commands, &output); err == nil {
			s.installed = plan.Install
		}
	}
	if err == nil {
		err = s.run(ctx, plan.Prepare, &output)
	}
	if err != nil {
		reply.Output = string(output)
		return http.StatusInternalServerError, fmt.Errorf("the install or build failed: %w", err)
	}
	address, err := loopbackAddress()
	if err != nil {
		return http.StatusInternalServerError, err
	}
	target := &url.URL{Scheme: "http", Host: address}
	running, cancel := context.WithCancel(context.Background())
	c := &child{cancel: cancel, done: make(chan struct{})}
	command := s.command(running, plan.Start, "HOST=127.0.0.1", "PORT="+target.Port())
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGTERM) }
	command.WaitDelay = 5 * time.Second
	if err := command.Start(); err != nil {
		return http.StatusInternalServerError, fmt.Errorf("start application: %w", err)
	}
	go func() {
		_ = command.Wait()
		_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
		close(c.done)
	}()
	if err := dial(ctx, address, c.done); err != nil {
		c.stop()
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
	s.app.Store(c)
	go func() {
		<-c.done
		if s.app.CompareAndSwap(c, nil) {
			fmt.Fprintln(os.Stderr, "application exited:", command.ProcessState)
		}
	}()
	reply.Output = string(output)
	return http.StatusOK, nil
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
	s.app.Swap(nil).stop()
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

type child struct {
	*httputil.ReverseProxy
	cancel context.CancelFunc
	done   chan struct{}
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
