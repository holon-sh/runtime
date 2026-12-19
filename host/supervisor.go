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
	"reflect"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/opencontainers/go-digest"
)

// reloadDirEnv names the directory the development image unpacks the app's source into.
const reloadDirEnv = "HOLON_RELOAD_DIR"

type supervisor struct {
	root      string
	transport *http.Transport
	turn      chan struct{}
	app       atomic.Pointer[child]
	record    runtimecontract.OverlayRecord
	written   []string
	unpacked  digest.Digest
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
	s := &supervisor{root: root, transport: transport, turn: make(chan struct{}, 1)}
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
	err = s.boot(ctx)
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
	if r.Method == http.MethodPost && (r.URL.Path == runtimecontract.ReloadPath || r.URL.Path == runtimecontract.BuildPath) {
		select {
		case s.turn <- struct{}{}:
		case <-r.Context().Done():
			return
		}
		defer func() { <-s.turn }()
		handle := s.reload
		if r.URL.Path == runtimecontract.BuildPath {
			handle = s.build
		}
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
		w.Header().Set("Retry-After", "1")
		http.Error(w, "Application restarting", http.StatusServiceUnavailable)
		return
	}
	app.proxy.ServeHTTP(w, r)
}

// reload replaces the app with one running from the posted overlay, and answers once it accepts connections. An app
// that does not start stays down until the next reload.
func (s *supervisor) reload(r *http.Request, reply *runtimecontract.BuildReply) (int, error) {
	overlay, err := io.ReadAll(r.Body)
	if err != nil {
		return http.StatusBadRequest, fmt.Errorf("read source: %w", err)
	}
	if s.app.Load() != nil && s.unpacked == digest.FromBytes(overlay) {
		return http.StatusOK, nil
	}
	s.app.Swap(nil).stop()
	if _, err := s.unpack(bytes.NewReader(overlay)); err != nil {
		return http.StatusBadRequest, err
	}
	return s.launch(r.Context(), reply)
}

var selectNode = [][]string{{"fnm", "use", "--install-if-missing"}}

func (s *supervisor) launch(ctx context.Context, reply *runtimecontract.BuildReply) (int, error) {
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
	c, err := s.start(plan.Start, address)
	if err != nil {
		return http.StatusInternalServerError, err
	}
	if status, err := c.ready(ctx, address); err != nil {
		c.stop()
		return status, err
	}
	s.app.Store(c)
	go func() {
		<-c.done
		if s.app.CompareAndSwap(c, nil) {
			fmt.Fprintln(os.Stderr, "application exited:", c.command.ProcessState)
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
	_, err := staged.unpack(r.Body)
	if err == nil {
		err = errors.Join(staged.decode(runtimecontract.PlanFile, &plan), staged.decode(runtimecontract.BuildFile, &build))
	}
	if err != nil {
		return http.StatusBadRequest, err
	}
	s.app.Swap(nil).stop()
	s.written, s.installed = staged.written, runtimecontract.Install{}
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
	command *exec.Cmd
	proxy   http.Handler
	done    chan struct{}
}

func (s *supervisor) start(argv []string, address string) (*child, error) {
	target := &url.URL{Scheme: "http", Host: address}
	command := s.command(context.Background(), argv, "HOST=127.0.0.1", "PORT="+target.Port())
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	if err := command.Start(); err != nil {
		return nil, fmt.Errorf("start application: %w", err)
	}
	c := &child{command: command, done: make(chan struct{}), proxy: &httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.Host = p.In.Host
			p.Out.Header["X-Forwarded-Host"] = p.In.Header["X-Forwarded-Host"]
			p.Out.Header["X-Forwarded-Proto"] = p.In.Header["X-Forwarded-Proto"]
		},
		Transport: s.transport, FlushInterval: -1, ErrorLog: log.New(io.Discard, "", 0),
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "Application unavailable", http.StatusBadGateway)
		},
	}}
	go func() {
		_ = command.Wait()
		close(c.done)
	}()
	return c, nil
}

// ready waits until the app accepts connections, and fails once it exits or ctx ends first.
func (c *child) ready(ctx context.Context, address string) (int, error) {
	for {
		connection, err := new(net.Dialer).DialContext(ctx, "tcp", address)
		if err == nil {
			_ = connection.Close()
			return http.StatusOK, nil
		}
		select {
		case <-c.done:
			return http.StatusInternalServerError, fmt.Errorf("application exited before ready: %v", c.command.ProcessState)
		case <-ctx.Done():
			return http.StatusGatewayTimeout, errors.New("application did not become ready")
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// stop asks the app's process group to end, kills what remains of it after five seconds, and waits for the app.
func (c *child) stop() {
	if c == nil {
		return
	}
	group := -c.command.Process.Pid
	_ = syscall.Kill(group, syscall.SIGTERM)
	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
	}
	_ = syscall.Kill(group, syscall.SIGKILL)
	<-c.done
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
