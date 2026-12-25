package host

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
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
	// staging has room for the overlays that may lie beside the source directory at once.
	staging chan struct{}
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
	err   error
	reply runtimecontract.BuildReply
}

// fault is an error with the HTTP status that says whose it is. An error without one is an install, a build or a start
// that failed, or the pod's own.
type fault struct {
	error
	status int
}

func (f fault) Unwrap() error { return f.error }

var (
	// errUnusable marks a volume on which the supervisor could neither change the source directory nor start it again.
	errUnusable = errors.New("the source directory is unusable")
	errEnded    = fault{errors.New("the request ended, or the pod is stopping"), http.StatusServiceUnavailable}
)

// Run serves PORT and proxies it to the app, which it starts in the source directory with a loopback HOST and PORT of
// the app's own. The app starts from the overlay this pod's session recorded, or else from the first reload.
func Run(ctx context.Context) error {
	root := os.Getenv(reloadDirEnv)
	if !filepath.IsAbs(root) {
		return errors.New(reloadDirEnv + " must name the source directory")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	s := &supervisor{root: root, client: &http.Client{Transport: transport}, staging: make(chan struct{}, 4), asked: make(chan *job)}
	seeded, err := os.ReadDir(os.Getenv(seedEnv))
	if err != nil {
		return err
	}
	for _, entry := range seeded {
		s.seeded = append(s.seeded, entry.Name())
	}
	// A writable volume outlives the container, and what an earlier boot left there is of no use.
	if err := errors.Join(remove(s.beside()), os.MkdirAll(s.beside(), 0o700), s.empty()); err != nil {
		return err
	}
	if _, err := where(); err != nil {
		return err
	}
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", ":"+cmp.Or(os.Getenv("PORT"), "3000"))
	if err != nil {
		return err
	}
	ctx, end := context.WithCancel(ctx)
	defer end()
	server := &http.Server{
		Handler: s, ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	err = s.loop(ctx, served)
	// Whoever still waits is told so before the pod is gone.
	end()
	closing, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = server.Shutdown(closing)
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
		if err := s.do(ctx, next); err != nil {
			return err
		}
	}
}

// restore reloads the overlay this pod recorded, which is the last one it started and recorded: at boot, and after a
// request that left no app running. It gives way to a request, which it returns: at once where that costs nothing,
// and at the end of a tool that is running, or when the request's patience ends if that is sooner. A request for the
// very overlay it is bringing back waits for it instead.
func (s *supervisor) restore(ctx context.Context) (*job, error) {
	tools, cut := context.WithCancel(ctx)
	defer cut()
	ctx, giveWay := context.WithCancel(ctx)
	defer giveWay()
	var last atomic.Pointer[runtimecontract.Reload]
	over, gave := make(chan struct{}), make(chan *job, 1)
	go func() {
		var asked *job
		select {
		case asked = <-s.asked:
			if back := last.Load(); back == nil || asked.build != nil || asked.reload != *back {
				giveWay()
				defer context.AfterFunc(asked.ctx, cut)()
			}
			<-over
		case <-over:
		}
		gave <- asked
	}()
	var reply runtimecontract.BuildReply
	err := func() error {
		place, err := where()
		if err != nil {
			return fmt.Errorf("%w: %w", errUnusable, err)
		}
		repository := s.repository(place, place.Repository, place.Token)
		recorded, err := recorded(ctx, repository, place.Tag)
		if err != nil {
			return fault{err, http.StatusBadGateway}
		}
		if recorded == nil || *recorded == s.unstartable {
			return nil
		}
		last.Store(recorded)
		next, err := s.stage(ctx, repository, recorded.Source, recipe.Development)
		if err != nil {
			return err
		}
		defer func() { _ = remove(next.dir) }()
		return s.reload(ctx, tools, next, *recorded, &reply)
	}()
	close(over)
	asked := <-gave
	if err == nil || asked != nil || ctx.Err() != nil {
		return asked, nil
	}
	if errors.Is(err, errUnusable) || status(err) == http.StatusBadGateway {
		return nil, fmt.Errorf("recorded overlay: %w", err)
	}
	s.unstartable = *last.Load()
	fmt.Fprint(os.Stderr, reply.Output)
	fmt.Fprintln(os.Stderr, "application did not start:", err)
	return nil, nil
}

// do answers a request whose overlay is staged. A reload that starts is recorded before it is answered, by the pod
// and in the pod's one order of things, so the record and the pod never name different overlays.
func (s *supervisor) do(ctx context.Context, asked *job) error {
	var a answer
	repository := s.repository(asked.place, asked.place.Repository, asked.token)
	switch {
	case asked.ctx.Err() != nil:
		a.err = errEnded
	case asked.build != nil:
		a.err = s.build(asked.ctx, repository, s.repository(asked.place, protocol.BaseRepository, asked.token), asked.next, *asked.build, &a.reply)
	default:
		if a.err = s.reload(asked.ctx, asked.ctx, asked.next, asked.reload, &a.reply); a.err == nil {
			s.unstartable = runtimecontract.Reload{}
			// The app runs, whether or not who asked for it is still there.
			recording, cancel := context.WithTimeout(ctx, 30*time.Second)
			if err := record(recording, repository, asked.place.Tag, asked.next.overlay, asked.reload.Page); err != nil {
				a.err = fault{fmt.Errorf("record the save: %w", err), http.StatusBadGateway}
				s.app.Swap(nil).stop()
			}
			cancel()
		} else if asked.ctx.Err() == nil {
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
	if a.err != nil {
		a.reply.Error = a.err.Error()
	}
	data, _ := json.Marshal(a.reply)
	w.Header().Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(status(a.err))
	_, _ = w.Write(data)
}

func status(err error) int {
	if err == nil {
		return http.StatusOK
	}
	if f, ok := errors.AsType[fault](err); ok {
		return f.status
	}
	return http.StatusInternalServerError
}

// ask reads what r asks, stages its overlay, and has the loop do it. All that can be refused without the source
// directory is refused here, where it costs the app and the loop nothing.
func (s *supervisor) ask(r *http.Request) answer {
	// A request this supervisor does not know is refused whole: an API and a pod of different versions fail, and
	// never do half of what was asked.
	asked := &job{ctx: r.Context(), token: r.Header.Get(runtimecontract.RegistryTokenHeader), done: make(chan answer, 1)}
	profile := recipe.Development
	body, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, 1<<20))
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
		return answer{err: fault{err, http.StatusBadRequest}}
	}
	if asked.place, err = where(); err != nil {
		return answer{err: err}
	}
	select {
	case s.staging <- struct{}{}:
		defer func() { <-s.staging }()
	case <-asked.ctx.Done():
		return answer{err: errEnded}
	}
	if asked.next, err = s.stage(asked.ctx, s.repository(asked.place, asked.place.Repository, asked.token), asked.reload.Source, profile); err != nil {
		return answer{err: err}
	}
	defer func() { _ = remove(asked.next.dir) }()
	select {
	case s.asked <- asked:
		return <-asked.done
	case <-asked.ctx.Done():
		return answer{err: errEnded}
	}
}

// reload replaces the app with one running asked's overlay, which next holds, and returns once it accepts connections.
// An overlay whose install or build fails, or whose app does not start, leaves no app, and the loop then returns to
// the overlay the pod recorded. The app's hook runs only where asked, which the pod's own return never does. The
// app's tools run until tools ends, which is no sooner than ctx does.
func (s *supervisor) reload(ctx, tools context.Context, next *staged, asked runtimecontract.Reload, reply *runtimecontract.BuildReply) error {
	running := runtimecontract.Reload{Source: asked.Source, Page: asked.Page}
	if app := s.app.Load(); app != nil && app.running == running && !asked.Hook {
		return nil
	}
	var output tail
	err := s.prepare(ctx, tools, next, asked.Page, asked.Hook, &output)
	reply.Output = output.String()
	if err != nil {
		return err
	}
	if err = s.launch(ctx, running, next.steps.Start, &output); err != nil {
		reply.Output = output.String()
	}
	return err
}

// build prepares the overlay next holds as a deployment runs it, and then, as asked, freezes the source directory into
// an image and runs a command there. It leaves no app.
func (s *supervisor) build(ctx context.Context, repository, base *remote.Repository, next *staged, asked runtimecontract.Build, reply *runtimecontract.BuildReply) error {
	var output tail
	err := s.prepare(ctx, ctx, next, asked.Page, false, &output)
	if err == nil && asked.Freeze != nil && len(next.steps.Prune) != 0 {
		// Pruning takes the install apart, so no later request goes on from it.
		s.held.torn = true
		err = s.run(ctx, ctx, next.steps.Prune, &output)
	}
	if err != nil {
		reply.Output = output.String()
		return err
	}
	if asked.Freeze != nil {
		image, err := s.freeze(ctx, repository, base, next, asked)
		if err != nil {
			return fault{fmt.Errorf("freeze the app: %w", err), http.StatusBadGateway}
		}
		reply.Image = image.String()
	}
	if len(asked.Run) != 0 {
		var stdout bytes.Buffer
		var stderr tail
		err := s.finish(ctx, asked.Run, &stdout, &stderr)
		failed, exited := errors.AsType[*exec.ExitError](err)
		if err != nil && !exited {
			s.held.torn = true
			return fmt.Errorf("the run command: %w", err)
		}
		reply.Ran = &runtimecontract.Ran{Stdout: stdout.String(), Stderr: stderr.String()}
		if exited {
			reply.Ran.ExitCode = failed.ExitCode()
		}
	}
	return nil
}

// prepare stops the app, makes the source directory hold next's overlay, and runs the steps of next's recipe that are
// due: the install when what decides it changed, or cannot be known without installing, then the page's build where
// asked, the server's, and the hook where asked. For reloads the directory is a working directory, which the app's tools
// go on from. It starts from the seed again for the other profile, after a step that left nothing to go on from, and for
// a build, unless resume finds that starting there would only repeat the install before.
func (s *supervisor) prepare(ctx, tools context.Context, next *staged, page, hook bool, output io.Writer) error {
	s.app.Swap(nil).stop()
	fresh := s.held.torn || s.held.profile != next.profile || next.profile == recipe.Deployment && !s.resume(next)
	if !fresh {
		if err := s.apply(next); err != nil {
			fmt.Fprintln(os.Stderr, "starting again from the toolchains alone:", err)
			fresh = true
		}
	}
	if fresh {
		if err := errors.Join(s.empty(), s.apply(next)); err != nil {
			s.held.torn = true
			return fmt.Errorf("%w: %w", errUnusable, err)
		}
	}
	// The files there are links to the staged ones, whose removal shows as a change of them.
	_ = remove(next.dir)
	due := next.installs(s.held)
	s.held = tree{profile: next.profile, entries: next.entries, installed: s.held.installed}
	if due {
		s.held.installed = ""
		if err := s.run(ctx, tools, next.steps.Install, output); err != nil {
			return err
		}
		s.held.installed = next.install
	}
	if next.profile == recipe.Deployment {
		s.held.left = s.scan()
	}
	var after [][]string
	if page {
		after = append(after, next.steps.Build...)
	}
	after = append(after, next.steps.Compile...)
	if hook && next.steps.Hook != nil {
		after = append(after, next.steps.Hook)
	}
	return s.run(ctx, tools, after, output)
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
