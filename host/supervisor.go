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
	"slices"
	"sync"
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
	// back is the overlay the pod is bringing back by itself, and nil while it does what a request asks.
	back *runtimecontract.Reload
	// seeded names what the seed puts in the source directory: the toolchains, which no overlay may take the place
	// of. It does not change.
	seeded []string
	// waiting are the jobs that the loop has yet to take, in the order they came.
	waiting []*job
	mu      sync.Mutex
}

// job is a reload or a build that was asked for, with its overlay staged.
type job struct {
	ctx    context.Context
	refuse context.CancelCauseFunc
	place  runtimecontract.OverlayRecord
	token  string
	reload runtimecontract.Reload
	// build is what a build asks for, and nil for a reload.
	build *runtimecontract.Build
	next  *staged
	done  chan answer
}

// why returns err, or why asked ended if it has: whatever failed then, that is the reason.
func (asked *job) why(err error) error {
	switch {
	case err == nil || asked.ctx.Err() == nil:
		return err
	case errors.Is(context.Cause(asked.ctx), errReplaced):
		return errReplaced
	}
	return errEnded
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
	// errGaveWay ends the pod's return to its record when a request waits, and errReplaced is for those who waited
	// for that return.
	errGaveWay  = errors.New("a request came")
	errReplaced = errors.New("a later request came before the app accepted connections")
)

var (
	// returnLimit is how long the pod's return may take. It is twice what the platform gives a save, because it can
	// have to install at once what several saves did.
	returnLimit = 10 * time.Minute
	// returnPause is how long the pod waits before it tries again to read what it recorded.
	returnPause = 5 * time.Second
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

// loop is the one owner of the source directory and the app. It does what is asked, one request at a time. At boot, and
// after a request that left no app running, it returns to the overlay the pod recorded. An app that exits by itself it
// leaves to the next request. It ends with the server, when it cannot read at boot what the pod recorded, or over a
// directory it cannot put right in place: the container then starts again from nothing.
func (s *supervisor) loop(ctx context.Context, served <-chan error) error {
	for boot, runs := true, false; ; boot = false {
		var again <-chan time.Time
		if !runs && s.app.Load() == nil {
			err := s.restore(ctx)
			unread := status(err) == http.StatusBadGateway
			switch {
			case ctx.Err() != nil:
				return ctx.Err()
			case errors.Is(err, errUnusable) || boot && unread:
				return fmt.Errorf("recorded overlay: %w", err)
			case errors.Is(err, errGaveWay):
				// Whoever it gave way to may have left.
				again = time.After(20 * time.Millisecond)
			case err != nil:
				fmt.Fprintln(os.Stderr, "the recorded overlay does not run:", err)
				if unread {
					again = time.After(returnPause)
				}
			}
		}
		select {
		case next := <-s.asked:
			s.leave(next)
			var err error
			if runs, err = s.do(ctx, next); err != nil {
				return err
			}
		case <-again:
		case err := <-served:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// restore reloads the overlay this pod recorded, which is the last one it started and recorded. It is the least of what
// the pod does. It gives way to a request for anything else: at once where that costs nothing, or else at the end of
// the tool that is running, if someone still waits then. A tool is not cut short for a request, whose caller may be
// gone by the time the pod has started again from the toolchains. returnLimit bounds it all instead.
func (s *supervisor) restore(ctx context.Context) error {
	ctx, cancel := context.WithTimeoutCause(ctx, returnLimit, fmt.Errorf("it did not start within %s", returnLimit))
	defer cancel()
	s.back = new(runtimecontract.Reload)
	defer func() { s.back = nil }()
	var next *staged
	if err := s.unasked(ctx, func(ctx context.Context) error {
		place, err := where()
		if err != nil {
			return fault{err, http.StatusBadGateway}
		}
		repository := s.repository(place, place.Repository, place.Token)
		recorded, err := recorded(ctx, repository, place.Tag)
		if err != nil {
			return fault{err, http.StatusBadGateway}
		}
		if recorded != nil {
			next, err = s.stage(ctx, repository, recorded.Source, recipe.Development)
			s.back = recorded
		}
		return err
	}); err != nil || next == nil {
		return err
	}
	defer func() { _ = remove(next.dir) }()
	var reply runtimecontract.BuildReply
	err := s.reload(ctx, next, *s.back, &reply)
	if err != nil && !errors.Is(err, errGaveWay) {
		fmt.Fprint(os.Stderr, reply.Output)
	}
	if err != nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return err
}

// unasked does a step that costs nothing to do again. While the pod returns to its record, the step ends as soon as a
// request waits that the return gives way to.
func (s *supervisor) unasked(ctx context.Context, step func(context.Context) error) error {
	if s.back == nil {
		return step(ctx)
	}
	back := *s.back
	ctx, end := context.WithCancelCause(ctx)
	defer end(nil)
	go func() {
		for !s.wanted(back) {
			select {
			case <-ctx.Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
		end(errGaveWay)
	}()
	err := step(ctx)
	if err != nil && errors.Is(context.Cause(ctx), errGaveWay) {
		return errGaveWay
	}
	return err
}

// wanted reports whether a request waits for anything else than back. Who has waited longer, for back, is then refused:
// doing that first would hold up the later request, and doing it afterwards would undo it.
func (s *supervisor) wanted(back runtimecontract.Reload) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	other := func(asked *job) bool { return asked.build != nil || asked.reload != back }
	for i, asked := range slices.Backward(s.waiting) {
		if other(asked) {
			for _, before := range s.waiting[:i] {
				if !other(before) {
					before.refuse(errReplaced)
				}
			}
			return true
		}
	}
	return false
}

// leave takes asked from those that wait.
func (s *supervisor) leave(asked *job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waiting = slices.DeleteFunc(s.waiting, func(other *job) bool { return other == asked })
}

// do answers a request whose overlay is staged, and reports whether that overlay's app runs. A reload that starts it is
// recorded before it is answered, by the pod and in the pod's one order of things, so the record and the pod never name
// different overlays. An app that already runs was recorded when it started.
func (s *supervisor) do(ctx context.Context, asked *job) (runs bool, err error) {
	var a answer
	repository := s.repository(asked.place, asked.place.Repository, asked.token)
	switch app := s.app.Load(); {
	case asked.ctx.Err() != nil:
		a.err = asked.ctx.Err()
	case asked.build != nil:
		a.err = s.build(asked.ctx, repository, s.repository(asked.place, protocol.BaseRepository, asked.token), asked.next, *asked.build, &a.reply)
	case app != nil && app.running == asked.reload:
		runs = true
	default:
		if a.err = s.reload(asked.ctx, asked.next, asked.reload, &a.reply); a.err != nil {
			break
		}
		runs = true
		// The app runs, whether or not who asked for it is still there.
		recording, cancel := context.WithTimeout(ctx, 30*time.Second)
		if err := record(recording, repository, asked.place.Tag, asked.next.overlay, asked.reload.Page); err != nil {
			a.err, runs = fault{fmt.Errorf("record the save: %w", err), http.StatusBadGateway}, false
			s.app.Swap(nil).stop()
		}
		cancel()
	}
	if errors.Is(a.err, errUnusable) {
		err = a.err
	}
	a.err = asked.why(a.err)
	asked.done <- a
	return runs, err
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
	asked := &job{token: r.Header.Get(runtimecontract.RegistryTokenHeader), done: make(chan answer, 1)}
	asked.ctx, asked.refuse = context.WithCancelCause(r.Context())
	defer asked.refuse(nil)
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
		return answer{err: asked.why(asked.ctx.Err())}
	}
	if asked.next, err = s.stage(asked.ctx, s.repository(asked.place, asked.place.Repository, asked.token), asked.reload.Source, profile); err != nil {
		return answer{err: asked.why(err)}
	}
	defer func() { _ = remove(asked.next.dir) }()
	s.mu.Lock()
	s.waiting = append(s.waiting, asked)
	s.mu.Unlock()
	select {
	case s.asked <- asked:
		return <-asked.done
	case <-asked.ctx.Done():
		s.leave(asked)
		return answer{err: asked.why(asked.ctx.Err())}
	}
}

// reload replaces the app with one running asked's overlay, which next holds, and returns once it accepts connections.
// An overlay whose install or build fails, or whose app does not start, leaves no app, and the loop then returns to
// the overlay the pod recorded. The app's hook runs only where asked, which the pod's own return never does.
func (s *supervisor) reload(ctx context.Context, next *staged, asked runtimecontract.Reload, reply *runtimecontract.BuildReply) error {
	var output tail
	err := s.prepare(ctx, next, asked.Page, asked.Hook, &output)
	if err == nil {
		reply.Output = output.String()
		err = s.unasked(ctx, func(ctx context.Context) error {
			return s.launch(ctx, runtimecontract.Reload{Source: asked.Source, Page: asked.Page}, next.steps.Start, &output)
		})
	}
	if err != nil {
		reply.Output = output.String()
	}
	return err
}

// build prepares the overlay next holds as a deployment runs it, and then, as asked, freezes the source directory into
// an image and runs a command there. It leaves no app.
func (s *supervisor) build(ctx context.Context, repository, base *remote.Repository, next *staged, asked runtimecontract.Build, reply *runtimecontract.BuildReply) error {
	var output tail
	err := s.prepare(ctx, next, asked.Page, false, &output)
	if err == nil && asked.Freeze != nil && len(next.steps.Prune) != 0 {
		err = s.run(ctx, next.steps.Prune, &output)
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
// asked, the server's, and the hook where asked. An install sees the project alone, and what the CLI generated beside it
// comes after. For reloads the directory is a working directory, which the app's tools go on from. It starts from the
// seed again for the other profile, after a step that left nothing to go on from, and for a build, unless resume finds
// that starting there would only repeat the install before.
func (s *supervisor) prepare(ctx context.Context, next *staged, page, hook bool, output io.Writer) error {
	s.app.Swap(nil).stop()
	resumed := next.profile == recipe.Deployment && !s.held.torn && s.resume(next)
	fresh := !resumed && (next.profile == recipe.Deployment || s.held.torn || s.held.profile != next.profile)
	due := fresh || !resumed && (next.steps.Open || next.install != s.held.installed)
	if !fresh && !resumed {
		if err := s.apply(next, due); err != nil {
			fmt.Fprintln(os.Stderr, "starting again from the toolchains alone:", err)
			fresh, due = true, true
		}
	}
	if fresh {
		if err := errors.Join(s.empty(), s.apply(next, due)); err != nil {
			s.held.torn = true
			return fmt.Errorf("%w: %w", errUnusable, err)
		}
	}
	project, generated := split(next.entries)
	if due {
		s.held = tree{profile: next.profile, entries: project}
		// The files there are links to the staged ones, whose removal shows as a change of them.
		for name, brought := range project {
			if !brought.mode.IsDir() {
				_ = os.Remove(filepath.Join(next.dir, name))
			}
		}
		if err := s.run(ctx, next.steps.Install, output); err != nil {
			return err
		}
		s.held.installed = next.install
		if next.profile == recipe.Deployment {
			s.held.left = s.scan()
		}
	}
	if due || resumed {
		if err := s.bring(next.dir, generated, true); err != nil {
			s.held.torn = true
			return fmt.Errorf("add what the CLI generated: %w", err)
		}
	}
	s.held.entries = next.entries
	_ = remove(next.dir)
	var after [][]string
	if page {
		after = append(after, next.steps.Build...)
	}
	after = append(after, next.steps.Compile...)
	if hook && next.steps.Hook != nil {
		after = append(after, next.steps.Hook)
	}
	return s.run(ctx, after, output)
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
