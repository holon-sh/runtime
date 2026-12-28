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
	"strings"
	"sync"
	"sync/atomic"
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
	root string
	// client reaches the registry and the children, and control the page server's socket.
	client, control *http.Client
	// app is the running app, and page the running development server of its page. Requests are proxied to them.
	app, page atomic.Pointer[child]
	// paged says that page serves the app's page, also while it is down, and not the app. The loop alone changes it.
	paged atomic.Bool
	// idle says that the pod does nothing until it is asked, so that no child is coming unless a request waits. The
	// loop alone changes it.
	idle atomic.Bool
	// staging has room for the requests whose overlays may lie beside the source directory at once.
	staging chan struct{}
	// base is the last base that a save lay over, once there was one. Nothing changes it, but another can take its
	// place, which basing guards.
	base   unpacked
	basing sync.RWMutex
	// asked carries the requests whose overlays are staged to the loop, which alone changes the source directory,
	// the children, and the fields below. waiting counts those that it has yet to take.
	asked   chan *job
	waiting atomic.Int32
	held    tree
	// returning says that the pod is going back to its record by itself, and not doing what a request asks.
	returning bool
	// seeded names what the seed puts in the source directory: the toolchains, which no overlay may take the place
	// of. It does not change.
	seeded []string
}

// job is a reload or a build that was asked for, with its overlay staged.
type job struct {
	ctx    context.Context
	place  runtimecontract.OverlayRecord
	token  string
	reload runtimecontract.Reload
	// overlay is the overlay that reload names, if it came with the request and not only its name.
	overlay carried
	// build is what a build asks for, and nil for a reload.
	build *runtimecontract.Build
	next  *staged
	done  chan answer
}

// why returns err, or that asked ended if it has: whatever failed then, that is the reason.
func (asked *job) why(err error) error {
	if err != nil && asked.ctx.Err() != nil {
		return errEnded
	}
	return err
}

// push has repository hold the overlay that came with asked, if one did. It returns once the registry has taken the
// request's token and waits for the overlay, with what then tells how that ended.
func (asked *job) push(ctx context.Context, repository *remote.Repository) (<-chan error, error) {
	pushed := make(chan error, 1)
	if len(asked.overlay) == 0 {
		// The pod fetched the overlay with the token.
		pushed <- nil
		return pushed, nil
	}
	overlay := &awaited{Reader: bytes.NewReader(asked.overlay), read: make(chan struct{})}
	go func() { pushed <- repository.Blobs().Push(ctx, asked.next.overlay, overlay) }()
	select {
	case <-overlay.read:
		return pushed, nil
	case err := <-pushed:
		// It may have ended well before this looked.
		pushed <- err
		return pushed, err
	case <-time.After(recordLimit):
		return nil, fmt.Errorf("the registry opened no upload within %s", recordLimit)
	case <-asked.ctx.Done():
		return nil, asked.ctx.Err()
	}
}

// awaited closes read when it is first read. A push reads what it sends once the registry has opened an upload for it.
type awaited struct {
	io.Reader

	once sync.Once
	read chan struct{}
}

func (a *awaited) Read(p []byte) (int, error) {
	a.once.Do(func() { close(a.read) })
	return a.Reader.Read(p)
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
	// errGaveWay ends the pod's return to its record when a request waits.
	errGaveWay = errors.New("a request came")
)

var (
	// returnLimit is how long the pod's return may take. It is twice what the platform gives a save, because it can
	// have to install at once what several saves did.
	returnLimit = 10 * time.Minute
	// returnPause is how long the pod waits before it tries again to read what it recorded.
	returnPause = 5 * time.Second
	// recordLimit is how long the registry may take to open the upload of a save, and then to record it once its app runs.
	recordLimit = 30 * time.Second
)

// Run serves PORT and proxies it to the app, which it starts in the source directory with a loopback HOST and PORT of
// the app's own. The app starts from the overlay this pod's session recorded, or else from the first reload. Where a
// reload says at which path browsers load the app's page, Run can start the page's development server beside the app,
// and proxies the requests for the page to that.
func Run(ctx context.Context) error {
	root := os.Getenv(reloadDirEnv)
	if !filepath.IsAbs(root) {
		return errors.New(reloadDirEnv + " must name the source directory")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	s := &supervisor{root: root, client: &http.Client{Transport: transport}, control: controlClient(socket(root)), staging: make(chan struct{}, 4), asked: make(chan *job)}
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
	s.stop()
	return err
}

// stop leaves no child running.
func (s *supervisor) stop() {
	s.app.Swap(nil).stop()
	s.page.Swap(nil).stop()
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
		s.idle.Store(again == nil)
		select {
		case next := <-s.asked:
			s.idle.Store(false)
			s.waiting.Add(-1)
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
// the pod does. It gives way to any request, which goes on from what is there: at once where that costs nothing, or else
// at the end of the tool that is running, if someone still waits then. A tool is not cut short for a request, whose
// caller may be gone by the time the pod has started again from the toolchains. returnLimit bounds it all instead.
func (s *supervisor) restore(ctx context.Context) error {
	ctx, cancel := context.WithTimeoutCause(ctx, returnLimit, fmt.Errorf("it did not start within %s", returnLimit))
	defer cancel()
	s.returning = true
	defer func() { s.returning = false }()
	var next *staged
	var back *runtimecontract.Reload
	if err := s.unasked(ctx, func(ctx context.Context) error {
		place, err := where()
		if err != nil {
			return fault{err, http.StatusBadGateway}
		}
		repository := s.repository(place, place.Repository, place.Token)
		if back, err = recorded(ctx, repository, place.Tag); err != nil {
			return fault{err, http.StatusBadGateway}
		}
		if back != nil {
			next, err = s.stage(ctx, repository, *back, nil, recipe.Development)
		}
		return err
	}); err != nil || next == nil {
		return err
	}
	defer func() { _ = remove(next.dir) }()
	var reply runtimecontract.BuildReply
	err := s.reload(ctx, next, *back, &reply)
	if err != nil && !errors.Is(err, errGaveWay) {
		fmt.Fprint(os.Stderr, reply.Output)
	}
	if err != nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return err
}

// unasked does a step that costs nothing to do again. While the pod returns to its record, the step ends as soon as a
// request waits.
func (s *supervisor) unasked(ctx context.Context, step func(context.Context) error) error {
	if !s.returning {
		return step(ctx)
	}
	ctx, end := context.WithCancelCause(ctx)
	defer end(nil)
	go func() {
		for s.waiting.Load() == 0 {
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

// do answers a request whose overlay is staged, and reports whether that overlay's app runs. A reload that starts it is
// recorded before it is answered, by the pod and in the pod's one order of things, so the record and the pod never name
// different overlays. One that already runs was recorded then.
func (s *supervisor) do(ctx context.Context, asked *job) (runs bool, err error) {
	var a answer
	repository := s.repository(asked.place, asked.place.Repository, asked.token)
	switch app := s.app.Load(); {
	case asked.ctx.Err() != nil:
		a.err = asked.ctx.Err()
	case asked.build != nil:
		a.err = s.build(asked.ctx, repository, s.repository(asked.place, protocol.BaseRepository, asked.token), asked.next, *asked.build, &a.reply)
	case app != nil && app.running == asked.reload && s.front() != nil:
		runs = true
	default:
		// The record names the overlay, so the registry has to hold it by then. It takes it while the app is replaced, and
		// need not take it to the end for one that does not start. Nothing of the overlay runs before the registry has taken
		// the token, and the app that runs goes on if it does not.
		pushing, stop := context.WithCancel(ctx)
		defer stop()
		pushed, err := asked.push(pushing, repository)
		if err != nil {
			a.err = fault{fmt.Errorf("record the save: %w", err), http.StatusBadGateway}
			break
		}
		if a.err = s.reload(asked.ctx, asked.next, asked.reload, &a.reply); a.err != nil {
			break
		}
		runs = true
		// The app runs, whether or not who asked for it is still there.
		recording, cancel := context.WithTimeout(ctx, recordLimit)
		select {
		case err = <-pushed:
		case <-recording.Done():
			err = recording.Err()
		}
		if err == nil {
			err = record(recording, repository, asked.place.Tag, asked.next, asked.reload)
		}
		if err != nil {
			a.err, runs = fault{fmt.Errorf("record the save: %w", err), http.StatusBadGateway}, false
			// Its page goes with it, which a return to the record would replace only if there is one.
			s.stop()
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
		find := s.app.Load
		mcp := r.URL.Path == "/mcp" || strings.HasPrefix(r.URL.Path, "/mcp/")
		if !mcp && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
			find = s.front
		}
		if !mcp || r.Method != http.MethodPost || r.Header.Get("Mcp-Method") != "resources/read" || !s.readView(w, r) {
			s.forward(w, r, find)
		}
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

// front returns the running child that serves the page.
func (s *supervisor) front() *child {
	if s.paged.Load() {
		return s.page.Load()
	}
	return s.app.Load()
}

// forward has the child that find returns answer r.
func (s *supervisor) forward(w http.ResponseWriter, r *http.Request, find func() *child) {
	// Unless told otherwise, the server closes r's body as soon as an answer begins. A proxy that has yet to see the body
	// end takes that for a failure, and cuts the answer short.
	_ = http.NewResponseController(w).EnableFullDuplex()
	if c := s.await(r.Context(), find); c != nil {
		c.ServeHTTP(w, r)
		return
	}
	w.Header().Set("Retry-After", "1")
	http.Error(w, "Not running until the next save", http.StatusServiceUnavailable)
}

// await returns the running child that find returns. Without one it waits for the child that the loop is bringing, and
// returns nothing once none is coming or ctx ends.
func (s *supervisor) await(ctx context.Context, find func() *child) *child {
	// The loop stores the child it brought before it is idle, and is no longer idle before it takes who waits, so this
	// reads the three in the other order.
	for coming := true; ; coming = s.waiting.Load() != 0 || !s.idle.Load() {
		if c := find(); c != nil || !coming {
			return c
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(10 * time.Millisecond):
		}
	}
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
		var request runtimecontract.ReloadRequest
		err = protocol.DecodeJSONStrict(body, &request)
		asked.reload, asked.overlay = request.Reload, request.Overlay
	}
	if err == nil && !protocol.ValidDigest(asked.reload.Source) {
		err = errors.New("source must be the digest of an overlay")
	}
	if err == nil && asked.reload.Base != "" && !protocol.ValidDigest(asked.reload.Base) {
		err = errors.New("base must be the digest of an overlay")
	}
	if err == nil && len(asked.overlay) > runtimecontract.MaxReloadOverlay {
		err = fmt.Errorf("a request can carry an overlay of at most %d KiB", runtimecontract.MaxReloadOverlay>>10)
	}
	if err == nil && len(asked.overlay) != 0 && digest.FromBytes(asked.overlay).String() != asked.reload.Source {
		err = errors.New("the overlay in the request is not the one that source names")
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
	if asked.next, err = s.stage(asked.ctx, s.repository(asked.place, asked.place.Repository, asked.token), asked.reload, asked.overlay, profile); err != nil {
		return answer{err: asked.why(err)}
	}
	defer func() { _ = remove(asked.next.dir) }()
	s.waiting.Add(1)
	select {
	case s.asked <- asked:
		return <-asked.done
	case <-asked.ctx.Done():
		s.waiting.Add(-1)
		return answer{err: errEnded}
	}
}

// reload replaces the app with one running asked's overlay, which next holds, and returns once it accepts connections,
// or has the app run on where prepare leaves it running. An overlay whose install or build fails, or whose app or page
// server does not start, leaves no app, and the loop then returns to the overlay the pod recorded. The app's hook runs
// only where asked, which the pod's own return never does.
func (s *supervisor) reload(ctx context.Context, next *staged, asked runtimecontract.Reload, reply *runtimecontract.BuildReply) error {
	var output tail
	err := s.prepare(ctx, next, asked, &output)
	asked.Hook = false
	if err == nil {
		reply.Output = output.String()
		if app := s.app.Load(); app != nil {
			app.running = asked
			return nil
		}
		err = s.unasked(ctx, func(ctx context.Context) error {
			return s.launch(ctx, asked, next.steps.Start, &output)
		})
	}
	if err != nil {
		s.app.Swap(nil).stop()
		reply.Output = output.String()
	}
	return err
}

// build prepares the overlay next holds as a deployment runs it, and then, as asked, freezes the source directory into
// an image and runs a command there. It leaves no app.
func (s *supervisor) build(ctx context.Context, repository, base *remote.Repository, next *staged, asked runtimecontract.Build, reply *runtimecontract.BuildReply) error {
	var output tail
	err := s.prepare(ctx, next, runtimecontract.Reload{Page: asked.Page}, &output)
	if err == nil && asked.Freeze != nil {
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
//
// Where the page has a development server, that takes the place of the page's build, and runs on until an install
// replaces it. The app then runs on too, and no step is due, if the page is all that changed.
func (s *supervisor) prepare(ctx context.Context, next *staged, asked runtimecontract.Reload, output io.Writer) error {
	project, generated := split(next.entries)
	resumed := next.profile == recipe.Deployment && !s.held.torn && s.resume(project)
	fresh := !resumed && (next.profile == recipe.Deployment || s.held.torn || s.held.profile != next.profile)
	due := fresh || !resumed && (next.steps.Open || next.install != s.held.installed)
	changes, app := since(s.held.entries, next.entries), s.app.Load()
	// A build that resumes finds no child running, since what it goes on from is a build too.
	if due {
		s.stop()
	} else if asked.Hook || !s.paged.Load() || app == nil || app.running.Mount != asked.Mount || !changes.within(next.steps.Page) {
		s.app.Swap(nil).stop()
	}
	if !fresh && !resumed {
		entries := next.entries
		if due {
			entries = project
		}
		if err := s.apply(next.dir, entries, due); err != nil {
			fmt.Fprintln(os.Stderr, "starting again from the toolchains alone:", err)
			s.stop()
			fresh, due = true, true
		}
	}
	if fresh {
		if err := errors.Join(s.empty(), s.bring(next.dir, project, true)); err != nil {
			s.held.torn = true
			return fmt.Errorf("%w: %w", errUnusable, err)
		}
	}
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
	if err := s.servePage(ctx, next.steps.Serve, asked, changes, output); err != nil {
		return err
	}
	if s.app.Load() != nil {
		return nil
	}
	var after [][]string
	if asked.Page && !s.paged.Load() {
		after = append(after, next.steps.Build...)
	}
	after = append(after, next.steps.Compile...)
	if asked.Hook && next.steps.Hook != nil {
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
