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
	"maps"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/holon-sh/cli/pkg/appcheck"
	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
)

const (
	defaultRootDir   = "/app"
	defaultStepGrace = 5 * time.Second
	defaultStopGrace = 5 * time.Second
	pageDrainWait    = 50 * time.Millisecond
	outputTailBytes  = 16 << 10
	restoreTimeout   = 10 * time.Minute

	defaultRestartDelay = time.Second
	defaultRestartReset = 30 * time.Second
	restartTimeout      = time.Minute
	checkTimeout        = 5 * time.Minute
	restartLimit        = 5
)

type Config struct {
	RootDir, ListenAddr, CheckpointFile string
	AppArgs                             []string
	HTTPTransport                       http.RoundTripper
	StepGrace, StopGrace                time.Duration
	// RestartDelay is the wait before the second restart in a row. Each further one doubles it.
	// RestartReset is how long a restarted app must run before the next exit counts as the first.
	RestartDelay, RestartReset time.Duration
}

type Service struct {
	Name, Addr, Mount, Socket string
	PageClient                *http.Client
	Proc                      *child
	Handler                   http.Handler

	restart func(context.Context) (*Service, error)
	alive   atomic.Bool
	exited  chan struct{} // Closed once the router snapshot shows the exit.
	mu      sync.Mutex
	retired bool
	wg      sync.WaitGroup
}

func (svc *Service) Alive() bool { return svc != nil && svc.alive.Load() }

func (svc *Service) acquire() bool {
	if svc == nil {
		return false
	}
	svc.mu.Lock()
	defer svc.mu.Unlock()
	if svc.retired || !svc.alive.Load() {
		return false
	}
	svc.wg.Add(1)
	return true
}

func (svc *Service) release() { svc.wg.Done() }

func (svc *Service) drainAndStop(ctxDone <-chan struct{}, maxWait time.Duration) {
	if svc == nil {
		return
	}
	svc.mu.Lock()
	svc.retired = true
	svc.mu.Unlock()
	if maxWait > 0 {
		done := make(chan struct{})
		go func() { svc.wg.Wait(); close(done) }()
		timer := time.NewTimer(maxWait)
		select {
		case <-done:
			timer.Stop()
		case <-ctxDone:
			timer.Stop()
		case <-timer.C:
		}
	}
	svc.Proc.Stop()
	if svc.PageClient != nil {
		svc.PageClient.CloseIdleConnections()
	}
	if svc.Socket != "" {
		_ = os.Remove(svc.Socket)
	}
}

type RouterSnapshot struct {
	App, Page  *Service
	Busy       bool
	Restarting bool // A restart is scheduled, and requests do not wait for it.
	Changed    chan struct{}
}

type syncFlags struct {
	page, hook bool
	mount      string
}

type syncRequest struct {
	ctx       context.Context
	stagedDir string
	meta      treeMeta
	flags     syncFlags
	over      func() // ends its turn, before the reply lets the next sync come
	done      chan syncOutcome
}

type syncOutcome struct {
	status int
	reply  runtimecontract.SyncReply
}

type actorState struct {
	genCounter           uint64
	meta                 treeMeta
	pageMeta             *treeMeta
	pageEnvDir           string
	nonPageDigest, mount string
	pyEnvDir, nodeEnvDir string
	nodeNeedsLocal       bool
	pageFlag             bool
	app, page            *Service
	genDir               string
	recipe               recipe.Recipe // of the source in genDir
	passed               string        // the digest of the last source that the check accepted
}

type Supervisor struct {
	cfg           Config
	root          string
	httpTransport http.RoundTripper

	ctx           context.Context
	cancel        context.CancelFunc
	snapMu        sync.Mutex
	snapshot      atomic.Pointer[RouterSnapshot]
	pendingSyncs  int
	actorBusy     bool
	restoreCancel context.CancelFunc
	stageSeq      atomic.Uint64

	requests  chan *syncRequest
	actor     actorState
	addrMu    sync.Mutex
	lastAddr  string
	envMu     sync.Mutex
	envRefs   map[string]int
	closeOnce sync.Once
	actorDone chan struct{}
	bgWG      sync.WaitGroup
}

func (s *Supervisor) dir(parts ...string) string {
	return filepath.Join(append([]string{s.root}, parts...)...)
}

func Run(ctx context.Context) error {
	sup, err := NewSupervisor(ctx, Config{
		CheckpointFile: strings.TrimSpace(os.Getenv(runtimecontract.CheckpointFileEnv)),
		AppArgs:        os.Args[1:],
	})
	if err != nil {
		return err
	}
	defer sup.Close()

	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", sup.cfg.ListenAddr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: sup, ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	served := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		served <- err
	}()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		<-served
		return ctx.Err()
	}
}

func NewSupervisor(parentCtx context.Context, cfg Config) (*Supervisor, error) {
	root := filepath.Clean(cmp.Or(strings.TrimSpace(cfg.RootDir), strings.TrimSpace(os.Getenv(runtimecontract.RootDirEnv)), defaultRootDir))
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("host: root dir must be absolute (got %q)", root)
	}
	cfg.RootDir, cfg.ListenAddr = root, cmp.Or(cfg.ListenAddr, ":"+cmp.Or(os.Getenv("PORT"), "3000"))
	cfg.StepGrace, cfg.StopGrace = cmp.Or(cfg.StepGrace, defaultStepGrace), cmp.Or(cfg.StopGrace, defaultStopGrace)
	cfg.RestartDelay, cfg.RestartReset = cmp.Or(cfg.RestartDelay, defaultRestartDelay), cmp.Or(cfg.RestartReset, defaultRestartReset)
	transport := cfg.HTTPTransport
	if transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		transport = t
	}
	for _, sub := range []string{"envs", "gen", "cache", ".cache", "run", "tmp", "home"} {
		if err := os.MkdirAll(filepath.Join(root, sub), 0o755); err != nil {
			return nil, fmt.Errorf("host: mkdir %s: %w", sub, err)
		}
	}
	sweepStartup(filepath.Join(root, "gen"), filepath.Join(root, "envs"), filepath.Join(root, "run"), filepath.Join(root, "tmp"))

	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(parentCtx)
	s := &Supervisor{
		cfg: cfg, root: root, httpTransport: transport,
		ctx: ctx, cancel: cancel, requests: make(chan *syncRequest), envRefs: make(map[string]int), actorDone: make(chan struct{}),
		actorBusy: cfg.CheckpointFile != "",
	}
	s.snapshot.Store(&RouterSnapshot{Busy: s.actorBusy, Changed: make(chan struct{})})
	go func() { defer close(s.actorDone); s.runActor() }()
	return s, nil
}

func sweepStartup(genRoot, envsDir, runDir, tmpDir string) {
	for _, dir := range []string{genRoot, runDir, tmpDir} {
		for _, e := range readDir(dir) {
			_ = removeTree(filepath.Join(dir, e.Name()))
		}
	}
	for _, e := range readDir(envsDir) {
		p := filepath.Join(envsDir, e.Name())
		if strings.HasPrefix(e.Name(), ".stage-") || !fileExists(filepath.Join(p, envReadyMarker)) {
			_ = removeTree(p)
		} else {
			_ = removeTree(filepath.Join(p, ".gen"))
		}
	}
}

func (s *Supervisor) Close() {
	s.closeOnce.Do(func() {
		s.cancel()
		s.updateSnapshot(func(next *RouterSnapshot) bool {
			if s.restoreCancel != nil {
				s.restoreCancel()
			}
			next.App, next.Page, next.Restarting, s.actorBusy = nil, nil, false, false
			return true
		})
		<-s.actorDone
		s.actor.app.drainAndStop(s.ctx.Done(), 0)
		s.actor.page.drainAndStop(s.ctx.Done(), 0)
		s.bgWG.Wait()
	})
}

func (s *Supervisor) updateSnapshot(mutate func(next *RouterSnapshot) bool) {
	s.snapMu.Lock()
	cur := s.snapshot.Load()
	next := *cur
	changed := mutate(&next)
	if wantBusy := s.pendingSyncs > 0 || s.actorBusy; next.Busy != wantBusy {
		next.Busy, changed = wantBusy, true
	}
	if changed {
		next.Changed = make(chan struct{})
		s.snapshot.Store(&next)
		close(cur.Changed)
	}
	s.snapMu.Unlock()
}

// runActor applies syncs one at a time. Between them it restarts an app that exits, at once and then after doubling
// delays. After restartLimit restarts in a row it waits for the next sync.
func (s *Supervisor) runActor() {
	seedGoCache(s.root)
	if s.cfg.CheckpointFile != "" {
		s.runBootRestore()
	}
	var restarts int
	var started time.Time
	var restart <-chan time.Time
	exited := s.settle()
	for s.ctx.Err() == nil {
		select {
		case req := <-s.requests:
			s.setBusy(true, false)
			out := s.applySync(req.ctx, req.stagedDir, req.meta, req.flags)
			restarts, restart, exited = 0, nil, s.settle()
			if out.status == http.StatusOK {
				s.check(req.ctx, &out.reply)
			}
			req.over()
			req.done <- out
		case <-exited:
			exited = nil
			if time.Since(started) >= s.cfg.RestartReset {
				restarts = 0
			}
			if restarts < restartLimit {
				restart = time.After(s.restartDelay(restarts))
			}
			s.setBusy(restarts == 0, restart != nil && restarts > 0)
		case <-restart:
			restart = nil
			s.setBusy(true, false)
			err := s.restartApp()
			if errors.Is(err, context.Canceled) {
				// The sync it gave way to may yet be refused.
				restart = time.After(20 * time.Millisecond)
				continue
			}
			if err != nil {
				_, _ = fmt.Fprintf(os.Stderr, "restart: %v\n", err)
			}
			started = time.Now()
			restarts++
			exited = s.settle()
		case <-s.ctx.Done():
		}
	}
}

func (s *Supervisor) restartDelay(restarts int) time.Duration {
	return s.cfg.RestartDelay * time.Duration(1<<min(restarts, restartLimit)>>1)
}

func (s *Supervisor) setBusy(busy, restarting bool) {
	s.updateSnapshot(func(next *RouterSnapshot) bool {
		changed := next.Restarting != restarting
		s.actorBusy, next.Restarting = busy, restarting
		return changed
	})
}

// settle ends the actor's turn and returns what closes when the app exits. If it already has, requests go on waiting.
func (s *Supervisor) settle() <-chan struct{} {
	app := s.actor.app
	s.updateSnapshot(func(next *RouterSnapshot) bool {
		changed := next.Restarting
		s.actorBusy, next.Restarting = app != nil && !app.Alive(), false
		return changed
	})
	if app == nil {
		return nil
	}
	return app.exited
}

// restartApp starts the exited app again in its generation. It returns context.Canceled when it gives way to a sync.
func (s *Supervisor) restartApp() error {
	ctx, done := s.untilSync(0, restartTimeout)
	defer done()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	app, err := s.actor.app.restart(ctx)
	if err != nil {
		return err
	}
	s.actor.app = app
	s.updateSnapshot(func(next *RouterSnapshot) bool { next.App = app; return true })
	s.startServiceWatcher(app)
	return nil
}

// untilSync returns a context that ends after timeout, or as soon as more syncs are pending than the ones being applied.
func (s *Supervisor) untilSync(applied int, timeout time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithTimeout(s.ctx, timeout)
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	if s.pendingSyncs > applied {
		cancel()
	} else {
		s.restoreCancel = cancel
	}
	return ctx, func() { s.snapMu.Lock(); s.restoreCancel = nil; s.snapMu.Unlock(); cancel() }
}

func (s *Supervisor) runBootRestore() {
	for restarts := 0; ; restarts++ {
		err := s.restoreCheckpoint(s.restartDelay(restarts))
		if err == nil || errors.Is(err, context.Canceled) {
			return
		}
		_, _ = fmt.Fprintf(os.Stderr, "boot restore failed: %v\n", err)
		s.setBusy(false, true)
	}
}

func (s *Supervisor) restoreCheckpoint(delay time.Duration) error {
	ctx, done := s.untilSync(0, delay+restoreTimeout)
	defer done()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
	}
	s.setBusy(true, false)
	stagedDir := s.dir("gen", fmt.Sprintf("restore-%d", s.stageSeq.Add(1)))
	meta, flags, found, err := fetchCheckpoint(ctx, s.httpTransport, s.cfg.CheckpointFile, stagedDir)
	if err != nil || !found {
		_ = removeTree(stagedDir)
		return cmp.Or(ctx.Err(), err)
	}
	// Never re-run pre-deploy hooks on pod restart.
	if out := s.applySync(ctx, stagedDir, meta, flags); out.status != http.StatusOK {
		return cmp.Or(ctx.Err(), fmt.Errorf("apply (%d): %s", out.status, out.reply.Error))
	}
	return nil
}

func (s *Supervisor) HandleSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if ct := r.Header.Get(protocol.HeaderContentType); ct != "" {
		if mt, _, _ := mime.ParseMediaType(ct); mt != runtimecontract.SourceMediaType {
			writeJSON(w, http.StatusUnsupportedMediaType, runtimecontract.SyncReply{Error: "expected " + runtimecontract.SourceMediaType})
			return
		}
	}
	s.updateSnapshot(func(*RouterSnapshot) bool {
		if s.restoreCancel != nil {
			s.restoreCancel()
		}
		s.pendingSyncs++
		return false
	})
	over := sync.OnceFunc(func() { s.updateSnapshot(func(*RouterSnapshot) bool { s.pendingSyncs--; return false }) })
	defer over()

	stagedDir := s.dir("gen", fmt.Sprintf("in-%d", s.stageSeq.Add(1)))
	meta, err := extractTarZstd(r.Body, stagedDir)
	if err != nil {
		_ = removeTree(stagedDir)
		code := http.StatusBadRequest
		if errors.Is(err, syscall.ENOSPC) {
			code = http.StatusInsufficientStorage
		}
		writeJSON(w, code, runtimecontract.SyncReply{Error: err.Error()})
		return
	}

	q := r.URL.Query()
	req := &syncRequest{
		ctx: r.Context(), stagedDir: stagedDir, meta: meta, over: over, done: make(chan syncOutcome, 1),
		flags: syncFlags{page: q.Get("page") == "1" || q.Get("page") == "true", mount: q.Get("mount"), hook: q.Get("hook") == "1" || q.Get("hook") == "true"},
	}
	select {
	case s.requests <- req:
	case <-r.Context().Done():
		_ = removeTree(stagedDir)
		writeJSON(w, http.StatusServiceUnavailable, runtimecontract.SyncReply{Error: r.Context().Err().Error()})
		return
	case <-s.ctx.Done():
		_ = removeTree(stagedDir)
		writeJSON(w, http.StatusServiceUnavailable, runtimecontract.SyncReply{Error: "supervisor is stopping"})
		return
	}
	select {
	case out := <-req.done:
		writeJSON(w, out.status, out.reply)
	case <-r.Context().Done():
	case <-s.ctx.Done():
		writeJSON(w, http.StatusServiceUnavailable, runtimecontract.SyncReply{Error: "supervisor is stopping"})
	}
}

func (s *Supervisor) applySync(callerCtx context.Context, stagedDir string, meta treeMeta, flags syncFlags) syncOutcome {
	defer func() { _ = removeTree(stagedDir) }()

	if s.actor.app.Alive() && s.actor.meta.Digest == meta.Digest &&
		s.actor.pageFlag == flags.page && s.actor.mount == flags.mount && !flags.hook &&
		(s.actor.page == nil || s.actor.page.Alive()) {
		return syncOutcome{status: http.StatusOK, reply: runtimecontract.SyncReply{Digest: meta.Digest}}
	}

	rec, err := recipe.Read(userFS{FS: os.DirFS(stagedDir), generated: meta.Generated}, recipe.Development)
	if err != nil {
		return stepFailure(meta.Digest, err, "")
	}
	var pyInstall, nodeInstall []string
	for _, cmd := range rec.Install {
		if len(cmd) == 0 {
			continue
		}
		if cmd[0] == "uv" {
			pyInstall = cmd
		} else {
			nodeInstall = cmd
		}
	}
	var pyEnvDir, nodeEnvDir string
	if len(pyInstall) > 0 {
		pyEnvDir = s.dir("envs", "py-"+pythonDepKey(meta))
	}
	if len(nodeInstall) > 0 {
		nodeEnvDir = s.dir("envs", "node-"+nodeDepKey(meta, rec.NodeManager))
	}

	wantsPage, npDigest := flags.page && flags.mount != "" && len(rec.Serve) > 0, nonPageDigest(meta, rec.Page)
	stepCtx, stepCancel := context.WithCancel(s.ctx)
	if callerCtx != nil && callerCtx.Done() != nil {
		stop := context.AfterFunc(callerCtx, stepCancel)
		defer stop()
	}
	defer stepCancel()
	baseEnv := s.baseEnv()
	var output outputTail

	// Fast-path page-only Vite HMR (~15-30ms, zero App restart).
	if wantsPage && s.actor.app.Alive() && s.actor.page.Alive() &&
		s.actor.mount == flags.mount && !flags.hook &&
		s.actor.pageMeta != nil && s.actor.pageEnvDir == s.actor.nodeEnvDir &&
		s.actor.nodeEnvDir == nodeEnvDir && s.actor.nonPageDigest == npDigest {
		nextPage, spawned, err := s.reconcilePage(stepCtx, stagedDir, s.actor.nodeEnvDir, meta, rec, flags.mount, s.actor.nodeNeedsLocal, baseEnv, &output)
		if err != nil {
			return stepFailure(meta.Digest, err, output.String())
		}
		if err := syncDistMCP(s.actor.nodeEnvDir, s.actor.genDir); err != nil {
			spawned.drainAndStop(s.ctx.Done(), 0)
			return stepFailure(meta.Digest, fmt.Errorf("sync dist/mcp: %w", err), output.String())
		}
		prevMeta := s.actor.meta
		if _, _, err := syncPageDir(stagedDir, s.actor.genDir, &prevMeta, meta); err != nil {
			spawned.drainAndStop(s.ctx.Done(), 0)
			return stepFailure(meta.Digest, fmt.Errorf("sync gen page files: %w", err), output.String())
		}
		oldPage := s.actor.page
		s.actor.meta, s.actor.page = meta, nextPage
		s.updateSnapshot(func(next *RouterSnapshot) bool { next.Page = nextPage; return true })
		if spawned != nil {
			s.startServiceWatcher(spawned)
			s.retireAsync(nil, oldPage, "", "", "")
		}
		return syncOutcome{status: http.StatusOK, reply: runtimecontract.SyncReply{Digest: meta.Digest, Output: output.String()}}
	}

	s.retainEnvs(pyEnvDir, nodeEnvDir)
	committedEnvs := false
	defer func() {
		if !committedEnvs {
			s.releaseAndPruneEnvs(pyEnvDir, nodeEnvDir)
		}
	}()

	var nodeNeedsLocal bool
	if len(pyInstall) > 0 {
		if err := ensurePython(stepCtx, pyEnvDir, stagedDir, meta, pyInstall, baseEnv, &output, s.cfg.StepGrace); err != nil {
			return stepFailure(meta.Digest, fmt.Errorf("python install: %w", err), output.String())
		}
	}
	if len(nodeInstall) > 0 {
		if nodeNeedsLocal, err = ensureNode(stepCtx, nodeEnvDir, stagedDir, meta, nodeInstall, baseEnv, &output, s.cfg.StepGrace); err != nil {
			return stepFailure(meta.Digest, fmt.Errorf("node install: %w", err), output.String())
		}
	}

	s.actor.genCounter++
	seq := strconv.FormatUint(s.actor.genCounter, 10)
	genDir := s.dir("gen", seq)
	if nodeEnvDir != "" {
		genDir = filepath.Join(nodeEnvDir, ".gen", seq)
	}
	if err := os.MkdirAll(filepath.Dir(genDir), 0o755); err != nil {
		return stepFailure(meta.Digest, err, output.String())
	}
	if err := os.Rename(stagedDir, genDir); err != nil {
		return stepFailure(meta.Digest, err, output.String())
	}
	stagedDir = ""
	keepGenDir := false
	defer func() {
		if !keepGenDir {
			_ = removeTree(genDir)
		}
	}()

	genEnv := setEnvMap(baseEnv, map[string]string{"PWD": genDir}, nil)
	if pyEnvDir != "" {
		if genEnv, err = attachPython(genDir, pyEnvDir, meta, genEnv); err != nil {
			return stepFailure(meta.Digest, fmt.Errorf("attach python: %w", err), output.String())
		}
	}
	if nodeEnvDir != "" {
		if nodeNeedsLocal {
			if err := installNodeOffline(stepCtx, genDir, rec.NodeManager, rec.NodeLocked, baseEnv, &output, s.cfg.StepGrace); err != nil {
				return stepFailure(meta.Digest, fmt.Errorf("offline node workspace install: %w", err), output.String())
			}
			genEnv = prependPath(genEnv, filepath.Join(genDir, "node_modules", ".bin"))
		} else {
			genEnv = prependPath(genEnv, filepath.Join(nodeEnvDir, "node_modules", ".bin"))
		}
	}

	servesPage := wantsPage && nodeEnvDir != "" && fileExistsIn(nodeEnvDir, rec.Serve[0])
	origPageMeta, origPageEnvDir := s.actor.pageMeta, s.actor.pageEnvDir
	var nextPage, spawnedPage, newApp *Service
	defer func() {
		if keepGenDir {
			return
		}
		spawnedPage.drainAndStop(s.ctx.Done(), 0)
		newApp.drainAndStop(s.ctx.Done(), 0)
		if !servesPage {
			return
		}
		if s.actor.nodeEnvDir != nodeEnvDir {
			s.actor.pageMeta, s.actor.pageEnvDir = origPageMeta, origPageEnvDir
			return
		}
		if s.actor.app != nil && s.actor.page != nil && s.actor.genDir != "" {
			prev := s.actor.pageMeta
			if s.actor.pageEnvDir != nodeEnvDir {
				prev = nil
			}
			s.actor.pageMeta = nil
			if changed, removed, rbErr := syncPageDir(s.actor.genDir, nodeEnvDir, prev, s.actor.meta); rbErr == nil {
				m := s.actor.meta
				s.actor.pageMeta, s.actor.pageEnvDir = &m, nodeEnvDir
				if s.actor.page.Alive() {
					_ = tellPage(s.ctx, s.actor.page.PageClient, changed, removed)
				}
			}
		}
	}()
	startPage := func(ctx context.Context) (_ *Service, err error) {
		if nextPage, spawnedPage, err = s.reconcilePage(ctx, genDir, nodeEnvDir, meta, rec, flags.mount, nodeNeedsLocal, baseEnv, &output); err != nil {
			return nil, err
		}
		if err := syncDistMCP(nodeEnvDir, genDir); err != nil {
			return nil, fmt.Errorf("sync dist/mcp: %w", err)
		}
		return spawnedPage, nil
	}
	startApp := func(ctx context.Context) (_ *Service, err error) {
		newApp, err = s.startApp(ctx, genDir, nodeEnvDir, rec.Start, genEnv, &output)
		return newApp, err
	}

	// A compile or hook step may read dist/mcp, so the page starts before those steps. Otherwise it starts with the app.
	starts := []func(context.Context) (*Service, error){startApp}
	runHook := flags.hook && len(rec.Hook) > 0
	if servesPage && len(rec.Compile) == 0 && !runHook {
		starts = append(starts, startPage)
	} else if servesPage {
		if _, err := startPage(stepCtx); err != nil {
			return stepFailure(meta.Digest, err, output.String())
		}
	}

	if !servesPage && flags.page {
		for _, cmd := range rec.Build {
			if err := runStep(stepCtx, genDir, resolveArgv(genDir, nodeEnvDir, cmd), genEnv, &output, s.cfg.StepGrace); err != nil {
				return stepFailure(meta.Digest, fmt.Errorf("page build: %w", err), output.String())
			}
		}
	}
	for _, cmd := range rec.Compile {
		if err := runStep(stepCtx, genDir, resolveArgv(genDir, nodeEnvDir, cmd), genEnv, &output, s.cfg.StepGrace); err != nil {
			return stepFailure(meta.Digest, fmt.Errorf("compile: %w", err), output.String())
		}
	}
	if runHook {
		if err := runStep(stepCtx, genDir, resolveArgv(genDir, nodeEnvDir, rec.Hook), genEnv, io.MultiWriter(&output, os.Stdout), s.cfg.StepGrace); err != nil {
			return stepFailure(meta.Digest, fmt.Errorf("pre-deploy hook: %w", err), output.String())
		}
	}

	if err := startAll(stepCtx, starts...); err != nil {
		return stepFailure(meta.Digest, err, output.String())
	}

	keepGenDir = true
	committedEnvs = true
	oldApp, oldPage, oldGenDir := s.actor.app, s.actor.page, s.actor.genDir
	oldPyEnv, oldNodeEnv := s.actor.pyEnvDir, s.actor.nodeEnvDir
	cleanOldPageFiles := s.actor.pageMeta != nil && !servesPage && s.actor.pageEnvDir == nodeEnvDir && nodeEnvDir != ""

	s.actor.meta, s.actor.nonPageDigest = meta, npDigest
	s.actor.pageFlag, s.actor.mount = flags.page, flags.mount
	s.actor.pyEnvDir, s.actor.nodeEnvDir, s.actor.nodeNeedsLocal = pyEnvDir, nodeEnvDir, nodeNeedsLocal
	if !servesPage {
		s.actor.pageMeta, s.actor.pageEnvDir = nil, ""
	}
	s.actor.app, s.actor.page, s.actor.genDir, s.actor.recipe = newApp, nextPage, genDir, rec

	s.updateSnapshot(func(next *RouterSnapshot) bool { next.App, next.Page = newApp, nextPage; return true })
	s.startServiceWatcher(newApp)
	if spawnedPage != nil {
		s.startServiceWatcher(spawnedPage)
	}
	if oldPage == nextPage {
		oldPage = nil
	}
	if cleanOldPageFiles {
		cleanNonPreserved(nodeEnvDir)
	}
	s.retireAsync(oldApp, oldPage, oldGenDir, oldPyEnv, oldNodeEnv)
	return syncOutcome{status: http.StatusOK, reply: runtimecontract.SyncReply{Digest: meta.Digest, Output: output.String()}}
}

// check adds to reply why holon deploy would refuse the source that runs, which goes on running. It comes after the start:
// the clients that a page needs are made from what the app serves. It gives way to the next sync and to a restart of the
// app. A source that passed is not checked again.
func (s *Supervisor) check(caller context.Context, reply *runtimecontract.SyncReply) {
	if s.actor.passed == s.actor.meta.Digest {
		return
	}
	waits, done := s.untilSync(1, checkTimeout)
	defer done()
	ctx, cancel := context.WithCancel(waits)
	defer cancel()
	defer context.AfterFunc(caller, cancel)()
	go func(exited <-chan struct{}) {
		select {
		case <-exited:
			cancel()
		case <-ctx.Done():
		}
	}(s.actor.app.exited)

	var output outputTail
	env := setEnvMap(s.baseEnv(), map[string]string{"PWD": s.actor.genDir}, nil)
	err := appcheck.InImage(ctx, s.actor.genDir, s.actor.recipe, s.dir("cache", "mypy"), env, &output)
	_, refused := errors.AsType[appcheck.Refusal](err)
	switch {
	case ctx.Err() != nil:
		reply.Error = "not checked: the check was interrupted"
	case refused:
		reply.Error = fmt.Sprintf("runs, but holon deploy would refuse it: type check: %v", err)
	case err != nil:
		reply.Error = fmt.Sprintf("runs, but could not be checked: %v", err)
	default:
		s.actor.passed = s.actor.meta.Digest
	}
	reply.Output += output.String()
}

func (s *Supervisor) retainEnvs(dirs ...string) {
	s.envMu.Lock()
	for _, d := range dirs {
		if d != "" {
			s.envRefs[d]++
		}
	}
	s.envMu.Unlock()
}

func (s *Supervisor) releaseAndPruneEnvs(dirs ...string) {
	var trash []string
	s.envMu.Lock()
	released := false
	for _, d := range dirs {
		if d == "" {
			continue
		}
		released = true
		if s.envRefs[d] <= 1 {
			delete(s.envRefs, d)
		} else {
			s.envRefs[d]--
		}
	}
	if released {
		envsDir := s.dir("envs")
		for _, e := range readDir(envsDir) {
			if strings.HasPrefix(e.Name(), ".stage-") {
				continue
			}
			full := filepath.Join(envsDir, e.Name())
			if s.envRefs[full] == 0 {
				dst := s.dir("tmp", fmt.Sprintf("trash-%d", s.stageSeq.Add(1)))
				if os.Rename(full, dst) == nil {
					trash = append(trash, dst)
				}
			}
		}
	}
	s.envMu.Unlock()
	for _, dst := range trash {
		_ = removeTree(dst)
	}
}

func (s *Supervisor) reconcilePage(ctx context.Context, srcDir, pageDir string, meta treeMeta, rec recipe.Recipe, mount string, needsLocal bool, baseEnv []string, output *outputTail) (active, spawned *Service, err error) {
	prev := s.actor.pageMeta
	if s.actor.pageEnvDir != pageDir {
		prev = nil
	}
	s.actor.pageMeta = nil
	changed, removed, err := syncPageDir(srcDir, pageDir, prev, meta)
	if err != nil {
		return nil, nil, fmt.Errorf("sync page dir: %w", err)
	}
	if needsLocal && prev == nil {
		if err := installNodeOffline(ctx, pageDir, rec.NodeManager, rec.NodeLocked, baseEnv, output, s.cfg.StepGrace); err != nil {
			return nil, nil, fmt.Errorf("offline page workspace install: %w", err)
		}
	}
	m := meta
	s.actor.pageMeta, s.actor.pageEnvDir = &m, pageDir
	if s.actor.page.Alive() && s.actor.nodeEnvDir == pageDir && s.actor.mount == mount {
		if tellPage(s.ctx, s.actor.page.PageClient, changed, removed) == nil {
			return s.actor.page, nil, nil
		}
	}
	sock := s.dir("run", fmt.Sprintf("page-%d.sock", s.stageSeq.Add(1)))
	p, err := s.startPage(ctx, pageDir, sock, rec.Serve, mount, baseEnv, output)
	return p, p, err
}

func (s *Supervisor) retireAsync(oldApp, oldPage *Service, oldGenDir, oldPyEnv, oldNodeEnv string) {
	if oldApp == nil && oldPage == nil && oldGenDir == "" && oldPyEnv == "" && oldNodeEnv == "" {
		return
	}
	s.bgWG.Go(func() {
		oldApp.drainAndStop(s.ctx.Done(), s.cfg.StopGrace)
		oldPage.drainAndStop(s.ctx.Done(), pageDrainWait)
		_ = removeTree(oldGenDir)
		s.releaseAndPruneEnvs(oldPyEnv, oldNodeEnv)
	})
}

// startAll runs starts together and returns once every service they start is ready. The first to fail, or to exit while
// another is starting, cancels the others, and startAll returns its error. The caller stops the services that did start.
func startAll(ctx context.Context, starts ...func(context.Context) (*Service, error)) error {
	ctx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	var wg sync.WaitGroup
	var ready atomic.Int32
	allReady := make(chan struct{})
	for _, start := range starts {
		wg.Go(func() {
			svc, err := start(ctx)
			switch {
			case err != nil:
				fail(err)
			case int(ready.Add(1)) == len(starts):
				close(allReady)
			case svc != nil:
				select {
				case err := <-svc.Proc.Done():
					fail(fmt.Errorf("%s: exited during startup: %w", svc.Name, cmp.Or(err, errors.New("exit status 0"))))
				case <-allReady:
				case <-ctx.Done():
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

// allocAddr never returns the same address twice in a row: a service starting at the same time may not have bound the
// last one yet.
func (s *Supervisor) allocAddr() (string, error) {
	s.addrMu.Lock()
	defer s.addrMu.Unlock()
	for {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return "", err
		}
		defer func() { _ = ln.Close() }()
		if addr := ln.Addr().String(); addr != s.lastAddr {
			s.lastAddr = addr
			return addr, nil
		}
	}
}

func (s *Supervisor) spawnService(ctx context.Context, workDir, nodeEnvDir string, argv, env []string, extraUnixSock string, output *outputTail) (*child, string, error) {
	addr, err := s.allocAddr()
	if err != nil {
		return nil, "", err
	}
	host, port, _ := net.SplitHostPort(addr)
	fullEnv := setEnvMap(env, map[string]string{"HOST": host, "PORT": port, "PWD": workDir, "TMPDIR": s.dir("tmp"), "HOME": s.dir("home")}, nil)

	var startBuf outputTail
	outCap := newDetachWriter(&startBuf, os.Stdout)
	errCap := newDetachWriter(&startBuf, os.Stderr)
	proc, err := startProc(s.ctx, workDir, resolveArgv(workDir, nodeEnvDir, argv), fullEnv, outCap, errCap, s.cfg.StopGrace, false)
	if err != nil {
		return nil, "", err
	}
	readyErr := waitReady(ctx, "tcp", addr, proc.Done())
	if readyErr == nil && extraUnixSock != "" {
		readyErr = waitReady(ctx, "unix", extraUnixSock, proc.Done())
	}
	outCap.cap.Store(nil)
	errCap.cap.Store(nil)
	if readyErr != nil {
		proc.Stop()
		if ctx.Err() == nil { // A canceled start is not what failed the sync.
			_, _ = io.WriteString(output, startBuf.String())
		}
		return nil, "", fmt.Errorf("exited before ready: %w", readyErr)
	}
	return proc, addr, nil
}

func (s *Supervisor) startApp(ctx context.Context, genDir, nodeEnvDir string, argv, genEnv []string, output *outputTail) (*Service, error) {
	// Never expose HOLON_PAGE_SOCKET or HOLON_PAGE_DEV_URL to untrusted user App processes.
	appEnv := setEnvMap(genEnv, nil, []string{pageSocketEnv, pageBaseEnv, "HOLON_PAGE_DEV_URL"})
	proc, addr, err := s.spawnService(ctx, genDir, nodeEnvDir, slices.Concat(argv, s.cfg.AppArgs), appEnv, "", output)
	if err != nil {
		return nil, fmt.Errorf("application: %w", err)
	}
	target := &url.URL{Scheme: "http", Host: addr}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.Host = p.In.Host
			p.Out.Header["X-Forwarded-Host"] = p.In.Header["X-Forwarded-Host"]
			p.Out.Header["X-Forwarded-Proto"] = p.In.Header["X-Forwarded-Proto"]
		},
		Transport:     s.httpTransport,
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "Application unavailable", http.StatusBadGateway)
		},
	}
	svc := &Service{Name: "application", Addr: addr, Proc: proc, Handler: proxy}
	svc.restart = func(ctx context.Context) (*Service, error) {
		return s.startApp(ctx, genDir, nodeEnvDir, argv, genEnv, output)
	}
	svc.alive.Store(true)
	return svc, nil
}

func (s *Supervisor) startServiceWatcher(svc *Service) {
	svc.exited = make(chan struct{})
	s.bgWG.Go(func() {
		defer close(svc.exited)
		err := <-svc.Proc.Done()
		svc.alive.Store(false)
		s.updateSnapshot(func(next *RouterSnapshot) bool {
			changed := false
			if next.App == svc {
				next.App, s.actorBusy, changed = nil, true, true
			}
			if next.Page == svc {
				next.Page, changed = nil, true
			}
			if changed && s.ctx.Err() == nil {
				_, _ = fmt.Fprintf(os.Stderr, "%s exited: %v\n", svc.Name, cmp.Or(err, errors.New("exit status 0")))
			}
			return changed
		})
	})
}

func (s *Supervisor) baseEnv() []string {
	npmCache, pnpmStore := s.dir("cache", "npm"), s.dir("cache", "pnpm")
	goMod, goBuild := goCacheDirs(s.root)
	overrides := map[string]string{
		"TMPDIR": s.dir("tmp"), "HOME": s.dir("home"),
		"UV_CACHE_DIR": s.dir("cache", "uv"), "GOMODCACHE": goMod, "GOCACHE": goBuild,
		"NPM_CONFIG_CACHE": npmCache, "npm_config_cache": npmCache,
		"PNPM_STORE_DIR": pnpmStore, "npm_config_store_dir": pnpmStore,
	}
	return setEnvMap(os.Environ(), overrides, nil)
}

func stepFailure(digest string, err error, output string) syncOutcome {
	code := http.StatusUnprocessableEntity
	if errors.Is(err, syscall.ENOSPC) {
		code = http.StatusInsufficientStorage
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		code = http.StatusServiceUnavailable
	}
	return syncOutcome{status: code, reply: runtimecontract.SyncReply{Digest: digest, Error: err.Error(), Output: output}}
}

func waitReady(ctx context.Context, network, addr string, done <-chan error) error {
	for {
		if conn, err := new(net.Dialer).DialContext(ctx, network, addr); err == nil {
			_ = conn.Close()
			return nil
		}
		select {
		case err := <-done:
			return cmp.Or(err, errors.New("exited before ready"))
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func resolveArgv(genDir, nodeEnvDir string, argv []string) []string {
	if len(argv) == 0 || !strings.ContainsRune(argv[0], '/') || filepath.IsAbs(argv[0]) {
		return argv
	}
	out := slices.Clone(argv)
	if fileExistsIn(genDir, argv[0]) || nodeEnvDir == "" || !strings.HasPrefix(argv[0], "node_modules/") {
		out[0] = filepath.Join(genDir, filepath.FromSlash(argv[0]))
	} else {
		out[0] = filepath.Join(nodeEnvDir, filepath.FromSlash(argv[0]))
	}
	return out
}

func removeTree(path string) error {
	if path == "" {
		return nil
	}
	if err := os.RemoveAll(path); err == nil || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	_ = filepath.WalkDir(path, func(p string, d os.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(p, 0o700)
		}
		return nil
	})
	return os.RemoveAll(path)
}

func setEnvMap(base []string, overrides map[string]string, unset []string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		_, rep := overrides[k]
		if ok && (slices.Contains(unset, k) || rep) {
			continue
		}
		out = append(out, kv)
	}
	for _, k := range slices.Sorted(maps.Keys(overrides)) {
		out = append(out, k+"="+overrides[k])
	}
	return out
}

func prependPath(envVars []string, dir string) []string {
	for i, kv := range envVars {
		if val, ok := strings.CutPrefix(kv, "PATH="); ok {
			out := slices.Clone(envVars)
			out[i] = "PATH=" + strings.TrimSuffix(dir+string(os.PathListSeparator)+val, string(os.PathListSeparator))
			return out
		}
	}
	return append(slices.Clone(envVars), "PATH="+dir)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	data, _ := json.Marshal(v)
	w.Header().Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	w.WriteHeader(code)
	_, _ = w.Write(data)
}

type outputTail struct {
	mu  sync.Mutex
	buf []byte
}

func (t *outputTail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if extra := len(t.buf) - outputTailBytes; extra > 0 {
		t.buf = t.buf[extra:]
		if nl := bytes.IndexByte(t.buf, '\n'); nl >= 0 && nl < len(t.buf)-1 {
			t.buf = t.buf[nl+1:]
		}
	}
	return len(p), nil
}

func (t *outputTail) String() string { t.mu.Lock(); defer t.mu.Unlock(); return string(t.buf) }

type detachWriter struct {
	cap  atomic.Pointer[outputTail]
	pass io.Writer
}

func newDetachWriter(cap *outputTail, pass io.Writer) *detachWriter {
	w := &detachWriter{pass: pass}
	w.cap.Store(cap)
	return w
}

func (w *detachWriter) Write(p []byte) (int, error) {
	if c := w.cap.Load(); c != nil {
		_, _ = c.Write(p)
	}
	return w.pass.Write(p)
}
