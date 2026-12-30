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
	restartLimit        = 5
)

type Config struct {
	RootDir, ListenAddr, CheckpointFile string
	HTTPTransport                       http.RoundTripper
	StepGrace, StopGrace                time.Duration
	// RestartDelay is the wait before the second restart in a row. Each further one doubles it.
	// RestartReset is how long a restarted app must run before the next exit counts as the first.
	RestartDelay, RestartReset time.Duration
}

type Service struct {
	Name, Addr, Mount, WorkDir, Socket string
	PageClient                         *http.Client
	Proc                               *child
	Handler                            http.Handler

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
	done      chan syncOutcome
}

type syncOutcome struct {
	status int
	reply  runtimecontract.SyncReply
}

type actorState struct {
	genCounter                       uint64
	meta                             treeMeta
	pageMeta                         *treeMeta
	pageEnvDir                       string
	nonPageDigest, mount             string
	pyEnvDir, nodeEnvDir, nodeDepKey string
	nodeNeedsLocal                   bool
	pageFlag, servesPage             bool
	app, page                        *Service
	genDir                           string
	zygote                           *pyZygote
}

type Supervisor struct {
	cfg           Config
	root          string
	httpTransport http.RoundTripper
	httpClient    *http.Client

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
		RootDir:        cmp.Or(strings.TrimSpace(os.Getenv(runtimecontract.RootDirEnv)), defaultRootDir),
		ListenAddr:     ":" + cmp.Or(os.Getenv("PORT"), "3000"),
		CheckpointFile: strings.TrimSpace(os.Getenv(runtimecontract.CheckpointFileEnv)),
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
		cfg: cfg, root: root, httpTransport: transport, httpClient: &http.Client{Transport: transport},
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
		s.stopZygote()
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
	ctx, done := s.untilSync(restartTimeout)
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

// untilSync returns a context that ends after timeout, or as soon as a sync is pending.
func (s *Supervisor) untilSync(timeout time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithTimeout(s.ctx, timeout)
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	if s.pendingSyncs > 0 {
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
	ctx, done := s.untilSync(delay + restoreTimeout)
	defer done()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
	}
	s.setBusy(true, false)
	rec, err := readCheckpointRecord(s.cfg.CheckpointFile)
	if err != nil {
		return err
	}
	stagedDir := s.dir("gen", fmt.Sprintf("restore-%d", s.stageSeq.Add(1)))
	meta, page, mount, found, err := fetchCheckpoint(ctx, s.httpClient, rec, stagedDir)
	if err != nil || !found {
		_ = removeTree(stagedDir)
		return cmp.Or(ctx.Err(), err)
	}
	// Never re-run pre-deploy hooks on pod restart.
	if out := s.applySync(ctx, stagedDir, meta, syncFlags{page: page, mount: mount}); out.status != http.StatusOK {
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
	defer s.updateSnapshot(func(*RouterSnapshot) bool { s.pendingSyncs--; return false })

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
		ctx: r.Context(), stagedDir: stagedDir, meta: meta, done: make(chan syncOutcome, 1),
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
		(!s.actor.servesPage || s.actor.page.Alive()) {
		return syncOutcome{status: http.StatusOK, reply: runtimecontract.SyncReply{Digest: meta.Digest}}
	}

	rec, err := recipe.Read(userFS{FS: os.DirFS(stagedDir), generated: meta.Generated}, recipe.Development)
	if err != nil {
		return stepFailure(meta.Digest, err, "")
	}
	var pyInstall, nodeInstall []string
	for _, cmd := range rec.Install {
		if len(cmd) > 0 && cmd[0] == "uv" {
			pyInstall = cmd
		} else if len(cmd) > 0 {
			nodeInstall = cmd
		}
	}
	var pyKey, nodeKey string
	if len(pyInstall) > 0 {
		pyKey = pythonDepKey(meta)
	}
	if len(nodeInstall) > 0 {
		nodeKey = nodeDepKey(meta, rec.NodeManager)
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
		s.actor.nodeDepKey == nodeKey && s.actor.nonPageDigest == npDigest {
		nextPage, spawned, err := s.reconcilePage(stepCtx, stagedDir, s.actor.nodeEnvDir, meta, rec, flags.mount, s.actor.nodeNeedsLocal, baseEnv, &output)
		if err != nil {
			return stepFailure(meta.Digest, err, output.String())
		}
		if err := syncDistMCP(s.actor.nodeEnvDir, s.actor.genDir); err != nil {
			spawned.drainAndStop(s.ctx.Done(), 0)
			return stepFailure(meta.Digest, fmt.Errorf("sync dist/mcp: %w", err), output.String())
		}
		prevMeta := s.actor.meta
		if _, _, err := syncPageDir(stagedDir, s.actor.genDir, &prevMeta, meta, pagePreserve); err != nil {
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

	var pyTargetDir, nodeTargetDir string
	if len(pyInstall) > 0 {
		pyTargetDir = filepath.Join(s.dir("envs"), "py-"+pyKey)
	}
	if len(nodeInstall) > 0 {
		nodeTargetDir = filepath.Join(s.dir("envs"), "node-"+nodeKey)
	}
	s.retainEnvs(pyTargetDir, nodeTargetDir)
	defer func() { s.releaseAndPruneEnvs(pyTargetDir, nodeTargetDir) }()

	var pyEnvDir string
	var nEnv nodeEnv
	if len(pyInstall) > 0 {
		if pyEnvDir, err = ensurePython(stepCtx, s.dir("envs"), pyKey, stagedDir, meta, pyInstall, baseEnv, &output, s.cfg.StepGrace); err != nil {
			return stepFailure(meta.Digest, fmt.Errorf("python install: %w", err), output.String())
		}
	}
	if len(nodeInstall) > 0 {
		if nEnv, err = ensureNode(stepCtx, s.dir("envs"), nodeKey, stagedDir, meta, nodeInstall, baseEnv, &output, s.cfg.StepGrace); err != nil {
			return stepFailure(meta.Digest, fmt.Errorf("node install: %w", err), output.String())
		}
	}

	s.actor.genCounter++
	seq := strconv.FormatUint(s.actor.genCounter, 10)
	genDir := s.dir("gen", seq)
	if nEnv.dir != "" {
		genDir = filepath.Join(nEnv.dir, ".gen", seq)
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
	if nEnv.dir != "" {
		if nEnv.needsLocalInstall {
			if err := installNodeOffline(stepCtx, genDir, rec.NodeManager, rec.NodeLocked, baseEnv, &output, s.cfg.StepGrace); err != nil {
				return stepFailure(meta.Digest, fmt.Errorf("offline node workspace install: %w", err), output.String())
			}
			genEnv = prependPath(genEnv, filepath.Join(genDir, "node_modules", ".bin"))
		} else {
			genEnv = prependPath(genEnv, filepath.Join(nEnv.dir, "node_modules", ".bin"))
		}
	}

	servesPage := wantsPage && nEnv.dir != "" && fileExistsIn(nEnv.dir, rec.Serve[0])
	origPageMeta, origPageEnvDir := s.actor.pageMeta, s.actor.pageEnvDir
	var nextPage, spawnedPage, newApp *Service
	pageMutated := false
	defer func() {
		if keepGenDir {
			return
		}
		spawnedPage.drainAndStop(s.ctx.Done(), 0)
		newApp.drainAndStop(s.ctx.Done(), 0)
		if s.actor.zygote != nil && s.actor.zygote.pyEnv != s.actor.pyEnvDir {
			s.stopZygote()
		}
		if !pageMutated {
			return
		}
		if s.actor.nodeEnvDir != nEnv.dir {
			s.actor.pageMeta, s.actor.pageEnvDir = origPageMeta, origPageEnvDir
			return
		}
		if s.actor.app != nil && s.actor.servesPage && s.actor.genDir != "" {
			prev := s.actor.pageMeta
			if s.actor.pageEnvDir != nEnv.dir {
				prev = nil
			}
			s.actor.pageMeta = nil
			if changed, removed, rbErr := syncPageDir(s.actor.genDir, nEnv.dir, prev, s.actor.meta, pagePreserve); rbErr == nil {
				m := s.actor.meta
				s.actor.pageMeta, s.actor.pageEnvDir = &m, nEnv.dir
				if s.actor.page.Alive() {
					_ = tellPage(s.ctx, s.actor.page.PageClient, changed, removed)
				}
			}
		}
	}()
	runHook := flags.hook && len(rec.Hook) > 0
	if servesPage && len(rec.Compile) == 0 && !runHook {
		pageMutated = true
		if nextPage, spawnedPage, newApp, err = s.startAppAndPage(stepCtx, genDir, pyEnvDir, nEnv, meta, rec, flags.mount, baseEnv, genEnv, &output); err != nil {
			return stepFailure(meta.Digest, err, output.String())
		}
	} else {
		if servesPage {
			pageMutated = true
			if nextPage, spawnedPage, err = s.reconcilePage(stepCtx, genDir, nEnv.dir, meta, rec, flags.mount, nEnv.needsLocalInstall, baseEnv, &output); err != nil {
				return stepFailure(meta.Digest, err, output.String())
			}
			if err := syncDistMCP(nEnv.dir, genDir); err != nil {
				return stepFailure(meta.Digest, fmt.Errorf("sync dist/mcp: %w", err), output.String())
			}
		}

		runSteps := func(label string, cmds ...[]string) error {
			for _, cmd := range cmds {
				if err := runStep(stepCtx, genDir, resolveArgv(genDir, nEnv.dir, cmd), genEnv, &output, s.cfg.StepGrace); err != nil {
					return fmt.Errorf("%s: %w", label, err)
				}
			}
			return nil
		}
		if !servesPage && flags.page {
			if err := runSteps("page build", rec.Build...); err != nil {
				return stepFailure(meta.Digest, err, output.String())
			}
		}
		if err := runSteps("compile", rec.Compile...); err != nil {
			return stepFailure(meta.Digest, err, output.String())
		}
		if runHook {
			oldApp, oldGen := s.actor.app, s.actor.genDir
			s.actor.app, s.actor.genDir = nil, ""
			s.updateSnapshot(func(next *RouterSnapshot) bool { prev := next.App != nil; next.App = nil; return prev })
			oldApp.drainAndStop(s.ctx.Done(), s.cfg.StopGrace)
			_ = removeTree(oldGen)
			if err := runSteps("pre-deploy hook", rec.Hook); err != nil {
				return stepFailure(meta.Digest, err, output.String())
			}
		}

		newApp, err = s.startApp(stepCtx, genDir, pyEnvDir, nEnv.dir, rec.Start, genEnv, &output)
		if err != nil {
			return stepFailure(meta.Digest, err, output.String())
		}
	}

	keepGenDir = true
	pyTargetDir, nodeTargetDir = "", ""
	oldApp, oldPage, oldGenDir := s.actor.app, s.actor.page, s.actor.genDir
	oldPyEnv, oldNodeEnv := s.actor.pyEnvDir, s.actor.nodeEnvDir
	cleanOldPageFiles := s.actor.pageMeta != nil && !servesPage && s.actor.pageEnvDir == nEnv.dir && nEnv.dir != ""

	s.actor.meta, s.actor.nonPageDigest = meta, npDigest
	s.actor.pageFlag, s.actor.servesPage, s.actor.mount = flags.page, servesPage, flags.mount
	s.actor.pyEnvDir, s.actor.nodeEnvDir, s.actor.nodeDepKey = pyEnvDir, nEnv.dir, nodeKey
	s.actor.nodeNeedsLocal = nEnv.needsLocalInstall
	if !servesPage {
		s.actor.pageMeta, s.actor.pageEnvDir = nil, ""
	}
	s.actor.app, s.actor.page, s.actor.genDir = newApp, nextPage, genDir

	s.updateSnapshot(func(next *RouterSnapshot) bool { next.App, next.Page = newApp, nextPage; return true })
	s.startServiceWatcher(newApp)
	if spawnedPage != nil {
		s.startServiceWatcher(spawnedPage)
	}
	if oldPage == nextPage {
		oldPage = nil
	}
	if cleanOldPageFiles {
		cleanNonPreserved(nEnv.dir, pagePreserve)
	}
	s.retireAsync(oldApp, oldPage, oldGenDir, oldPyEnv, oldNodeEnv)
	return syncOutcome{status: http.StatusOK, reply: runtimecontract.SyncReply{Digest: meta.Digest, Output: output.String()}}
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
	changed, removed, err := syncPageDir(srcDir, pageDir, prev, meta, pagePreserve)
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

func (s *Supervisor) startAppAndPage(ctx context.Context, genDir, pyEnvDir string, nEnv nodeEnv, meta treeMeta, rec recipe.Recipe, mount string, baseEnv, genEnv []string, output *outputTail) (nextPage, spawnedPage, newApp *Service, err error) {
	startCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		pageOut, appOut outputTail
		firstOut        *outputTail
		errOnce         sync.Once
		wg              sync.WaitGroup
	)
	fail := func(e error, out *outputTail) {
		if e != nil {
			errOnce.Do(func() { err, firstOut = e, out })
			cancel()
		}
	}
	watch := func(svc *Service, sibling <-chan struct{}, label string, out *outputTail) {
		if svc == nil {
			return
		}
		report := func(e error) { fail(fmt.Errorf("%s: exited before sibling ready: %w", label, cmp.Or(e, errors.New("exited"))), out) }
		select {
		case e := <-svc.Proc.Done():
			report(e)
		case <-sibling:
			select {
			case e := <-svc.Proc.Done():
				report(e)
			default:
			}
		}
	}
	pageDone, appDone := make(chan struct{}), make(chan struct{})
	wg.Go(func() {
		var pErr error
		nextPage, spawnedPage, pErr = s.reconcilePage(startCtx, genDir, nEnv.dir, meta, rec, mount, nEnv.needsLocalInstall, baseEnv, &pageOut)
		fail(pErr, &pageOut)
		close(pageDone)
		watch(spawnedPage, appDone, "page server", &pageOut)
	})
	wg.Go(func() {
		var aErr error
		newApp, aErr = s.startApp(startCtx, genDir, pyEnvDir, nEnv.dir, rec.Start, genEnv, &appOut)
		fail(aErr, &appOut)
		close(appDone)
		watch(newApp, pageDone, "application", &appOut)
	})
	wg.Wait()
	if err != nil {
		_, _ = io.WriteString(output, firstOut.String())
		return nextPage, spawnedPage, newApp, err
	}
	if err = ctx.Err(); err != nil {
		return nextPage, spawnedPage, newApp, err
	}
	_, _ = io.WriteString(output, pageOut.String()+appOut.String())
	if err = syncDistMCP(nEnv.dir, genDir); err != nil {
		return nextPage, spawnedPage, newApp, fmt.Errorf("sync dist/mcp: %w", err)
	}
	return nextPage, spawnedPage, newApp, nil
}

func (s *Supervisor) allocAddr() (string, error) {
	s.addrMu.Lock()
	defer s.addrMu.Unlock()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	addr := ln.Addr().String()
	if addr == s.lastAddr {
		ln2, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return "", err
		}
		defer ln2.Close()
		addr = ln2.Addr().String()
	}
	s.lastAddr = addr
	return addr, nil
}

func finishStart(ctx context.Context, proc *child, addr, extraUnixSock string, outCap, errCap *detachWriter, startBuf, output *outputTail) (*child, string, error) {
	readyErr := waitReady(ctx, "tcp", addr, proc.Done())
	if readyErr == nil && extraUnixSock != "" {
		readyErr = waitReady(ctx, "unix", extraUnixSock, proc.Done())
	}
	outCap.cap.Store(nil)
	errCap.cap.Store(nil)
	if readyErr != nil {
		proc.Stop()
		_, _ = io.WriteString(output, startBuf.String())
		return nil, "", fmt.Errorf("exited before ready: %w", readyErr)
	}
	return proc, addr, nil
}

func (s *Supervisor) spawnService(ctx context.Context, workDir, nodeEnvDir string, argv, env []string, extraUnixSock string, output *outputTail) (*child, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	addr, err := s.allocAddr()
	if err != nil {
		return nil, "", err
	}
	host, port, _ := net.SplitHostPort(addr)
	fullEnv := setEnvMap(env, map[string]string{"HOST": host, "PORT": port, "PWD": workDir, "TMPDIR": s.dir("tmp"), "HOME": s.dir("home")}, nil)

	var startBuf outputTail
	outCap := newDetachWriter(&startBuf, os.Stdout)
	errCap := newDetachWriter(&startBuf, os.Stderr)
	proc, err := startChild(s.ctx, workDir, resolveArgv(workDir, nodeEnvDir, argv), fullEnv, outCap, errCap, s.cfg.StopGrace)
	if err != nil {
		return nil, "", err
	}
	return finishStart(ctx, proc, addr, extraUnixSock, outCap, errCap, &startBuf, output)
}

func (s *Supervisor) startApp(ctx context.Context, genDir, pyEnvDir, nodeEnvDir string, argv, genEnv []string, output *outputTail) (*Service, error) {
	// Never expose HOLON_PAGE_SOCKET or HOLON_PAGE_DEV_URL to untrusted user App processes.
	appEnv := setEnvMap(genEnv, nil, []string{pageSocketEnv, pageBaseEnv, "HOLON_PAGE_DEV_URL"})
	proc, addr, err := s.spawnApp(ctx, genDir, pyEnvDir, nodeEnvDir, argv, appEnv, output)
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
	svc := &Service{Name: "application", Addr: addr, WorkDir: genDir, Proc: proc, Handler: proxy}
	svc.restart = func(ctx context.Context) (*Service, error) {
		return s.startApp(ctx, genDir, pyEnvDir, nodeEnvDir, argv, genEnv, output)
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
	overrides := map[string]string{
		"TMPDIR": s.dir("tmp"), "HOME": s.dir("home"),
		"UV_CACHE_DIR": s.dir("cache", "uv"), "GOCACHE": s.dir("cache", "go-build"),
		"NPM_CONFIG_CACHE": npmCache, "npm_config_cache": npmCache,
		"PNPM_STORE_DIR": pnpmStore, "npm_config_store_dir": pnpmStore,
	}
	if os.Getenv("GOMODCACHE") == "" {
		overrides["GOMODCACHE"] = s.dir("cache", "go")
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
