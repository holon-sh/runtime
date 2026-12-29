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
	"github.com/holon-sh/runtime/pkg/cas"
	"github.com/holon-sh/runtime/pkg/env"
	"github.com/holon-sh/runtime/pkg/reaper"
)

const (
	legacyReloadDirEnv = "HOLON_RELOAD_DIR"
	defaultRootDir     = "/app"
	defaultStepGrace   = 5 * time.Second
	defaultStopGrace   = 5 * time.Second
	outputTailBytes    = 16 << 10
	restoreTimeout     = 10 * time.Minute
)

// Config configures a Supervisor instance.
type Config struct {
	RootDir        string
	ListenAddr     string
	CheckpointFile string
	ReaperExe      string
	HTTPTransport  http.RoundTripper
	StepGrace      time.Duration
	StopGrace      time.Duration
}

// Service represents a running child process (App or Page) that serves HTTP traffic.
type Service struct {
	Name    string
	Addr    string
	Mount   string
	GenDir  string
	Proc    *reaper.ManagedProcess
	Handler http.Handler

	alive atomic.Bool

	mu       sync.Mutex
	inflight int
	retired  bool
	drained  chan struct{}
}

// Alive reports whether the child process has not yet exited.
func (svc *Service) Alive() bool {
	return svc != nil && svc.alive.Load()
}

func (svc *Service) acquire() bool {
	if svc == nil {
		return false
	}
	svc.mu.Lock()
	defer svc.mu.Unlock()
	if svc.retired || !svc.alive.Load() {
		return false
	}
	svc.inflight++
	return true
}

func (svc *Service) release() {
	svc.mu.Lock()
	svc.inflight--
	if svc.retired && svc.inflight == 0 && svc.drained != nil {
		close(svc.drained)
		svc.drained = nil
	}
	svc.mu.Unlock()
}

func (svc *Service) drainAndStop(stopCh <-chan struct{}, maxWait time.Duration) {
	if svc == nil {
		return
	}
	svc.mu.Lock()
	svc.retired = true
	var ch chan struct{}
	if svc.inflight > 0 {
		ch = make(chan struct{})
		svc.drained = ch
	}
	svc.mu.Unlock()

	if ch != nil && maxWait > 0 {
		timer := time.NewTimer(maxWait)
		select {
		case <-ch:
			timer.Stop()
		case <-stopCh:
			timer.Stop()
		case <-timer.C:
		}
	}
	_ = svc.Proc.Stop()
}

// RouterSnapshot is the immutable routing state atomically published to ServeHTTP readers.
type RouterSnapshot struct {
	Seq        uint64
	TreeDigest string
	PageFlag   bool
	Mount      string
	GenDir     string
	App        *Service
	Page       *Service
	Busy       bool
	Changed    chan struct{}
}

type actorState struct {
	seq           uint64
	genCounter    uint64
	tree          runtimecontract.TreeManifest
	treeDigest    string
	pageFlag      bool
	servesPage    bool
	mount         string
	nodeDepKey    string
	nodeMembers   []string
	pageDirSynced bool
	app           *Service
	page          *Service
	genDir        string
}

type syncRequest struct {
	ctx    context.Context
	header runtimecontract.SyncHeader
	plan   recipe.Plan
	record runtimecontract.CheckpointRecord
	token  string
	done   chan syncOutcome
}

type syncOutcome struct {
	status         int
	reply          runtimecontract.SyncReply
	checkpointWait func(context.Context) error
}

// Supervisor owns the pod workspace, dependency environments, App and Page
// lifecycles, HTTP routing, and asynchronous OCI checkpointing.
type Supervisor struct {
	cfg           Config
	root          string
	genRoot       string
	pageDir       string
	cacheDir      string
	runDir        string
	tmpDir        string
	homeDir       string
	pageSocket    string
	httpTransport http.RoundTripper
	httpClient    *http.Client

	cas          *cas.Store
	envMgr       *env.Manager
	pageCtrl     *PageController
	checkpointer *Checkpointer
	tokenCache   *tokenAuthCache

	ctx    context.Context
	cancel context.CancelFunc
	stopCh chan struct{}

	snapMu       sync.Mutex
	snapshot     atomic.Pointer[RouterSnapshot]
	pendingSyncs int
	actorBusy    bool

	restoreMu     sync.Mutex
	restoreCancel context.CancelFunc

	requests chan *syncRequest
	actor    actorState

	lifecycleMu    sync.Mutex
	started        bool
	closed         bool
	actorDone      chan struct{}
	checkpointDone chan struct{}
	bgWG           sync.WaitGroup
}

// Run starts a Supervisor configured from environment variables and serves HTTP
// on PORT (default 3000) until ctx is canceled.
func Run(ctx context.Context) error {
	root := resolveRootDir()
	if !filepath.IsAbs(root) {
		return fmt.Errorf("%s must be an absolute path (got %q)", runtimecontract.RootDirEnv, root)
	}
	cfg := Config{
		RootDir:        root,
		ListenAddr:     ":" + cmp.Or(os.Getenv("PORT"), "3000"),
		CheckpointFile: strings.TrimSpace(os.Getenv(runtimecontract.CheckpointFileEnv)),
	}
	sup, err := NewSupervisor(cfg)
	if err != nil {
		return err
	}
	if err := sup.Start(ctx); err != nil {
		_ = sup.Close()
		return err
	}
	defer func() { _ = sup.Close() }()

	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", sup.cfg.ListenAddr)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           sup,
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	served := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		served <- err
	}()

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
		<-served
		return ctx.Err()
	}
}

func resolveRootDir() string {
	return cmp.Or(
		strings.TrimSpace(os.Getenv(runtimecontract.RootDirEnv)),
		strings.TrimSpace(os.Getenv(legacyReloadDirEnv)),
		defaultRootDir,
	)
}

// NewSupervisor initializes the workspace directories, sweeps stale generations
// and staging trees, and returns a ready-to-start Supervisor.
func NewSupervisor(cfg Config) (*Supervisor, error) {
	root := strings.TrimSpace(cfg.RootDir)
	if root == "" {
		root = resolveRootDir()
	}
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("host: root dir must be absolute (got %q)", root)
	}
	root = filepath.Clean(root)
	cfg.RootDir = root
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":" + cmp.Or(os.Getenv("PORT"), "3000")
	}
	if cfg.StepGrace <= 0 {
		cfg.StepGrace = defaultStepGrace
	}
	if cfg.StopGrace <= 0 {
		cfg.StopGrace = defaultStopGrace
	}

	transport := cfg.HTTPTransport
	if transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		transport = t
	}

	subdirs := []string{"cas", "envs", "gen", "page", "cache", "run", "tmp", "home"}
	for _, sub := range subdirs {
		if err := os.MkdirAll(filepath.Join(root, sub), 0o755); err != nil {
			return nil, fmt.Errorf("host: mkdir %s: %w", sub, err)
		}
	}

	genRoot := filepath.Join(root, "gen")
	envsDir := filepath.Join(root, "envs")
	runDir := filepath.Join(root, "run")
	pageSocket := filepath.Join(runDir, "page.sock")

	if err := sweepStartupState(genRoot, envsDir, pageSocket); err != nil {
		return nil, err
	}

	casStore, err := cas.NewStore(filepath.Join(root, "cas"))
	if err != nil {
		return nil, err
	}
	envMgr := env.NewManager(envsDir, cfg.ReaperExe, casStore)

	ctx, cancel := context.WithCancel(context.Background())
	stopCh := make(chan struct{})
	httpClient := &http.Client{Transport: transport}

	s := &Supervisor{
		cfg:           cfg,
		root:          root,
		genRoot:       genRoot,
		pageDir:       filepath.Join(root, "page"),
		cacheDir:      filepath.Join(root, "cache"),
		runDir:        runDir,
		tmpDir:        filepath.Join(root, "tmp"),
		homeDir:       filepath.Join(root, "home"),
		pageSocket:    pageSocket,
		httpTransport: transport,
		httpClient:    httpClient,
		cas:           casStore,
		envMgr:        envMgr,
		pageCtrl:      newPageController(ctx, pageSocket),
		tokenCache:    newTokenAuthCache(),
		ctx:           ctx,
		cancel:        cancel,
		stopCh:        stopCh,
		requests:      make(chan *syncRequest),
	}
	s.checkpointer = newCheckpointer(ctx, stopCh, casStore, s.tmpDir, httpClient)

	initialBusy := cfg.CheckpointFile != ""
	s.actorBusy = initialBusy
	s.snapshot.Store(&RouterSnapshot{
		Busy:    initialBusy,
		Changed: make(chan struct{}),
	})
	return s, nil
}

func sweepStartupState(genRoot, envsDir, pageSocket string) error {
	if entries, err := os.ReadDir(genRoot); err == nil {
		for _, e := range entries {
			if err := removeTree(filepath.Join(genRoot, e.Name())); err != nil {
				return fmt.Errorf("host: sweep gen/%s: %w", e.Name(), err)
			}
		}
	}
	if entries, err := os.ReadDir(envsDir); err == nil {
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".stage-") {
				if err := removeTree(filepath.Join(envsDir, e.Name())); err != nil {
					return fmt.Errorf("host: sweep envs/%s: %w", e.Name(), err)
				}
			}
		}
	}
	if err := os.Remove(pageSocket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("host: remove stale page socket: %w", err)
	}
	return nil
}

// Start launches the single actor loop and asynchronous checkpointer worker.
func (s *Supervisor) Start(ctx context.Context) error {
	s.lifecycleMu.Lock()
	if s.closed {
		s.lifecycleMu.Unlock()
		return errors.New("host: supervisor is closed")
	}
	if s.started {
		s.lifecycleMu.Unlock()
		return nil
	}
	s.started = true
	s.actorDone = make(chan struct{})
	s.checkpointDone = make(chan struct{})
	s.lifecycleMu.Unlock()

	if ctx != nil && ctx.Done() != nil {
		s.bgWG.Add(1)
		go func() {
			defer s.bgWG.Done()
			select {
			case <-ctx.Done():
				s.cancel()
			case <-s.stopCh:
			}
		}()
	}

	go func() {
		defer close(s.checkpointDone)
		s.checkpointer.run()
	}()
	go func() {
		defer close(s.actorDone)
		s.runActor()
	}()
	return nil
}

// Close shuts down the actor, checkpointer, and all child process trees cleanly.
func (s *Supervisor) Close() error {
	s.lifecycleMu.Lock()
	if s.closed {
		actorDone := s.actorDone
		checkpointDone := s.checkpointDone
		s.lifecycleMu.Unlock()
		if actorDone != nil {
			<-actorDone
		}
		if checkpointDone != nil {
			<-checkpointDone
		}
		s.bgWG.Wait()
		return nil
	}
	s.closed = true
	started := s.started
	actorDone := s.actorDone
	checkpointDone := s.checkpointDone
	close(s.stopCh)
	s.cancel()
	s.lifecycleMu.Unlock()

	s.preemptRestore()
	s.updateSnapshot(func(next *RouterSnapshot) bool {
		next.App = nil
		next.Page = nil
		s.actorBusy = false
		return true
	})

	if started {
		<-actorDone
		<-checkpointDone
	}

	if s.actor.app != nil {
		s.actor.app.drainAndStop(s.stopCh, 0)
		s.actor.app = nil
	}
	if s.actor.page != nil {
		s.actor.page.drainAndStop(s.stopCh, 0)
		s.actor.page = nil
	}

	s.bgWG.Wait()
	_ = os.Remove(s.pageSocket)
	return nil
}

func (s *Supervisor) updateSnapshot(mutate func(next *RouterSnapshot) bool) {
	s.snapMu.Lock()
	cur := s.snapshot.Load()
	next := *cur
	changed := mutate(&next)
	wantBusy := s.pendingSyncs > 0 || s.actorBusy
	if next.Busy != wantBusy {
		next.Busy = wantBusy
		changed = true
	}
	if changed {
		next.Changed = make(chan struct{})
		s.snapshot.Store(&next)
		close(cur.Changed)
	}
	s.snapMu.Unlock()
}

func (s *Supervisor) beginPendingSync() {
	s.preemptRestore()
	s.updateSnapshot(func(*RouterSnapshot) bool {
		s.pendingSyncs++
		return false
	})
}

func (s *Supervisor) endPendingSync() {
	s.updateSnapshot(func(*RouterSnapshot) bool {
		s.pendingSyncs--
		return false
	})
}

func (s *Supervisor) setActorBusy(busy bool) {
	s.updateSnapshot(func(*RouterSnapshot) bool {
		s.actorBusy = busy
		return false
	})
}

const pageDrainWait = 50 * time.Millisecond

func (s *Supervisor) stopActivePage() {
	oldP := s.actor.page
	if oldP == nil {
		return
	}
	s.actor.page = nil
	s.updateSnapshot(func(next *RouterSnapshot) bool {
		if next.Page == oldP {
			next.Page = nil
			return true
		}
		return false
	})
	oldP.drainAndStop(s.stopCh, pageDrainWait)
}

func (s *Supervisor) enqueueCheckpoint(header runtimecontract.SyncHeader, record runtimecontract.CheckpointRecord, token string, isRestore, allowReuse bool) func(context.Context) error {
	if isRestore || record.Location() == nil || token == "" {
		return nil
	}
	task := checkpointTask{
		Tree:       header.Tree,
		TreeDigest: header.TreeDigest,
		Page:       header.Page,
		Mount:      header.Mount,
		Record:     record,
		Token:      token,
	}
	if allowReuse {
		return s.checkpointer.EnqueueOrWait(task)
	}
	return s.checkpointer.Enqueue(task)
}

func (s *Supervisor) setRestoreCancel(cancel context.CancelFunc) {
	s.restoreMu.Lock()
	s.restoreCancel = cancel
	s.restoreMu.Unlock()
}

func (s *Supervisor) preemptRestore() {
	s.restoreMu.Lock()
	cancel := s.restoreCancel
	s.restoreMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Supervisor) runActor() {
	if s.cfg.CheckpointFile != "" {
		s.runBootRestore()
	}
	s.setActorBusy(false)

	for {
		select {
		case req := <-s.requests:
			s.setActorBusy(true)
			out := s.applySync(req.ctx, req.header, req.plan, req.record, req.token, false)
			s.setActorBusy(false)
			req.done <- out
		case <-s.ctx.Done():
			return
		}
	}
}

func (s *Supervisor) runBootRestore() {
	s.snapMu.Lock()
	alreadyPending := s.pendingSyncs > 0
	s.snapMu.Unlock()
	if alreadyPending {
		return
	}

	restoreCtx, cancel := context.WithTimeout(s.ctx, restoreTimeout)
	s.setRestoreCancel(cancel)
	defer func() {
		s.setRestoreCancel(nil)
		cancel()
	}()

	// Re-check after registering restoreCancel so a racing sync always preempts.
	s.snapMu.Lock()
	alreadyPending = s.pendingSyncs > 0
	s.snapMu.Unlock()
	if alreadyPending {
		return
	}

	if err := s.restoreFromCheckpoint(restoreCtx); err != nil {
		if restoreCtx.Err() == nil && s.ctx.Err() == nil {
			_, _ = fmt.Fprintf(os.Stderr, "boot restore failed: %v\n", err)
		}
	}
}

// HandleSync implements POST /.holon/sync.
func (s *Supervisor) HandleSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var record runtimecontract.CheckpointRecord
	var token string
	if s.cfg.CheckpointFile != "" {
		var err error
		record, err = readCheckpointRecord(s.cfg.CheckpointFile)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, runtimecontract.SyncReply{Error: err.Error()})
			return
		}
		if record.Location() != nil {
			token = strings.TrimSpace(r.Header.Get(runtimecontract.CheckpointTokenHeader))
			if statusCode, err := s.verifySyncToken(r.Context(), record, token); err != nil {
				writeJSON(w, statusCode, runtimecontract.SyncReply{Error: err.Error()})
				return
			}
		}
	}

	// Mark sync pending BEFORE streaming/unpacking so concurrent GET/POST traffic
	// waits cleanly instead of receiving premature 503 responses.
	s.beginPendingSync()
	defer s.endPendingSync()

	header, err := runtimecontract.ReadSyncHeader(r.Body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, runtimecontract.SyncReply{Error: err.Error()})
		return
	}

	wantedSizes, err := collectWantedBlobSizes(header.Tree)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Error:      err.Error(),
		})
		return
	}

	maxFrames := len(wantedSizes) + 16
	framesSeen := 0
	for {
		frame, err := runtimecontract.NextSyncBlobFrame(r.Body)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, runtimecontract.SyncReply{
				TreeDigest: header.TreeDigest,
				Error:      err.Error(),
			})
			return
		}
		framesSeen++
		if framesSeen > maxFrames {
			writeJSON(w, http.StatusBadRequest, runtimecontract.SyncReply{
				TreeDigest: header.TreeDigest,
				Error:      "sync stream exceeds maximum blob frame count",
			})
			return
		}
		wantSize, referenced := wantedSizes[frame.Digest]
		if !referenced {
			writeJSON(w, http.StatusBadRequest, runtimecontract.SyncReply{
				TreeDigest: header.TreeDigest,
				Error:      fmt.Sprintf("unreferenced blob frame %s", frame.Digest),
			})
			return
		}
		if err := s.cas.PutFrameSized(frame, wantSize); err != nil {
			statusCode := http.StatusBadRequest
			if isStorageErr(err) {
				statusCode = http.StatusInsufficientStorage
			}
			writeJSON(w, statusCode, runtimecontract.SyncReply{
				TreeDigest: header.TreeDigest,
				Error:      err.Error(),
			})
			return
		}
	}

	missing, err := s.cas.Missing(header.Tree)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Error:      err.Error(),
		})
		return
	}
	if len(missing) > 0 {
		writeJSON(w, http.StatusConflict, runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Missing:    missing,
		})
		return
	}
	if err := s.cas.VerifyTreeSizes(header.Tree); err != nil {
		writeJSON(w, http.StatusBadRequest, runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Error:      err.Error(),
		})
		return
	}

	plan, err := recipe.PlanTree(header.Tree, s.cas.Open, recipe.Development)
	if err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Error:      err.Error(),
		})
		return
	}

	req := &syncRequest{
		ctx:    r.Context(),
		header: header,
		plan:   plan,
		record: record,
		token:  token,
		done:   make(chan syncOutcome, 1),
	}

	select {
	case s.requests <- req:
	case <-r.Context().Done():
		writeJSON(w, http.StatusServiceUnavailable, runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Error:      r.Context().Err().Error(),
		})
		return
	case <-s.stopCh:
		writeJSON(w, http.StatusServiceUnavailable, runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Error:      "supervisor is stopping",
		})
		return
	}

	select {
	case out := <-req.done:
		if out.status == http.StatusOK && header.WaitCheckpoint && out.checkpointWait != nil {
			if err := out.checkpointWait(r.Context()); err != nil {
				writeJSON(w, http.StatusBadGateway, runtimecontract.SyncReply{
					TreeDigest: header.TreeDigest,
					Error:      fmt.Sprintf("checkpoint failed: %v", err),
					Output:     out.reply.Output,
				})
				return
			}
		}
		writeJSON(w, out.status, out.reply)
	case <-r.Context().Done():
		return
	case <-s.stopCh:
		writeJSON(w, http.StatusServiceUnavailable, runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Error:      "supervisor is stopping",
		})
	}
}

func (s *Supervisor) applySync(
	callerCtx context.Context,
	header runtimecontract.SyncHeader,
	plan recipe.Plan,
	record runtimecontract.CheckpointRecord,
	token string,
	isRestore bool,
) syncOutcome {
	wantsPage := header.Page && header.Mount != "" && len(plan.Serve) > 0

	// 1. Idempotent no-op when the live App (and Page if needed) already serves this exact state.
	if s.actor.app != nil && s.actor.app.Alive() &&
		s.actor.treeDigest == header.TreeDigest &&
		s.actor.pageFlag == header.Page &&
		s.actor.mount == header.Mount &&
		!header.Hook &&
		(!s.actor.servesPage || (s.actor.page != nil && s.actor.page.Alive())) {
		var waitFn func(context.Context) error
		if header.WaitCheckpoint {
			waitFn = s.enqueueCheckpoint(header, record, token, isRestore, true)
		}
		return syncOutcome{
			status:         http.StatusOK,
			reply:          runtimecontract.SyncReply{TreeDigest: header.TreeDigest},
			checkpointWait: waitFn,
		}
	}

	stepCtx, stepCancel := deriveStepContext(s.ctx, callerCtx)
	defer stepCancel()

	baseEnv := s.baseEnv()

	// 2. Fast-path page-only Vite HMR (~5 ms, zero App restart).
	if wantsPage &&
		s.actor.app != nil && s.actor.app.Alive() &&
		s.actor.page != nil && s.actor.page.Alive() &&
		s.actor.mount == header.Mount &&
		!header.Hook &&
		s.actor.pageDirSynced &&
		s.actor.nodeDepKey == plan.NodeDepKey &&
		recipe.IsPageOnlyChange(plan, s.actor.tree, header.Tree) {
		return s.applyPageOnlyHMR(stepCtx, header, plan, record, token, baseEnv, isRestore)
	}

	var output outputTail

	// 3. Ensure immutable Python and Node dependency environments from user Files ONLY.
	userTree := runtimecontract.TreeManifest{Files: header.Tree.Files}
	var pyEnvDir, nodeEnvDir string
	if len(plan.PythonInstall) > 0 {
		var err error
		pyEnvDir, err = s.envMgr.EnsurePython(stepCtx, plan.PythonDepKey, plan.PythonVersion, userTree, plan.PythonInstall, baseEnv, &output)
		if err != nil {
			return stepFailure(header.TreeDigest, fmt.Errorf("python install: %w", err), output.String())
		}
	}
	if len(plan.NodeInstall) > 0 {
		var err error
		nodeEnvDir, err = s.envMgr.EnsureNode(stepCtx, plan.NodeDepKey, userTree, plan.NodeInstall, plan.NodeMembers, baseEnv, &output)
		if err != nil {
			return stepFailure(header.TreeDigest, fmt.Errorf("node install: %w", err), output.String())
		}
	}

	// 4. Determine whether a dev Page server can run before mutating /app/page.
	servesPage := wantsPage
	if servesPage {
		if nodeEnvDir != "" {
			servesPage = pageBinaryExists(filepath.Join(nodeEnvDir, "root"), plan.Serve[0])
		} else {
			servesPage = pageBinaryExists(s.pageDir, plan.Serve[0])
		}
	}

	// 5. Materialize full tree (Files + Generated) into an isolated generation directory.
	s.actor.genCounter++
	genDir := filepath.Join(s.genRoot, strconv.FormatUint(s.actor.genCounter, 10))
	keepGenDir := false
	defer func() {
		if !keepGenDir {
			_ = removeTree(genDir)
		}
	}()

	if err := s.cas.Materialize(genDir, header.Tree); err != nil {
		return stepFailure(header.TreeDigest, fmt.Errorf("materialize gen: %w", err), output.String())
	}

	genEnv := setEnvMap(baseEnv, map[string]string{"PWD": genDir}, nil)
	if pyEnvDir != "" {
		pyOverrides, err := s.envMgr.AttachPython(genDir, pyEnvDir, plan.PythonPaths)
		if err != nil {
			return stepFailure(header.TreeDigest, fmt.Errorf("attach python: %w", err), output.String())
		}
		genEnv = mergeEnvOverrides(genEnv, pyOverrides)
	}
	if nodeEnvDir != "" {
		if err := s.envMgr.AttachNodeShallow(genDir, nodeEnvDir, plan.NodeMembers); err != nil {
			return stepFailure(header.TreeDigest, fmt.Errorf("attach node: %w", err), output.String())
		}
		genEnv = prependPath(genEnv, filepath.Join(genDir, "node_modules", ".bin"))
	}

	// 6. Reconcile /app/page and Page dev server before Compile/startApp so
	// holon-ui-dev's dist/mcp/index.html is materialized as a real file in genDir
	// for //go:embed and sdk-go os.OpenRoot("dist"). If a later step fails, any
	// stopped previous Page is restored before returning.
	var nextPage *Service
	var spawnedPage *Service
	pageWasStopped := false
	rollbackPage := func() {
		if spawnedPage != nil {
			spawnedPage.drainAndStop(s.stopCh, 0)
			spawnedPage = nil
		}
		if pageWasStopped {
			s.actor.pageDirSynced = false
			s.restorePreviousPageBestEffort(baseEnv)
		}
	}

	if servesPage {
		var prevTree *runtimecontract.TreeManifest
		if s.actor.pageDirSynced {
			t := s.actor.tree
			prevTree = &t
		}
		preserve := pagePreserveSet(slices.Concat(s.actor.nodeMembers, plan.NodeMembers))
		touched, err := s.cas.SyncDir(s.pageDir, prevTree, header.Tree, preserve)
		if err != nil {
			s.actor.pageDirSynced = false
			return stepFailure(header.TreeDigest, fmt.Errorf("sync page dir: %w", err), output.String())
		}
		s.actor.pageDirSynced = true
		if nodeEnvDir != "" {
			if err := s.envMgr.CloneNodeHardlinks(s.pageDir, nodeEnvDir, plan.NodeMembers); err != nil {
				s.actor.pageDirSynced = false
				return stepFailure(header.TreeDigest, fmt.Errorf("clone page node_modules: %w", err), output.String())
			}
		}

		canReusePage := s.actor.page != nil && s.actor.page.Alive() &&
			s.actor.page.Mount == header.Mount &&
			s.actor.nodeDepKey == plan.NodeDepKey
		if canReusePage {
			changed, removed := partitionTouched(touched, header.Tree)
			if err := s.pageCtrl.Tell(changed, removed); err == nil {
				nextPage = s.actor.page
			}
		}
		if nextPage == nil {
			if s.actor.page != nil {
				pageWasStopped = true
			}
			s.stopActivePage()
			p, err := s.startPage(stepCtx, plan.Serve, header.Mount, baseEnv, &output)
			if err != nil {
				rollbackPage()
				return stepFailure(header.TreeDigest, fmt.Errorf("start page server: %w", err), output.String())
			}
			nextPage = p
			spawnedPage = p
		}
		if err := syncDistMCP(s.pageDir, genDir); err != nil {
			rollbackPage()
			return stepFailure(header.TreeDigest, fmt.Errorf("sync dist/mcp: %w", err), output.String())
		}
	}

	// 7. Build static page if requested and not served by dev page server.
	if !servesPage && header.Page && len(plan.Build) > 0 {
		for _, cmd := range plan.Build {
			if err := reaper.RunStep(stepCtx, s.cfg.ReaperExe, genDir, resolveArgv(genDir, cmd), genEnv, &output, s.cfg.StepGrace); err != nil {
				rollbackPage()
				return stepFailure(header.TreeDigest, fmt.Errorf("page build: %w", err), output.String())
			}
		}
	}

	// 8. Compile step (e.g. go build, including //go:embed dist/mcp/index.html).
	for _, cmd := range plan.Compile {
		if err := reaper.RunStep(stepCtx, s.cfg.ReaperExe, genDir, resolveArgv(genDir, cmd), genEnv, &output, s.cfg.StepGrace); err != nil {
			rollbackPage()
			return stepFailure(header.TreeDigest, fmt.Errorf("compile: %w", err), output.String())
		}
	}

	// 9. Pre-deploy hook: stop old App first since hooks mutate external state.
	if header.Hook && len(plan.PreDeployHook) > 0 {
		oldApp := s.actor.app
		oldGen := s.actor.genDir
		s.actor.app = nil
		s.actor.genDir = ""
		s.updateSnapshot(func(next *RouterSnapshot) bool {
			if next.App != nil {
				next.App = nil
				return true
			}
			return false
		})
		if oldApp != nil {
			oldApp.drainAndStop(s.stopCh, s.cfg.StopGrace)
		}
		if oldGen != "" {
			_ = removeTree(oldGen)
		}
		if err := reaper.RunStep(stepCtx, s.cfg.ReaperExe, genDir, resolveArgv(genDir, plan.PreDeployHook), genEnv, &output, s.cfg.StepGrace); err != nil {
			rollbackPage()
			return stepFailure(header.TreeDigest, fmt.Errorf("pre-deploy hook: %w", err), output.String())
		}
	}

	// 10. Start new App in genDir while old App continues serving traffic.
	newApp, err := s.startApp(stepCtx, genDir, plan.Start, genEnv, servesPage, header.Mount, &output)
	if err != nil {
		rollbackPage()
		return stepFailure(header.TreeDigest, err, output.String())
	}

	// 11. Atomic blue-green cutover.
	keepGenDir = true
	oldApp := s.actor.app
	oldPage := s.actor.page
	oldGenDir := s.actor.genDir

	s.actor.seq++
	s.actor.tree = header.Tree
	s.actor.treeDigest = header.TreeDigest
	s.actor.pageFlag = header.Page
	s.actor.servesPage = servesPage
	s.actor.mount = header.Mount
	s.actor.app = newApp
	s.actor.page = nextPage
	s.actor.genDir = genDir
	if servesPage {
		s.actor.nodeDepKey = plan.NodeDepKey
		s.actor.nodeMembers = slices.Clone(plan.NodeMembers)
	} else {
		s.actor.pageDirSynced = false
		s.actor.nodeDepKey = ""
		s.actor.nodeMembers = nil
	}

	s.updateSnapshot(func(next *RouterSnapshot) bool {
		next.Seq = s.actor.seq
		next.TreeDigest = header.TreeDigest
		next.PageFlag = header.Page
		next.Mount = header.Mount
		next.GenDir = genDir
		next.App = newApp
		next.Page = nextPage
		return true
	})

	s.startServiceWatcher(newApp)
	if spawnedPage != nil {
		s.startServiceWatcher(spawnedPage)
	}

	if oldApp != nil || (oldPage != nil && oldPage != nextPage) || (oldGenDir != "" && oldGenDir != genDir) {
		s.bgWG.Add(1)
		go func() {
			defer s.bgWG.Done()
			if oldApp != nil {
				oldApp.drainAndStop(s.stopCh, s.cfg.StopGrace)
			}
			if oldPage != nil && oldPage != nextPage {
				oldPage.drainAndStop(s.stopCh, pageDrainWait)
			}
			if oldGenDir != "" && oldGenDir != genDir {
				_ = removeTree(oldGenDir)
			}
		}()
	}

	return syncOutcome{
		status: http.StatusOK,
		reply: runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Output:     output.String(),
		},
		checkpointWait: s.enqueueCheckpoint(header, record, token, isRestore, false),
	}
}

func (s *Supervisor) restorePreviousPageBestEffort(baseEnv []string) {
	if !s.actor.servesPage || s.actor.treeDigest == "" || s.actor.app == nil || !s.actor.app.Alive() {
		return
	}
	prevPlan, err := recipe.PlanTree(s.actor.tree, s.cas.Open, recipe.Development)
	if err != nil || len(prevPlan.Serve) == 0 {
		return
	}
	preserve := pagePreserveSet(prevPlan.NodeMembers)
	if _, err := s.cas.SyncDir(s.pageDir, nil, s.actor.tree, preserve); err != nil {
		return
	}
	if prevPlan.NodeDepKey != "" {
		userTree := runtimecontract.TreeManifest{Files: s.actor.tree.Files}
		var discard outputTail
		ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
		nodeEnvDir, envErr := s.envMgr.EnsureNode(ctx, prevPlan.NodeDepKey, userTree, prevPlan.NodeInstall, prevPlan.NodeMembers, baseEnv, &discard)
		cancel()
		if envErr != nil || s.envMgr.CloneNodeHardlinks(s.pageDir, nodeEnvDir, prevPlan.NodeMembers) != nil {
			return
		}
	}
	var discard outputTail
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	p, err := s.startPage(ctx, prevPlan.Serve, s.actor.mount, baseEnv, &discard)
	cancel()
	if err != nil {
		return
	}
	s.actor.page = p
	s.actor.pageDirSynced = true
	s.updateSnapshot(func(next *RouterSnapshot) bool {
		next.Page = p
		return true
	})
	s.startServiceWatcher(p)
}

func collectWantedBlobSizes(tree runtimecontract.TreeManifest) (map[string]int64, error) {
	wanted := make(map[string]int64)
	addMap := func(entries map[string]runtimecontract.FileEntry) error {
		for rel, e := range entries {
			if e.Kind != runtimecontract.KindFile {
				continue
			}
			if prev, exists := wanted[e.Digest]; exists && prev != e.Size {
				return fmt.Errorf("conflicting sizes (%d vs %d) for digest %s at %s", prev, e.Size, e.Digest, rel)
			}
			wanted[e.Digest] = e.Size
		}
		return nil
	}
	if err := addMap(tree.Files); err != nil {
		return nil, err
	}
	if err := addMap(tree.Generated); err != nil {
		return nil, err
	}
	return wanted, nil
}

func (s *Supervisor) applyPageOnlyHMR(
	stepCtx context.Context,
	header runtimecontract.SyncHeader,
	plan recipe.Plan,
	record runtimecontract.CheckpointRecord,
	token string,
	baseEnv []string,
	isRestore bool,
) syncOutcome {
	prevTree := s.actor.tree
	preserve := pagePreserveSet(slices.Concat(s.actor.nodeMembers, plan.NodeMembers))
	touched, err := s.cas.SyncDir(s.pageDir, &prevTree, header.Tree, preserve)
	if err != nil {
		s.actor.pageDirSynced = false
		return stepFailure(header.TreeDigest, fmt.Errorf("sync page dir: %w", err), "")
	}
	changed, removed := partitionTouched(touched, header.Tree)

	var output outputTail
	activePage := s.actor.page
	var restartedPage *Service
	if err := s.pageCtrl.Tell(changed, removed); err != nil {
		// Tell failed: restart Page gracefully without touching running App.
		s.stopActivePage()
		p, startErr := s.startPage(stepCtx, plan.Serve, header.Mount, baseEnv, &output)
		if startErr != nil {
			s.actor.pageDirSynced = false
			return stepFailure(header.TreeDigest, fmt.Errorf("restart page server: %w", startErr), output.String())
		}
		activePage = p
		restartedPage = p
	}
	_ = syncDistMCP(s.pageDir, s.actor.genDir)

	s.actor.seq++
	s.actor.tree = header.Tree
	s.actor.treeDigest = header.TreeDigest
	s.actor.pageFlag = header.Page
	s.actor.mount = header.Mount
	s.actor.page = activePage
	s.actor.pageDirSynced = true

	s.updateSnapshot(func(next *RouterSnapshot) bool {
		next.Seq = s.actor.seq
		next.TreeDigest = header.TreeDigest
		next.PageFlag = header.Page
		next.Mount = header.Mount
		next.Page = activePage
		return true
	})

	if restartedPage != nil {
		s.startServiceWatcher(restartedPage)
	}

	return syncOutcome{
		status: http.StatusOK,
		reply: runtimecontract.SyncReply{
			TreeDigest: header.TreeDigest,
			Output:     output.String(),
		},
		checkpointWait: s.enqueueCheckpoint(header, record, token, isRestore, false),
	}
}

func (s *Supervisor) startApp(
	ctx context.Context,
	genDir string,
	argv []string,
	genEnv []string,
	servesPage bool,
	mount string,
	output *outputTail,
) (*Service, error) {
	addr, err := loopbackAddress()
	if err != nil {
		return nil, fmt.Errorf("allocate app port: %w", err)
	}
	host, port, _ := net.SplitHostPort(addr)

	overrides := map[string]string{
		"HOST":   host,
		"PORT":   port,
		"PWD":    genDir,
		"TMPDIR": s.tmpDir,
		"HOME":   s.homeDir,
	}
	var unset []string
	if servesPage {
		overrides[runtimecontract.PageDevURLEnv] = "http://unix"
		overrides[runtimecontract.PageSocketEnv] = s.pageSocket
		overrides[runtimecontract.PageBaseEnv] = mount
	} else {
		unset = []string{
			runtimecontract.PageDevURLEnv,
			runtimecontract.PageSocketEnv,
			runtimecontract.PageBaseEnv,
		}
	}
	appEnv := setEnvMap(genEnv, overrides, unset)

	var startBuf outputTail
	outCap := &startupCapture{capture: &startBuf, passthrough: os.Stdout}
	errCap := &startupCapture{capture: &startBuf, passthrough: os.Stderr}

	proc, err := reaper.StartProcess(s.ctx, s.cfg.ReaperExe, genDir, resolveArgv(genDir, argv), appEnv, outCap, errCap, s.cfg.StopGrace)
	if err != nil {
		return nil, fmt.Errorf("start application: %w", err)
	}

	if err := waitReady(ctx, "tcp", addr, proc.Done()); err != nil {
		_ = proc.Stop()
		outCap.detach()
		errCap.detach()
		_, _ = io.WriteString(output, startBuf.String())
		return nil, fmt.Errorf("application exited before ready: %w", err)
	}
	outCap.detach()
	errCap.detach()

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

	svc := &Service{
		Name:    "application",
		Addr:    addr,
		GenDir:  genDir,
		Proc:    proc,
		Handler: proxy,
	}
	svc.alive.Store(true)
	return svc, nil
}

func (s *Supervisor) startServiceWatcher(svc *Service) {
	s.bgWG.Add(1)
	go func() {
		defer s.bgWG.Done()
		err := <-svc.Proc.Done()
		svc.alive.Store(false)
		s.updateSnapshot(func(next *RouterSnapshot) bool {
			changed := false
			if next.App == svc {
				next.App = nil
				changed = true
			}
			if next.Page == svc {
				next.Page = nil
				changed = true
			}
			if changed && err != nil && s.ctx.Err() == nil {
				_, _ = fmt.Fprintf(os.Stderr, "%s exited: %v\n", svc.Name, err)
			}
			return changed
		})
	}()
}

func (s *Supervisor) baseEnv() []string {
	npmCache := filepath.Join(s.cacheDir, "npm")
	pnpmStore := filepath.Join(s.cacheDir, "pnpm")
	overrides := map[string]string{
		"TMPDIR":               s.tmpDir,
		"HOME":                 s.homeDir,
		"UV_CACHE_DIR":         filepath.Join(s.cacheDir, "uv"),
		"NPM_CONFIG_CACHE":     npmCache,
		"npm_config_cache":     npmCache,
		"PNPM_STORE_DIR":       pnpmStore,
		"npm_config_store_dir": pnpmStore,
		"GOCACHE":              filepath.Join(s.cacheDir, "go-build"),
	}
	if os.Getenv("GOMODCACHE") == "" {
		overrides["GOMODCACHE"] = filepath.Join(s.cacheDir, "go")
	}
	return setEnvMap(os.Environ(), overrides, nil)
}

func stepFailure(treeDigest string, err error, output string) syncOutcome {
	statusCode := http.StatusUnprocessableEntity
	if isStorageErr(err) {
		statusCode = http.StatusInsufficientStorage
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		statusCode = http.StatusServiceUnavailable
	}
	return syncOutcome{
		status: statusCode,
		reply: runtimecontract.SyncReply{
			TreeDigest: treeDigest,
			Error:      err.Error(),
			Output:     output,
		},
	}
}

func isStorageErr(err error) bool {
	return errors.Is(err, cas.ErrInsufficientStorage) || errors.Is(err, syscall.ENOSPC)
}

func deriveStepContext(parent, caller context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	if caller != nil && caller.Done() != nil {
		stop := context.AfterFunc(caller, cancel)
		return ctx, func() {
			stop()
			cancel()
		}
	}
	return ctx, cancel
}

func waitReady(ctx context.Context, network, address string, done <-chan error) error {
	for {
		conn, err := new(net.Dialer).DialContext(ctx, network, address)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		select {
		case exitErr, ok := <-done:
			if ok && exitErr != nil {
				return exitErr
			}
			return errors.New("exited before ready")
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func loopbackAddress() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	return addr, ln.Close()
}

func resolveArgv(dir string, argv []string) []string {
	if len(argv) == 0 {
		return argv
	}
	cmd := argv[0]
	if strings.ContainsRune(cmd, '/') && !filepath.IsAbs(cmd) {
		out := slices.Clone(argv)
		out[0] = filepath.Join(dir, filepath.FromSlash(cmd))
		return out
	}
	return argv
}

func removeTree(path string) error {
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
	unsetSet := make(map[string]struct{}, len(unset))
	for _, k := range unset {
		unsetSet[k] = struct{}{}
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			out = append(out, kv)
			continue
		}
		if _, drop := unsetSet[k]; drop {
			continue
		}
		if _, rep := overrides[k]; rep {
			continue
		}
		out = append(out, kv)
	}
	keys := make([]string, 0, len(overrides))
	for k := range overrides {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		out = append(out, k+"="+overrides[k])
	}
	return out
}

func mergeEnvOverrides(base, overrides []string) []string {
	m := make(map[string]string, len(overrides))
	for _, kv := range overrides {
		if k, v, ok := strings.Cut(kv, "="); ok {
			m[k] = v
		}
	}
	return setEnvMap(base, m, nil)
}

func prependPath(envVars []string, dir string) []string {
	for i, kv := range envVars {
		if val, ok := strings.CutPrefix(kv, "PATH="); ok {
			out := slices.Clone(envVars)
			if val == "" {
				out[i] = "PATH=" + dir
			} else {
				out[i] = "PATH=" + dir + string(os.PathListSeparator) + val
			}
			return out
		}
	}
	return append(slices.Clone(envVars), "PATH="+dir)
}

func writeJSON(w http.ResponseWriter, statusCode int, v any) {
	data, _ := json.Marshal(v)
	w.Header().Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	w.WriteHeader(statusCode)
	_, _ = w.Write(data)
}

// outputTail keeps up to outputTailBytes of the most recent output, aligned to
// a newline boundary when truncated.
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

func (t *outputTail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

type startupCapture struct {
	mu          sync.Mutex
	capture     io.Writer
	passthrough io.Writer
}

func (c *startupCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	capW := c.capture
	c.mu.Unlock()
	if capW != nil {
		_, _ = capW.Write(p)
	}
	if c.passthrough != nil {
		return c.passthrough.Write(p)
	}
	return len(p), nil
}

func (c *startupCapture) detach() {
	c.mu.Lock()
	c.capture = nil
	c.mu.Unlock()
}
