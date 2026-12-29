package host

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
)

var errPageNotFound = errors.New("page server returned 404")

// ServeHTTP validates canonical URL paths, serves /.holon/sync and /.holon/status,
// and routes application and page traffic without inspecting /mcp request bodies.
func (s *Supervisor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := validateCanonicalPath(r.URL, r.RequestURI); err != nil {
		http.Error(w, "invalid request path", http.StatusBadRequest)
		return
	}

	switch r.URL.Path {
	case runtimecontract.SyncPath:
		s.HandleSync(w, r)
		return
	case runtimecontract.StatusPath:
		s.HandleStatus(w, r)
		return
	}

	_ = http.NewResponseController(w).EnableFullDuplex()
	s.proxyRequest(w, r)
}

// HandleStatus implements GET /.holon/status.
func (s *Supervisor) HandleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	snap := s.snapshot.Load()
	writeJSON(w, http.StatusOK, runtimecontract.StatusReply{
		Seq:        snap.Seq,
		TreeDigest: snap.TreeDigest,
		Busy:       snap.Busy,
		AppReady:   snap.App != nil && snap.App.Alive(),
		PageReady:  snap.Page != nil && snap.Page.Alive(),
	})
}

func (s *Supervisor) proxyRequest(w http.ResponseWriter, r *http.Request) {
	for {
		snap := s.awaitSnapshot(r.Context())
		if snap == nil {
			return
		}
		if snap.App == nil {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "Not running until the next save", http.StatusServiceUnavailable)
			return
		}

		if !routeDirectToApp(r) && snap.Page != nil && snap.Page.acquire() {
			s.proxyPageWithFallback(w, r, snap.Page, snap.App)
			return
		}

		app := snap.App
		if !app.acquire() {
			continue
		}
		defer app.release()
		app.Handler.ServeHTTP(w, r)
		return
	}
}

func (s *Supervisor) awaitSnapshot(ctx context.Context) *RouterSnapshot {
	for {
		snap := s.snapshot.Load()
		if snap.App != nil || !snap.Busy {
			return snap
		}
		select {
		case <-snap.Changed:
		case <-ctx.Done():
			return nil
		}
	}
}

func routeDirectToApp(r *http.Request) bool {
	if r.URL.Path == protocol.MCPPath || strings.HasPrefix(r.URL.Path, protocol.MCPPathPrefix) {
		return true
	}
	if strings.HasPrefix(r.URL.Path, "/.well-known/") {
		return true
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return true
	}
	if r.ContentLength != 0 || len(r.TransferEncoding) > 0 {
		return true
	}
	return false
}

func (s *Supervisor) proxyPageWithFallback(w http.ResponseWriter, r *http.Request, page, fallbackApp *Service) {
	var releaseOnce sync.Once
	releasePage := func() { releaseOnce.Do(page.release) }
	defer releasePage()

	target := &url.URL{Scheme: "http", Host: page.Addr, Path: page.Mount}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.Body = http.NoBody
			p.Out.ContentLength = 0
		},
		Transport:     s.httpTransport,
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
		ModifyResponse: func(resp *http.Response) error {
			if resp.StatusCode == http.StatusNotFound {
				return errPageNotFound
			}
			if resp.StatusCode == http.StatusSwitchingProtocols {
				// Release page inflight counter once a long-lived HMR WebSocket upgrades
				// so idle browser sockets do not stall page or app drains.
				releasePage()
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			releasePage()
			if r.Context().Err() != nil {
				return
			}
			// Fall back to App when Page returns 404 or dies/refuses connection.
			if fallbackApp != nil && fallbackApp.acquire() {
				defer fallbackApp.release()
				fallbackApp.Handler.ServeHTTP(w, r)
				return
			}
			for {
				cur := s.awaitSnapshot(r.Context())
				if cur == nil {
					return
				}
				if cur.App == nil {
					w.Header().Set("Retry-After", "1")
					http.Error(w, "Not running until the next save", http.StatusServiceUnavailable)
					return
				}
				if !cur.App.acquire() {
					continue
				}
				defer cur.App.release()
				cur.App.Handler.ServeHTTP(w, r)
				return
			}
		},
	}
	proxy.ServeHTTP(w, r)
}

func validateCanonicalPath(u *url.URL, requestURI string) error {
	if u == nil {
		return errors.New("nil url")
	}
	p := u.Path
	if p == "" || !strings.HasPrefix(p, "/") {
		return errors.New("path must start with /")
	}
	if hasDisallowedPathByte(p) || strings.Contains(p, "//") {
		return errors.New("unclean path")
	}
	if hasDotSegment(p) {
		return errors.New("dot segment in path")
	}

	raw := u.RawPath
	if raw == "" && strings.HasPrefix(requestURI, "/") {
		raw, _, _ = strings.Cut(requestURI, "?")
	}
	if raw != "" {
		if err := validateRawPath(raw); err != nil {
			return err
		}
	}
	return nil
}

func hasDisallowedPathByte(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == 0x7f || c == '\\' {
			return true
		}
	}
	return false
}

func hasDotSegment(p string) bool {
	rest := p[1:]
	for rest != "" {
		var seg string
		seg, rest, _ = strings.Cut(rest, "/")
		if seg == "." || seg == ".." {
			return true
		}
	}
	return false
}

func validateRawPath(raw string) error {
	if hasDisallowedPathByte(raw) || strings.Contains(raw, "//") {
		return errors.New("unclean raw path")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '%' {
			continue
		}
		if i+2 >= len(raw) {
			return errors.New("truncated percent escape")
		}
		hi, ok1 := unhex(raw[i+1])
		lo, ok2 := unhex(raw[i+2])
		if !ok1 || !ok2 {
			return errors.New("invalid percent escape")
		}
		decoded := (hi << 4) | lo
		if decoded == '/' || decoded == '\\' || decoded < 0x20 || decoded == 0x7f {
			return errors.New("disallowed encoded path character")
		}
		i += 2
	}
	return nil
}

func unhex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}
