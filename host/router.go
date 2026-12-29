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

func (s *Supervisor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := validateCanonicalPath(r.URL, r.RequestURI); err != nil {
		http.Error(w, "invalid request path", http.StatusBadRequest)
		return
	}
	if r.URL.Path == runtimecontract.SyncPath {
		s.HandleSync(w, r)
		return
	}
	_ = http.NewResponseController(w).EnableFullDuplex()
	s.proxyRequest(w, r)
}

func (s *Supervisor) proxyRequest(w http.ResponseWriter, r *http.Request) {
	for {
		snap := s.awaitSnapshot(r.Context())
		if snap == nil {
			return
		}
		if readView(w, r, snap.Page) {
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
		if snap.App.acquire() {
			defer snap.App.release()
			snap.App.Handler.ServeHTTP(w, r)
			return
		}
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
	return r.URL.Path == protocol.MCPPath ||
		strings.HasPrefix(r.URL.Path, protocol.MCPPathPrefix) ||
		strings.HasPrefix(r.URL.Path, "/.well-known/") ||
		(r.Method != http.MethodGet && r.Method != http.MethodHead) ||
		r.ContentLength != 0 || len(r.TransferEncoding) > 0
}

func (s *Supervisor) proxyPageWithFallback(w http.ResponseWriter, r *http.Request, page, fallbackApp *Service) {
	var once sync.Once
	release := func() { once.Do(page.release) }
	defer release()

	target := &url.URL{Scheme: "http", Host: page.Addr, Path: page.Mount}
	(&httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.Body, p.Out.ContentLength = http.NoBody, 0
		},
		Transport:     s.httpTransport,
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
		ModifyResponse: func(resp *http.Response) error {
			if resp.StatusCode == http.StatusNotFound {
				return errPageNotFound
			}
			if resp.StatusCode == http.StatusSwitchingProtocols {
				release()
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			release()
			if r.Context().Err() != nil {
				return
			}
			if !errors.Is(err, errPageNotFound) {
				http.Error(w, "Bad Gateway", http.StatusBadGateway)
				return
			}
			if fallbackApp != nil && fallbackApp.acquire() {
				defer fallbackApp.release()
				fallbackApp.Handler.ServeHTTP(w, r)
				return
			}
			w.Header().Set("Retry-After", "1")
			http.Error(w, "Not running until the next save", http.StatusServiceUnavailable)
		},
	}).ServeHTTP(w, r)
}

func validateCanonicalPath(u *url.URL, requestURI string) error {
	if u == nil || !strings.HasPrefix(u.Path, "/") || hasBadByte(u.Path) || strings.Contains(u.Path, "//") {
		return errors.New("invalid path")
	}
	for seg := range strings.SplitSeq(u.Path[1:], "/") {
		if seg == "." || seg == ".." {
			return errors.New("dot segment")
		}
	}
	raw := u.RawPath
	if raw == "" && strings.HasPrefix(requestURI, "/") {
		raw, _, _ = strings.Cut(requestURI, "?")
	}
	if hasBadByte(raw) || strings.Contains(raw, "//") {
		return errors.New("unclean raw path")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '%' {
			continue
		}
		if i+2 >= len(raw) {
			return errors.New("truncated escape")
		}
		if dec, err := url.PathUnescape(raw[i : i+3]); err != nil || len(dec) != 1 || dec[0] == '/' || hasBadByte(dec) {
			return errors.New("disallowed escape")
		}
		i += 2
	}
	return nil
}

func hasBadByte(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f || s[i] == '\\' {
			return true
		}
	}
	return false
}
