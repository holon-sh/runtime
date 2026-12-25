package host

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
)

// servePage has the page's development server, which argv starts, serve what the source directory holds after changes.
// Where asked wants none, or the project's install brought none, it leaves none running, nor an app that has no page of
// its own yet.
func (s *supervisor) servePage(ctx context.Context, argv []string, asked runtimecontract.Reload, changes change, output io.Writer) error {
	serves := asked.Page && asked.Mount != "" && len(argv) != 0
	if serves {
		_, err := os.Stat(filepath.Join(s.root, argv[0]))
		serves = err == nil
	}
	s.paged.Store(serves)
	if !serves {
		s.stop()
		return nil
	}
	if page := s.page.Load(); page != nil && (page.running.Mount != asked.Mount || s.tell(ctx, changes) != nil) {
		s.page.Swap(nil).stop()
	}
	if s.page.Load() != nil {
		return nil
	}
	return s.unasked(ctx, func(ctx context.Context) error { return s.startPage(ctx, argv, asked.Mount, output) })
}

// startPage starts the page's development server at mount, and waits until it accepts connections from browsers and from
// the supervisor. The end of what it printed goes to output if it does not come to that.
func (s *supervisor) startPage(ctx context.Context, argv []string, mount string, output io.Writer) error {
	var said tail
	control := socket(s.root)
	_ = os.Remove(control)
	page, err := s.spawn("page server", argv, &said, "HOLON_PAGE_BASE="+mount, "HOLON_PAGE_SOCKET="+control)
	if err == nil {
		err = page.accepts(ctx, "tcp", page.address)
	}
	if err == nil {
		err = page.accepts(ctx, "unix", control)
	}
	if err != nil {
		_, _ = io.WriteString(output, said.String())
		return err
	}
	page.serve(&s.page, runtimecontract.Reload{Mount: mount}, s.pageHandler(&url.URL{Scheme: "http", Host: page.address, Path: mount}))
	return nil
}

var errNoSuchPage = errors.New("the page server found nothing")

// pageHandler forwards requests to target, whose path is the one that the gateway takes off a request for the page. The
// app answers those for which target finds nothing.
func (s *supervisor) pageHandler(target *url.URL) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		proxy := httputil.ReverseProxy{
			Rewrite:   func(p *httputil.ProxyRequest) { p.SetURL(target) },
			Transport: s.client.Transport, FlushInterval: -1, ErrorLog: log.New(io.Discard, "", 0),
			ModifyResponse: func(response *http.Response) error {
				if response.StatusCode == http.StatusNotFound {
					return errNoSuchPage
				}
				return nil
			},
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
				if errors.Is(err, errNoSuchPage) {
					s.forward(w, r, s.app.Load)
					return
				}
				http.Error(w, "Page server unavailable", http.StatusBadGateway)
			},
		}
		proxy.ServeHTTP(w, r)
	}
}

// socket is the path at which the page server of the app in root listens for the supervisor alone.
func socket(root string) string { return root + ".page.sock" }

// controlClient sends every request to the page server that listens at socket. A server's successor listens at the same
// path, so no connection outlives its request.
func controlClient(socket string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, "unix", socket)
		},
	}}
}

// tell has the page server take changes, which it learns of from nothing else.
func (s *supervisor) tell(ctx context.Context, changes change) error {
	if len(changes.Changed)+len(changes.Removed) == 0 {
		return nil
	}
	body, _ := json.Marshal(changes)
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://page/changed", bytes.NewReader(body))
	request.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	response, err := s.control.Do(request)
	if err != nil {
		return err
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return errors.New(response.Status)
	}
	return nil
}
