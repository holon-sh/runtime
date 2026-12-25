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

	"github.com/holon-sh/protocol"
	"github.com/holon-sh/protocol/runtimecontract"
)

// startPage starts the page's server, and returns the end of what it printed if it does not become ready.
func (s *supervisor) startPage(ctx context.Context, plan runtimecontract.Page) (tail, error) {
	var said tail
	output, control := io.MultiWriter(os.Stdout, &said), socket(s.root)
	_ = os.Remove(control)
	page, err := s.start("page server", plan.Serve, output, output, "HOLON_PAGE_BASE="+plan.Mount, "HOLON_PAGE_SOCKET="+control)
	if err == nil {
		err = page.ready(ctx, "tcp", page.address)
	}
	if err == nil {
		err = page.ready(ctx, "unix", control)
	}
	if err != nil {
		return said, err
	}
	page.serve(&s.page, s.pageHandler(&url.URL{Scheme: "http", Host: page.address, Path: plan.Mount}))
	return nil, nil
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

// tell has the page server take what changed, which it learns from nothing else.
func (s *supervisor) tell(ctx context.Context, applied delta) error {
	if len(applied.Changed)+len(applied.Removed) == 0 {
		return nil
	}
	body, _ := json.Marshal(applied)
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
