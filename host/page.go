package host

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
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
	"strings"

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
					_, _ = io.CopyN(io.Discard, response.Body, 64<<10)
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

// viewURI begins the URI of each resource that the page's view reads to follow the page server. The rest is a query,
// which means something only to those two.
const viewURI = "ui://page?"

// viewReadBytes bounds the request that readView holds in memory to tell whose it is. A view's read is far smaller, and
// a longer request is the app's.
const viewReadBytes = 64 << 10

// readView answers r, an MCP [resources/read], if it reads such a resource and the page server runs. If not, it leaves
// r as it came and returns false.
//
// [resources/read]: https://modelcontextprotocol.io/specification/2026-07-28/server/resources#reading-resources
func (s *supervisor) readView(w http.ResponseWriter, r *http.Request) bool {
	body, err := io.ReadAll(io.LimitReader(r.Body, viewReadBytes))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(body), r.Body), r.Body}
	var call struct {
		JSONRPC string         `json:"jsonrpc"`
		ID      jsontext.Value `json:"id"`
		Params  struct {
			URI string `json:"uri"`
		} `json:"params"`
	}
	if err != nil || json.Unmarshal(body, &call) != nil || call.JSONRPC != "2.0" || (call.ID.Kind() != '"' && call.ID.Kind() != '0') {
		return false
	}
	if name := r.Header.Get("Mcp-Name"); name != "" && name != call.Params.URI {
		return false
	}
	query, found := strings.CutPrefix(call.Params.URI, viewURI)
	if !found || s.await(r.Context(), s.page.Load) == nil {
		return false
	}
	reply := viewReply{JSONRPC: "2.0", ID: call.ID}
	if text, err := s.view(r.Context(), query); err != nil {
		reply.Error = &viewError{Code: internalError, Message: err.Error()}
	} else {
		contents := []viewContents{{URI: call.Params.URI, MIMEType: protocol.MIMEApplicationJSON, Text: text}}
		reply.Result = &viewResult{ResultType: "complete", CacheScope: "private", Contents: contents}
	}
	w.Header().Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	_ = json.MarshalWrite(w, reply)
	return true
}

// view returns what the page server answers the view's query, which may take as long as nothing changes.
func (s *supervisor) view(ctx context.Context, query string) (string, error) {
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://page/view", nil)
	request.URL.RawQuery = query
	response, err := s.control.Do(request)
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	text, err := io.ReadAll(response.Body)
	if err == nil && response.StatusCode/100 != 2 {
		err = fmt.Errorf("the page server answered %s: %s", response.Status, text)
	}
	return string(text), err
}

type viewReply struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      jsontext.Value `json:"id"`
	Result  *viewResult    `json:"result,omitempty"`
	Error   *viewError     `json:"error,omitempty"`
}

// viewResult is a [ReadResourceResult], which must say how long who may cache it: nobody, for no time.
//
// [ReadResourceResult]: https://modelcontextprotocol.io/specification/2026-07-28/schema#readresourceresult
type viewResult struct {
	ResultType string         `json:"resultType"`
	TTLMs      int            `json:"ttlMs"`
	CacheScope string         `json:"cacheScope"`
	Contents   []viewContents `json:"contents"`
}

type viewContents struct {
	URI      string `json:"uri"`
	MIMEType string `json:"mimeType"`
	Text     string `json:"text"`
}

// internalError is the [JSON-RPC error code] for a server that failed.
//
// [JSON-RPC error code]: https://www.jsonrpc.org/specification#error_object
const internalError = -32603

type viewError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}
