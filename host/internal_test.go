package host

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/holon-sh/protocol"
)

type trackingBody struct {
	io.Reader
	closed bool
}

func (b *trackingBody) Close() error { b.closed = true; return nil }

func TestReadViewPreservesBodyClose(t *testing.T) {
	page := &Service{PageClient: &http.Client{}}
	page.alive.Store(true)

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"fallthrough body", []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}`)},
		{"oversized body", bytes.Repeat([]byte("a"), maxViewBodyBytes+16)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tb := &trackingBody{Reader: bytes.NewReader(tc.data)}
			req := httptest.NewRequest(http.MethodPost, protocol.MCPPath, tb)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.ContentLength = -1
			if readView(httptest.NewRecorder(), req, page) {
				t.Fatal("expected readView fallthrough")
			}
			got, err := io.ReadAll(req.Body)
			if err != nil || !bytes.Equal(got, tc.data) {
				t.Fatalf("restored body mismatch: len=%d err=%v", len(got), err)
			}
			if err := req.Body.Close(); err != nil || !tb.closed {
				t.Fatalf("expected original body Close() called (err=%v closed=%v)", err, tb.closed)
			}
		})
	}
}

func TestRunStepPipeNonDeadlock(t *testing.T) {
	var out bytes.Buffer
	start := time.Now()
	err := runStep(context.Background(), t.TempDir(), []string{"sh", "-c", "sleep 30 & exit 0"}, os.Environ(), &out, 100*time.Millisecond)
	elapsed := time.Since(start)
	if err == nil || !strings.Contains(err.Error(), "grace") {
		t.Fatalf("expected grace error for lingering descendant, got %v (elapsed=%v)", err, elapsed)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("runStep deadlocked on inherited pipe: elapsed=%v", elapsed)
	}
	err = runStep(context.Background(), t.TempDir(), []string{"sh", "-c", "echo a\nexit 7"}, os.Environ(), &out, 100*time.Millisecond)
	if err == nil || !strings.HasPrefix(err.Error(), "sh -c ... failed:") {
		t.Fatalf("expected failed command line with ellipsis, got %v", err)
	}
}
