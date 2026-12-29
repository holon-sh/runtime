package host_test

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/holon-sh/runtime/host"
	"github.com/klauspost/compress/zstd"
)

func TestSyncBoundaryGuardsSizeUnreferencedAndZstdBomb(t *testing.T) {
	_, srv := startTestSupervisor(t, host.Config{})

	t.Run("mismatched FileEntry.Size rejected with 400", func(t *testing.T) {
		pkg := []byte(`{"name":"demo","version":"1.0.0"}`)
		srvJS, _ := json.Marshal(fakeAppSpec{Version: "v1"})
		sumPkg := sha256.Sum256(pkg)
		sumSrv := sha256.Sum256(srvJS)
		dPkg := "sha256:" + hex.EncodeToString(sumPkg[:])
		dSrv := "sha256:" + hex.EncodeToString(sumSrv[:])

		tree := runtimecontract.TreeManifest{
			Files: map[string]runtimecontract.FileEntry{
				"package.json": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dPkg, Size: int64(len(pkg))},
				"server.js":    {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dSrv, Size: 0},
			},
		}
		td, err := tree.Digest()
		if err != nil {
			t.Fatal(err)
		}
		body := encodeSyncStream(t, runtimecontract.SyncHeader{Tree: tree, TreeDigest: td}, map[string][]byte{
			dPkg: pkg,
			dSrv: srvJS,
		}, false)

		code, reply := postSync(t, srv.URL, body, "")
		if code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (reply=%+v)", code, reply)
		}
	})

	t.Run("unreferenced blob frame rejected with 400", func(t *testing.T) {
		tree, td, blobs := makeManifest(nodeAppFiles(fakeAppSpec{Version: "v1"}, nil), nil)
		extra := []byte("unreferenced-payload")
		extraSum := sha256.Sum256(extra)
		blobs["sha256:"+hex.EncodeToString(extraSum[:])] = extra

		body := encodeSyncStream(t, runtimecontract.SyncHeader{Tree: tree, TreeDigest: td}, blobs, false)
		code, reply := postSync(t, srv.URL, body, "")
		if code != http.StatusBadRequest || !strings.Contains(reply.Error, "unreferenced blob frame") {
			t.Fatalf("status = %d, reply = %+v; want 400 unreferenced blob frame", code, reply)
		}
	})

	t.Run("zstd frame expanding past declared FileEntry.Size rejected with 400", func(t *testing.T) {
		pkg := []byte(`{"name":"demo","version":"1.0.0"}`)
		bigZeros := make([]byte, 2<<20)
		sumPkg := sha256.Sum256(pkg)
		sumBig := sha256.Sum256(bigZeros)
		dPkg := "sha256:" + hex.EncodeToString(sumPkg[:])
		dBig := "sha256:" + hex.EncodeToString(sumBig[:])

		tree := runtimecontract.TreeManifest{
			Files: map[string]runtimecontract.FileEntry{
				"package.json": {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dPkg, Size: int64(len(pkg))},
				"server.js":    {Kind: runtimecontract.KindFile, Mode: 0o644, Digest: dBig, Size: 32},
			},
		}
		td, err := tree.Digest()
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if err := runtimecontract.WriteSyncHeader(&buf, runtimecontract.SyncHeader{Tree: tree, TreeDigest: td}); err != nil {
			t.Fatal(err)
		}
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatal(err)
		}
		defer enc.Close()
		if err := runtimecontract.WriteSyncBlobFrame(&buf, runtimecontract.BlobZstd, dPkg, enc.EncodeAll(pkg, nil)); err != nil {
			t.Fatal(err)
		}
		if err := runtimecontract.WriteSyncBlobFrame(&buf, runtimecontract.BlobZstd, dBig, enc.EncodeAll(bigZeros, nil)); err != nil {
			t.Fatal(err)
		}

		code, reply := postSync(t, srv.URL, buf.Bytes(), "")
		if code != http.StatusBadRequest || !strings.Contains(reply.Error, "size mismatch") {
			t.Fatalf("status = %d, reply = %+v; want 400 size mismatch", code, reply)
		}
	})
}

func TestFailedSyncKeepsHealthyPageAndWebSocketDoesNotStallReloads(t *testing.T) {
	root := shortTempDir(t)
	_, srv := startTestSupervisor(t, host.Config{
		RootDir:   root,
		StepGrace: 500 * time.Millisecond,
		StopGrace: 1200 * time.Millisecond,
	})

	pageCfg, _ := json.Marshal(fakePageSpec{CreateDistMCP: true})
	filesV1 := nodeAppFiles(fakeAppSpec{Version: "v1"}, map[string]blobSpec{
		"package.json":     {content: []byte(`{"name":"demo","version":"1.0.0","scripts":{"build":"echo ok"}}`)},
		"vite.config.ts":   {content: []byte(`import { holon } from "holon-ui/vite";`)},
		"page-config.json": {content: pageCfg},
		"ui/App.tsx":       {content: []byte("v1-ui")},
	})
	tree1, td1, blobs1 := makeManifest(filesV1, nil)
	hdr1 := runtimecontract.SyncHeader{Tree: tree1, TreeDigest: td1, Page: true, Mount: "/chat"}
	if code, reply := postSync(t, srv.URL, encodeSyncStream(t, hdr1, blobs1, false), ""); code != http.StatusOK {
		t.Fatalf("sync 1 HTTP %d: %+v", code, reply)
	}

	// Verify gen/1/dist/mcp/index.html is a real regular file readable through os.OpenRoot("dist") (sdk-go contract).
	distRoot, err := os.OpenRoot(filepath.Join(root, "gen", "1", "dist"))
	if err != nil {
		t.Fatalf("OpenRoot(gen/1/dist): %v", err)
	}
	f, err := distRoot.Open("mcp/index.html")
	_ = distRoot.Close()
	if err != nil {
		t.Fatalf("OpenRoot(dist).Open(mcp/index.html) failed: %v", err)
	}
	_ = f.Close()

	// Failed sync with bumped package.json (new NodeDepKey) + crashing server.js must restore PageReady=true.
	filesBroken := nodeAppFiles(fakeAppSpec{Version: "broken", ExitCode: 1, ExitMsg: "boom"}, map[string]blobSpec{
		"package.json":     {content: []byte(`{"name":"demo","version":"2.0.0","scripts":{"build":"echo ok"}}`)},
		"vite.config.ts":   {content: []byte(`import { holon } from "holon-ui/vite";`)},
		"page-config.json": {content: pageCfg},
		"ui/App.tsx":       {content: []byte("broken-ui")},
	})
	treeB, tdB, blobsB := makeManifest(filesBroken, nil)
	hdrB := runtimecontract.SyncHeader{Tree: treeB, TreeDigest: tdB, Page: true, Mount: "/chat"}
	if code, _ := postSync(t, srv.URL, encodeSyncStream(t, hdrB, blobsB, false), ""); code != http.StatusUnprocessableEntity {
		t.Fatalf("broken sync status = %d, want 422", code)
	}
	st := getStatus(t, srv.URL)
	if !st.AppReady || !st.PageReady {
		t.Fatalf("status after 422 = %+v, want both AppReady and PageReady true", st)
	}
	if code, body := getText(t, srv.URL+"/ui"); code != http.StatusOK || body != "page:v1-ui" {
		t.Fatalf("GET /ui after failed sync = (%d, %q), want (200, page:v1-ui)", code, body)
	}

	// Open a real 101 Switching Protocols WebSocket upgrade to Page and keep it open across Sync 2.
	uHost := strings.TrimPrefix(srv.URL, "http://")
	conn, err := net.DialTimeout("tcp", uHost, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("GET /ws HTTP/1.1\r\nHost: " + uHost + "\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("WS upgrade status = %d, want 101", resp.StatusCode)
	}

	filesV2 := nodeAppFiles(fakeAppSpec{Version: "v2"}, map[string]blobSpec{
		"package.json":     {content: []byte(`{"name":"demo","version":"2.0.0","scripts":{"build":"echo ok"}}`)},
		"vite.config.ts":   {content: []byte(`import { holon } from "holon-ui/vite";`)},
		"page-config.json": {content: pageCfg},
		"ui/App.tsx":       {content: []byte("v2-ui")},
	})
	tree2, td2, blobs2 := makeManifest(filesV2, nil)
	hdr2 := runtimecontract.SyncHeader{Tree: tree2, TreeDigest: td2, Page: true, Mount: "/chat"}
	start := time.Now()
	if code, reply := postSync(t, srv.URL, encodeSyncStream(t, hdr2, blobs2, false), ""); code != http.StatusOK {
		t.Fatalf("sync 2 HTTP %d: %+v", code, reply)
	}
	if elapsed := time.Since(start); elapsed >= 1100*time.Millisecond {
		t.Fatalf("sync 2 stalled for %v (>= StopGrace)", elapsed)
	}
}
