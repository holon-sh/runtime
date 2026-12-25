package host

import (
	"errors"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/holon-sh/protocol/runtimecontract"
)

func TestASaveMeetsWhatToolsDidToTheOneBefore(t *testing.T) {
	const theirs = "not the app's"
	before := map[string]string{"data/a.txt": "a", "data/deep/b.txt": "b", "link": "-> data"}
	without := func(prefix string) func(files map[string]string) {
		return func(files map[string]string) {
			maps.DeleteFunc(files, func(name, _ string) bool { return strings.HasPrefix(name, prefix) })
		}
	}
	changing := func(files map[string]string) { files["data/a.txt"] = "changed" }
	same := func(map[string]string) {}
	replace := func(name string, put func(path, outside string) error) func(root, outside string) error {
		return func(root, outside string) error {
			path := filepath.Join(root, name)
			return errors.Join(os.Rename(path, filepath.Join(root, "moved")), put(path, outside))
		}
	}
	aFile := func(path, _ string) error { return os.WriteFile(path, []byte("a tool's"), 0o600) }
	aDirectory := func(path, _ string) error {
		return errors.Join(os.Mkdir(path, 0o755), os.WriteFile(filepath.Join(path, "c.txt"), []byte("a tool's"), 0o600))
	}
	aLinkInside := func(path, _ string) error { return os.Symlink("moved", path) }
	aLinkOutside := func(path, outside string) error { return os.Symlink(outside, path) }
	for _, test := range []struct {
		name string
		tool func(root, outside string) error
		save func(files map[string]string)
		want map[string]string
	}{
		{"a file it changed, which the save does not", func(root, _ string) error {
			return os.WriteFile(filepath.Join(root, "data/a.txt"), []byte("formatted"), 0o600)
		}, same, map[string]string{"data/a.txt": "formatted"}},
		{"a file it made a directory", replace("data/a.txt", aDirectory), same, map[string]string{"data/a.txt": "a"}},
		{"a directory it removed", func(root, _ string) error { return os.RemoveAll(filepath.Join(root, "data")) }, same,
			map[string]string{"data/a.txt": "a", "data/deep/b.txt": "b"}},
		{"a directory it made a file", replace("data", aFile), same, map[string]string{"data/a.txt": "a", "data/deep/b.txt": "b"}},
		{"a directory it made a file, which the save takes away", replace("data", aFile), without("data/"), map[string]string{"data": "a tool's"}},
		{"a directory it made a link", replace("data", aLinkInside), changing,
			map[string]string{"data": "a directory", "data/a.txt": "changed", "data/deep/b.txt": "b", "moved/a.txt": "a"}},
		{"a directory it made a link, which the save takes away", replace("data", aLinkInside), without("data/"),
			map[string]string{"data": "-> moved", "moved/a.txt": "a", "moved/deep/b.txt": "b"}},
		{"a directory it made a link out of the source", replace("data", aLinkOutside), changing,
			map[string]string{"data": "a directory", "data/a.txt": "changed", "data/deep/b.txt": "b"}},
		{"a directory it made a link out of the source, which the save takes away", replace("data", aLinkOutside), without("data/"), nil},
		{"a link it made a directory", replace("link", aDirectory), same, map[string]string{"link": "-> data"}},
		{"a link it made a directory, which the save takes away", replace("link", aDirectory), without("link"), map[string]string{"link/c.txt": "a tool's"}},
		{"a source directory it made refuse writes", func(root, _ string) error { return os.Chmod(root, 0o555) }, changing,
			map[string]string{"data/a.txt": "changed", "data/deep/b.txt": "b"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			held := map[string][]byte{}
			r := run(t, repository(t, held)("session"))
			files := source("one", app("before"), false)
			maps.Copy(files, before)
			r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, "uv sync\n")
			outside := t.TempDir()
			if err := errors.Join(
				os.Mkdir(filepath.Join(outside, "deep"), 0o755),
				os.WriteFile(filepath.Join(outside, "a.txt"), []byte(theirs), 0o600),
				os.WriteFile(filepath.Join(outside, "deep", "b.txt"), []byte(theirs), 0o600),
				test.tool(r.root, outside),
			); err != nil {
				t.Fatal(err)
			}
			test.save(files)
			files["server.py"] = app("after")
			if status, reply := r.send(http.MethodPost, runtimecontract.ReloadPath, reload(save(held, overlay(files)), false)); status != http.StatusOK {
				t.Fatalf("reload: %d %s", status, reply)
			}
			r.serves("after")
			for name, want := range test.want {
				if there := r.holds(name); there != want {
					t.Errorf("%s is %q, want %q", name, there, want)
				}
			}
			for _, name := range []string{"a.txt", "deep/b.txt"} {
				if there := at(filepath.Join(outside, name)); there != theirs {
					t.Errorf("%s outside the source is %q", name, there)
				}
			}
		})
	}
}

// TestAnInstallStartsFromTheSavesFiles is of an install that writes to the lockfile, as npm's does.
func TestAnInstallStartsFromTheSavesFiles(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	files := source("one", app("first"), true)
	files["package-lock.json"] = "locked\n"
	first := files["package.json"]
	for _, manifest := range []string{first, `{"dependencies":{"another":"1.0.0"}}`, first} {
		files["package.json"] = manifest
		r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, "uv sync\nnpm install\n")
		if lock := r.holds("package-lock.json"); lock != "locked\ninstalled\n" {
			t.Fatalf("installed from another lockfile than the save's: %q", lock)
		}
	}
	// A save that installs nothing leaves the lockfile to the install before it.
	files["server.py"] = app("second")
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, "")
	if lock := r.holds("package-lock.json"); lock != "locked\ninstalled\n" {
		t.Fatalf("a save without an install changed the lockfile: %q", lock)
	}
}

func TestAnOverlayThatPutsAFileBeneathItsOwnLink(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", app("running"), false))), false), http.StatusOK, "uv sync\n")
	files := source("one", app("refused"), false)
	files["link"], files["link/file"] = "-> .", ""
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusBadRequest, "")
	r.serves("running")
}

// TestASaveIsTwoRequestsToTheRegistry counts them, for each is a round trip of every save.
func TestASaveIsTwoRequestsToTheRegistry(t *testing.T) {
	held := map[string][]byte{}
	var mu sync.Mutex
	var requests []string
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		mu.Lock()
		requests = append(requests, r.Method+" "+strings.TrimPrefix(r.URL.Path, "/v2/holon/app/"))
		mu.Unlock()
		registry.ServeHTTP(w, r)
	}))
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(source("one", app("first"), false))), false), http.StatusOK, "uv sync\n")
	mu.Lock()
	requests = nil
	mu.Unlock()
	second := save(held, overlay(source("one", app("second"), false)))
	r.post(runtimecontract.ReloadPath, reload(second, false), http.StatusOK, "")
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"GET blobs/" + second, "PUT manifests/session"}; !slices.Equal(requests, want) {
		t.Fatalf("requests %q, want %q", requests, want)
	}
}

func TestAnImageIsOfItsBuildAlone(t *testing.T) {
	held := map[string][]byte{}
	runtimeImage(t, held)
	broken := filepath.Join(t.TempDir(), "broken")
	t.Setenv("BROKEN", broken)
	if err := os.WriteFile(broken, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	r := run(t, repository(t, held)("session"))
	files := source("one", app("built"), true)
	files["page"] = "if test -e $BROKEN; then echo half > dist/half.html; exit 1; fi"
	built := save(held, overlay(files))
	asked := runtimecontract.Build{Page: true, Freeze: &runtimecontract.Freeze{}, Run: []string{"sh", "-c", "echo ran > ran; ls node_modules"}}
	steps := "uv sync --locked --no-dev\nnpm install\nnpm run build\n"
	r.post(runtimecontract.BuildPath, build(built, asked), http.StatusInternalServerError, steps)
	if err := os.Remove(broken); err != nil {
		t.Fatal(err)
	}
	reply := r.post(runtimecontract.BuildPath, build(built, asked), http.StatusOK, "")
	if reply.Ran == nil || reply.Ran.ExitCode == 0 {
		t.Fatalf("the command ran beside what the image lacks: %+v", reply.Ran)
	}
	_, _, layers, _ := frozen(t, r, held, reply.Image)
	for _, name := range []string{"/dist/half.html", "/ran", "/node_modules/"} {
		if slices.Contains(slices.Concat(layers...), name) {
			t.Errorf("the image holds %s", name)
		}
	}
	if !slices.Contains(layers[1], "/dist/index.html") {
		t.Errorf("the image lacks its page: %q", layers[1])
	}
	// What the freeze removed is installed again for whoever builds next.
	if again := r.post(runtimecontract.BuildPath, build(built, runtimecontract.Build{Run: asked.Run}), http.StatusOK, ""); again.Ran == nil || again.Ran.ExitCode != 0 {
		t.Fatalf("after a freeze: %+v", again.Ran)
	}
}

func TestAProjectThatStartsFromABinary(t *testing.T) {
	held := map[string][]byte{}
	runtimeImage(t, held)
	r := run(t, repository(t, held)("session"))
	files := map[string]string{"go.mod": "module app\n", "server.go": app("first")}
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, "go build\n")
	r.serves("first")
	files["server.go"] = app("second")
	second := save(held, overlay(files))
	r.post(runtimecontract.ReloadPath, reload(second, false), http.StatusOK, "go build\n")
	r.serves("second")
	reply := r.post(runtimecontract.BuildPath, build(second, runtimecontract.Build{Freeze: &runtimecontract.Freeze{}}), http.StatusOK, "")
	_, image, layers, _ := frozen(t, r, held, reply.Image)
	if !slices.Equal(image.Config.Entrypoint, []string{"tini", "-g", "--", ".holon/server"}) || !slices.Contains(layers[1], "/.holon/server") {
		t.Fatalf("image %q, layer %q", image.Config.Entrypoint, layers[1])
	}
}

// TestStagedOverlaysAreBounded is of more requests than the volume has room for, on a registry that sends nothing.
func TestStagedOverlaysAreBounded(t *testing.T) {
	held := map[string][]byte{}
	sends := make(chan struct{})
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if strings.Contains(r.URL.Path, "/blobs/sha256:") {
			<-sends
		}
		registry.ServeHTTP(w, r)
	}))
	saved := reload(save(held, overlay(source("one", app("served"), false))), false)
	replies := make(chan string)
	for range 8 {
		go func() { replies <- r.ask(t.Context(), runtimecontract.ReloadPath, saved) }()
	}
	r.wait("the first overlays to be staged", func() bool { return len(r.staged()) == 4 })
	time.Sleep(200 * time.Millisecond)
	if staged := r.staged(); len(staged) != 4 {
		t.Errorf("%d overlays are staged at once", len(staged))
	}
	close(sends)
	for range 8 {
		if reply := <-replies; !strings.HasPrefix(reply, "200 ") {
			t.Errorf("answered %q", reply)
		}
	}
	r.serves("served")
}
