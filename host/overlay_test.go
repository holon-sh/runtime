package host

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol/recipe"
	"github.com/holon-sh/protocol/runtimecontract"
	"github.com/opencontainers/go-digest"
)

func TestASaveMeetsWhatToolsDidToTheOneBefore(t *testing.T) {
	before := map[string]string{"data/a.txt": "a", "data/deep/b.txt": "b", "link": "-> data"}
	without := func(prefix string) func(files map[string]string) {
		return func(files map[string]string) {
			maps.DeleteFunc(files, func(name, _ string) bool { return strings.HasPrefix(name, prefix) })
		}
	}
	changing := func(files map[string]string) { files["data/a.txt"] = "changed" }
	same := func(map[string]string) {}
	replace := func(name string, put func(path string) error) func(root string) error {
		return func(root string) error {
			path := filepath.Join(root, name)
			return errors.Join(os.Rename(path, filepath.Join(root, "moved")), put(path))
		}
	}
	aFile := func(path string) error { return os.WriteFile(path, []byte("a tool's"), 0o600) }
	aDirectory := func(path string) error {
		return errors.Join(os.Mkdir(path, 0o755), os.WriteFile(filepath.Join(path, "c.txt"), []byte("a tool's"), 0o600))
	}
	aLink := func(path string) error { return os.Symlink("moved", path) }
	for _, test := range []struct {
		name   string
		tool   func(root string) error
		save   func(files map[string]string)
		want   map[string]string
		output string
	}{
		{"a file it changed, which the save does not", func(root string) error {
			return os.WriteFile(filepath.Join(root, "data/a.txt"), []byte("formatted"), 0o600)
		}, same, map[string]string{"data/a.txt": "formatted"}, ""},
		{"a file it made a directory", replace("data/a.txt", aDirectory), same, map[string]string{"data/a.txt": "a"}, ""},
		{"a directory it removed", func(root string) error { return os.RemoveAll(filepath.Join(root, "data")) }, same,
			map[string]string{"data/a.txt": "a", "data/deep/b.txt": "b"}, ""},
		{"a directory it made a file", replace("data", aFile), same, map[string]string{"data/a.txt": "a", "data/deep/b.txt": "b"}, ""},
		{"a directory it made a file, which the save takes away", replace("data", aFile), without("data/"), map[string]string{"data": "a tool's"}, ""},
		{"a directory it made a link", replace("data", aLink), changing,
			map[string]string{"data": "a directory", "data/a.txt": "changed", "data/deep/b.txt": "b", "moved/a.txt": "a"}, ""},
		{"a directory it made a link, which the save takes away", replace("data", aLink), without("data/"),
			map[string]string{"data": "-> moved", "moved/a.txt": "a", "moved/deep/b.txt": "b"}, ""},
		{"a link it made a directory", replace("link", aDirectory), same, map[string]string{"link": "-> data"}, ""},
		{"a source directory it made refuse writes", func(root string) error { return os.Chmod(root, 0o555) }, changing,
			map[string]string{"data/a.txt": "changed", "data/deep/b.txt": "b"}, "uv sync\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			held := map[string][]byte{}
			r := run(t, repository(t, held)("session"))
			files := source("one", app("before"), false)
			maps.Copy(files, before)
			r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, "uv sync\n")
			if err := test.tool(r.root); err != nil {
				t.Fatal(err)
			}
			test.save(files)
			files["server.py"] = app("after")
			r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, test.output)
			r.serves("after")
			for name, want := range test.want {
				if there := r.holds(name); there != want {
					t.Errorf("%s is %q, want %q", name, there, want)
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
	files["package-lock.json"], files["link"] = "locked\n", "-> server.py"
	first := files["package.json"]
	for _, manifest := range []string{first, `{"dependencies":{"another":"1.0.0"}}`, first} {
		files["package.json"] = manifest
		r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, "uv sync\nnpm install\n")
		if lock := r.holds("package-lock.json"); lock != "locked\ninstalled\n" {
			t.Fatalf("installed from another lockfile than the save's: %q", lock)
		}
		if link := r.holds("link"); link != "-> server.py" {
			t.Fatalf("link %q", link)
		}
	}
	// A save that installs nothing leaves the lockfile to the install before it.
	files["server.py"] = app("second")
	r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, "")
	if lock := r.holds("package-lock.json"); lock != "locked\ninstalled\n" {
		t.Fatalf("a save without an install changed the lockfile: %q", lock)
	}
}

// TestAnInstallFollowsTheLinksAmongItsInputs is of links that a project may hold wherever they point: what one points
// to in the project decides the install, and otherwise its target alone does.
func TestAnInstallFollowsTheLinksAmongItsInputs(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	files := source("one", app("linked"), false)
	files[".nvmrc"], files[".python-version"], files["docs/requirements.txt"], files["pins.txt"] = "-> ../.nvmrc", "-> docs", "-> ../pins.txt", "a"
	for _, change := range []struct{ name, content, output string }{
		{"notes", "first", "uv sync\n"},
		{"notes", "second", ""},
		{"pins.txt", "b", "uv sync\n"},
		{".nvmrc", "-> ../../.nvmrc", "uv sync\n"},
	} {
		files[change.name] = change.content
		r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, change.output)
	}
}

// TestASaveOverABase is of overlays that lie over another, each of which must leave the pod with what a whole overlay of
// the same files leaves it with.
func TestASaveOverABase(t *testing.T) {
	type files = map[string]string
	tests := []struct {
		name               string
		base, delta, whole files
	}{
		{"nothing changed", files{"a": "a", "run": "#!/bin/sh", "link": "-> a", "empty/": ""}, nil, files{"a": "a", "run": "#!/bin/sh", "link": "-> a", "empty/": ""}},
		{"files changed, came and went", files{"a": "1", "b": "1", "in/c": "1"}, files{"a": "2", "in/.wh.c": "", "in/d": "2"}, files{"a": "2", "b": "1", "in/d": "2"}},
		{"a file became executable", files{"run": "echo"}, files{"run": "#!/bin/sh"}, files{"run": "#!/bin/sh"}},
		{"a directory lost its last file", files{"in/deep/a": "a", "b": "b"}, files{"in/deep/.wh.a": ""}, files{"b": "b"}},
		{"a directory that has an entry did", files{"in/": "", "in/a": "a"}, files{"in/.wh.a": ""}, files{"in/": ""}},
		{"a directory that has an entry got a file", files{"in/": "", "in/a": "a"}, files{"in/b": "b"}, files{"in/": "", "in/a": "a", "in/b": "b"}},
		{"a directory got an entry", files{"in/a": "a"}, files{"in/": ""}, files{"in/": "", "in/a": "a"}},
		{"a directory went", files{"in/": "", "in/a": "a", "in/deep/": "", "in/deep/b": "b", "in-out": "c"}, files{".wh.in": ""}, files{"in-out": "c"}},
		{"a directory went and another came", files{"in/": "", "in/a": "a", "in/deep/b": "b"}, files{".wh.in": "", "in/c": "c"}, files{"in/c": "c"}},
		{"a file replaced a directory", files{"in/": "", "in/deep/a": "a"}, files{"in": "a file"}, files{"in": "a file"}},
		{"with a whiteout for what was in it", files{"in/": "", "in/deep/a": "a"}, files{"in": "a file", "in/deep/.wh.a": ""}, files{"in": "a file"}},
		{"with a whiteout for the directory", files{"in/": "", "in/deep/a": "a"}, files{"in": "a file", ".wh.in": ""}, files{"in": "a file"}},
		{"a directory replaced a file", files{"in": "a file"}, files{"in/": "", "in/a": "a"}, files{"in/": "", "in/a": "a"}},
		{"with no entry", files{"in": "a file"}, files{"in/a": "a"}, files{"in/a": "a"}},
		{"with a whiteout for the file", files{"in": "a file"}, files{".wh.in": "", "in/a": "a"}, files{"in/a": "a"}},
		{"a link replaced a directory", files{"in/a": "a", "to/a": "b"}, files{"in": "-> to"}, files{"in": "-> to", "to/a": "b"}},
		{"a directory replaced a link", files{"in": "-> to", "to/a": "a"}, files{"in/a": "b"}, files{"in/a": "b", "to/a": "a"}},
		{"a file went and came again", files{"a": "1"}, files{".wh.a": "", "a": "2"}, files{"a": "2"}},
		{"what went was not there", files{"a": "a"}, files{".wh.b": "", "in/.wh.c": "", "a/.wh.d": "", ".wh.": "", ".wh..": "", ".wh...": ""}, files{"a": "a"}},
		{"a file is named as a whiteout is", files{"a": "a", ".wh.a": "a file", ".wh.b": "b"}, files{".wh..wh.b": ""}, files{"a": "a", ".wh.a": "a file"}},
	}
	project := source("one", app("running"), false)
	base, delta, whole := maps.Clone(project), files{".wh.went": ""}, maps.Clone(project)
	base["went"] = ""
	for _, test := range tests {
		// Each case has a directory of its own.
		put := func(all, own files) {
			for name, content := range own {
				all[test.name+"/"+name] = content
			}
		}
		put(base, test.base)
		put(delta, test.delta)
		put(whole, test.whole)
	}
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	// tree returns what the pod holds once it has run asked, from a source directory with nothing of the cases.
	tree := func(asked []byte) files {
		t.Helper()
		for _, request := range [][]byte{reload(save(held, overlay(project)), false), asked} {
			if status, reply := r.send(http.MethodPost, runtimecontract.ReloadPath, request); status != http.StatusOK {
				t.Fatalf("reload: %d %s", status, reply)
			}
		}
		there := files{}
		if err := filepath.WalkDir(r.root, func(path string, _ fs.DirEntry, err error) error {
			info, statErr := os.Lstat(path)
			if err = errors.Join(err, statErr); err == nil {
				name, _ := filepath.Rel(r.root, path)
				there[name] = info.Mode().String() + " " + at(path)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		// These two differ each time that the app starts and that uv runs.
		delete(there, "pid")
		delete(there, ".venv/stamped")
		return there
	}
	want := tree(reload(save(held, overlay(whole)), false))
	for name, content := range whole {
		mode := "-rw-r--r-- "
		switch {
		case strings.HasSuffix(name, "/"):
			mode, content = "drwxr--r-- ", "a directory"
		case strings.HasPrefix(content, "-> "):
			mode = "Lrwxrwxrwx "
		case strings.HasPrefix(content, "#!"):
			mode = "-rwxr-xr-x "
		}
		if there := want[filepath.Clean(name)]; there != mode+content {
			t.Errorf("the whole overlay: %s is %q, want %q", name, there, mode+content)
		}
	}
	backwards := slices.Sorted(maps.Keys(delta))
	slices.Reverse(backwards)
	for order, source := range map[string][]byte{"in order": overlay(delta), "backwards": pack(delta, backwards)} {
		got := tree(over(save(held, source), save(held, overlay(base))))
		for name := range want {
			if _, held := got[name]; !held {
				t.Errorf("%s: %s is missing, want %q", order, name, want[name])
			}
		}
		for name, there := range got {
			if there != want[name] {
				t.Errorf("%s: %s is %q, want %q", order, name, there, want[name])
			}
		}
	}
}

// TestAPodKeepsOneBase counts what the pod asks of the registry, for each request is a round trip of every save. A base is
// as large as the source, and most saves lie over the one that the save before lay over.
func TestAPodKeepsOneBase(t *testing.T) {
	held := map[string][]byte{}
	var mu sync.Mutex
	var requests []string
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		mu.Lock()
		requests = append(requests, r.Method+" "+strings.TrimPrefix(r.URL.Path, "/v2/holon/app/"))
		mu.Unlock()
		registry.ServeHTTP(w, r)
	}))
	files := source("one", app("base"), true)
	files["package-lock.json"], files["data"] = "locked\n", "first"
	first := save(held, overlay(files))
	files["data"] = "second"
	second := save(held, overlay(files))
	r.post(runtimecontract.ReloadPath, reload(first, false), http.StatusOK, "uv sync\nnpm install\n")
	for i, step := range []struct {
		what    string
		base    string
		fetches bool
		data    string
	}{
		{"the first save over a base", first, true, "first"},
		{"the next", first, false, "first"},
		{"a whole one", "", false, "second"},
		{"one over the base from before it", first, false, "first"},
		{"one over another base", second, true, "second"},
		{"the next over that", second, false, "second"},
		{"one over the first base again", first, true, "first"},
	} {
		// Each installs, and npm writes to the lockfile that the save brought.
		says := fmt.Sprint("save ", i)
		delta := map[string]string{"server.py": app(says), "package.json": fmt.Sprintf(`{"version":"%d"}`, i)}
		if step.base == "" {
			whole := maps.Clone(files)
			maps.Copy(whole, delta)
			delta = whole
		}
		saved := save(held, overlay(delta))
		mu.Lock()
		requests = nil
		mu.Unlock()
		r.post(runtimecontract.ReloadPath, over(saved, step.base), http.StatusOK, "uv sync\nnpm install\n")
		want := []string{"GET blobs/" + saved}
		if step.fetches {
			want = append(want, "GET blobs/"+step.base)
		}
		want = append(want, "PUT manifests/session")
		mu.Lock()
		if !slices.Equal(requests, want) {
			t.Errorf("%s: requests %q, want %q", step.what, requests, want)
		}
		mu.Unlock()
		r.serves(says)
		if data, lock := r.holds("data"), r.holds("package-lock.json"); data != step.data || lock != "locked\ninstalled\n" {
			t.Errorf("%s: data %q, the lockfile %q", step.what, data, lock)
		}
		if kept := r.staged(); len(kept) != 1 {
			t.Errorf("%s: the pod keeps %q", step.what, kept)
		}
		// The same save asked for again is no work.
		app := r.pid()
		r.post(runtimecontract.ReloadPath, over(saved, step.base), http.StatusOK, "")
		if r.pid() != app {
			t.Errorf("%s was started again", step.what)
		}
	}
}

// TestARegistryThatDoesNotAnswerAPush is of a registry that leaves the pod waiting, which other requests then wait for too.
func TestARegistryThatDoesNotAnswerAPush(t *testing.T) {
	limit := recordLimit
	recordLimit = time.Second
	t.Cleanup(func() { recordLimit = limit })
	held := map[string][]byte{}
	var hangs atomic.Bool
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if hangs.Load() && r.Method == http.MethodPost {
			<-r.Context().Done()
			return
		}
		registry.ServeHTTP(w, r)
	}))
	first, second := overlay(source("one", app("first"), false)), overlay(source("one", app("second"), false))
	r.post(runtimecontract.ReloadPath, carrying(first, runtimecontract.Reload{}), http.StatusOK, "uv sync\n")
	pid := r.pid()
	hangs.Store(true)
	r.within(10*time.Second, func() {
		r.post(runtimecontract.ReloadPath, carrying(second, runtimecontract.Reload{}), http.StatusBadGateway, "")
	})
	if r.serves("first"); r.pid() != pid {
		t.Error("a save that the registry did not open an upload for replaced the app")
	}
	hangs.Store(false)
	r.post(runtimecontract.ReloadPath, carrying(second, runtimecontract.Reload{}), http.StatusOK, "")
	r.serves("second")
}

// TestAPageOfASaveThatIsNotRecorded is of a session's first save, which the pod has nothing to replace with.
func TestAPageOfASaveThatIsNotRecorded(t *testing.T) {
	held := map[string][]byte{}
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if r.Method == http.MethodPut {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		registry.ServeHTTP(w, r)
	}))
	first := carrying(overlay(paged(pageServer, app("first"))), runtimecontract.Reload{Page: true, Mount: "/"})
	r.post(runtimecontract.ReloadPath, first, http.StatusBadGateway, "npm install\ngo build\nview\n")
	if status, body := r.send(http.MethodGet, "/", nil); status != http.StatusServiceUnavailable {
		t.Errorf("the page of the refused save is still there: %d %s", status, body)
	}
}

// TestReloadCarriesItsOverlay is of saves that come with their overlay. The pod runs it from the request, and the registry
// holds it by the time that the save is recorded and answered.
func TestReloadCarriesItsOverlay(t *testing.T) {
	held := map[string][]byte{}
	var mu sync.Mutex
	var requests []string
	var refuses, rejects atomic.Bool
	arrived, taken := make(chan struct{}, 100), make(chan struct{}, 100)
	record := behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		name := r.Method + " " + strings.TrimPrefix(r.URL.Path, "/v2/holon/app/")
		mu.Lock()
		requests = append(requests, name)
		mu.Unlock()
		if rejects.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if name == "PUT /upload" && refuses.Load() {
			http.Error(w, "no space", http.StatusInternalServerError)
			return
		}
		if name == "PUT /upload" {
			// The server notices that the pod gave up only once it has read the body.
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			arrived <- struct{}{}
			select {
			case <-taken:
			case <-r.Context().Done():
				return
			}
		}
		registry.ServeHTTP(w, r)
	})
	asked := func() []string {
		mu.Lock()
		defer mu.Unlock()
		defer func() { requests = nil }()
		return requests
	}
	recorded := func(what string, overlay []byte, over string) {
		t.Helper()
		named := digest.FromBytes(overlay).String()
		source, base, _ := recordedFor(held, "session")
		holding.Lock()
		defer holding.Unlock()
		if source != named || base != over || !bytes.Equal(held["blobs/"+named], overlay) {
			t.Errorf("%s: the pod recorded %s over %q, want %s over %q", what, source, base, named, over)
		}
	}
	r := run(t, record)
	files := source("one", app("first"), false)
	files["data"] = "of the base"
	whole := overlay(files)
	base := digest.FromBytes(whole).String()
	taken <- struct{}{}
	taken <- struct{}{} // the empty configuration, which an app's first save brings
	r.post(runtimecontract.ReloadPath, carrying(whole, runtimecontract.Reload{}), http.StatusOK, "uv sync\n")
	r.serves("first")
	recorded("a whole overlay", whole, "")
	if got := asked(); slices.ContainsFunc(got, func(request string) bool { return strings.HasPrefix(request, "GET blobs/") }) {
		t.Errorf("the pod fetched what the request brought: %q", got)
	}
	r.post(runtimecontract.ReloadPath, carrying(whole, runtimecontract.Reload{}), http.StatusOK, "")
	if got := asked(); len(got) != 0 {
		t.Errorf("a save that already runs asked the registry for %q", got)
	}

	// The registry has yet to take the overlay when the app it holds runs. The save is answered once it is recorded.
	<-arrived
	<-arrived
	second := overlay(map[string]string{"server.py": app("second")})
	saved := make(chan string, 1)
	go func() {
		saved <- r.ask(t.Context(), runtimecontract.ReloadPath, carrying(second, runtimecontract.Reload{Base: base}))
	}()
	<-arrived
	r.poll("second")
	if source, _, _ := recordedFor(held, "session"); source != base {
		t.Errorf("the pod recorded %s, which the registry does not hold", source)
	}
	select {
	case early := <-saved:
		t.Errorf("answered before the save was recorded: %s", early)
	case <-time.After(200 * time.Millisecond):
	}
	taken <- struct{}{}
	if reply := <-saved; !strings.HasPrefix(reply, "200 ") {
		t.Errorf("the save: %s", reply)
	}
	recorded("one over a base", second, base)
	if got, want := asked(), []string{"GET blobs/" + base, "POST blobs/uploads/", "PUT /upload", "PUT manifests/session"}; !slices.Equal(got, want) {
		t.Errorf("one over a base: requests %q, want %q", got, want)
	}

	// None of these is a save, so the app goes on and the registry hears of none.
	refused := func(overlay []byte) []byte { return carrying(overlay, runtimecontract.Reload{}) }
	third := overlay(map[string]string{"server.py": app("third")})
	for name, request := range map[string]struct {
		body   []byte
		status int
	}{
		"an overlay that is not the one named": {bytes.Replace(carrying(third, runtimecontract.Reload{Base: base}),
			[]byte(digest.FromBytes(third)), []byte(digest.FromBytes(second)), 1), http.StatusBadRequest},
		"an overlay over the limit":        {refused(make([]byte, runtimecontract.MaxReloadOverlay+1)), http.StatusBadRequest},
		"an archive cut short":             {refused(whole[:len(whole)/2]), http.StatusBadRequest},
		"no archive":                       {refused([]byte("text")), http.StatusBadRequest},
		"a path outside the directory":     {refused(overlay(map[string]string{"../escaped": ""})), http.StatusBadRequest},
		"a file where the toolchains live": {refused(overlay(map[string]string{".toolchain/mine": "", "pyproject.toml": "", "uv.lock": "", "server.py": ""})), http.StatusBadRequest},
		"a project with no recipe":         {refused(overlay(map[string]string{"server.py": ""})), http.StatusBadRequest},
	} {
		r.post(runtimecontract.ReloadPath, request.body, request.status, "")
		if got, left := asked(), r.staged(); len(got) != 0 || len(left) != 1 {
			t.Errorf("%s: requests %q, and the pod keeps %q", name, got, left)
		}
		r.serves("second")
	}
	missing := "sha256:" + strings.Repeat("0", 64)
	r.post(runtimecontract.ReloadPath, carrying(third, runtimecontract.Reload{Base: missing}), http.StatusNotFound, "")
	if got := asked(); !slices.Equal(got, []string{"GET blobs/" + missing}) {
		t.Errorf("over a base that is gone: requests %q", got)
	}

	// Nothing of a save runs before the registry has taken the request's token, so the app is not even stopped for it.
	rejects.Store(true)
	pid := r.pid()
	for name, request := range map[string][]byte{
		"whole":                            refused(overlay(source("one", app("third"), false))),
		"over the base that the pod keeps": carrying(third, runtimecontract.Reload{Base: base}),
	} {
		if reply := r.post(runtimecontract.ReloadPath, request, http.StatusBadGateway, ""); !strings.HasPrefix(reply.Error, "record the save: ") {
			t.Errorf("a token that the registry rejects, %s: %+v", name, reply)
		}
		if got := asked(); r.pid() != pid || !slices.Equal(got, []string{"POST blobs/uploads/"}) {
			t.Fatalf("a token that the registry rejects, %s: another app runs, or requests %q", name, got)
		}
		r.serves("second")
	}
	rejects.Store(false)

	// A save that the registry does not take has failed, whether or not its app runs, and so has one whose app does not
	// start, whether or not the registry took it. The pod returns to the one before.
	refuses.Store(true)
	if reply := r.post(runtimecontract.ReloadPath, carrying(third, runtimecontract.Reload{Base: base}), http.StatusBadGateway, ""); !strings.HasPrefix(reply.Error, "record the save: ") {
		t.Errorf("a push that fails: %+v", reply)
	}
	r.poll("second")
	recorded("after a push that fails", second, base)
	refuses.Store(false)
	broken := overlay(map[string]string{"server.py": "raise SystemExit(4)"})
	r.post(runtimecontract.ReloadPath, carrying(broken, runtimecontract.Reload{Base: base}), http.StatusInternalServerError, "")
	r.poll("second")
	recorded("after an app that does not start", second, base)

	// A pod that takes this one's place at once has the save that was answered last, and need not have its base.
	taken <- struct{}{}
	r.post(runtimecontract.ReloadPath, carrying(third, runtimecontract.Reload{Base: base}), http.StatusOK, "")
	r.stop()
	<-r.exited
	r = run(t, record)
	r.poll("third")
	if data := r.holds("data"); data != "of the base" {
		t.Errorf("the next pod has %q of the base", data)
	}
	recorded("the next pod", third, base)
}

// TestSavesOverDifferentBases is of saves that come at once, though the pod keeps one base.
func TestSavesOverDifferentBases(t *testing.T) {
	held := map[string][]byte{}
	files := source("one", app("base"), false)
	for i := range 100 {
		files[fmt.Sprintf("docs/%d.md", i)] = "text"
	}
	bases := map[string]string{}
	for _, name := range []string{"one", "two", "late"} {
		files["base"] = name
		bases[name] = save(held, overlay(files))
	}
	r := run(t, behind(t, repository(t, held)("session"), func(w http.ResponseWriter, r *http.Request, registry http.Handler) {
		if strings.HasSuffix(r.URL.Path, bases["late"]) {
			<-r.Context().Done()
			return
		}
		registry.ServeHTTP(w, r)
	}))
	saves := func(base, n string) []byte { return over(save(held, overlay(map[string]string{"n": n})), bases[base]) }
	r.post(runtimecontract.ReloadPath, saves("one", "first"), http.StatusOK, "uv sync\n")

	// One whose base does not arrive holds up none over another.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go r.ask(ctx, runtimecontract.ReloadPath, saves("late", ""))
	r.wait("the fetch of the late base", func() bool { return len(r.staged()) == 3 })
	for _, base := range []string{"two", "one"} {
		meanwhile, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		if reply := r.ask(meanwhile, runtimecontract.ReloadPath, saves(base, "second")); !strings.HasPrefix(reply, "200 ") {
			t.Errorf("over base %s: %q", base, reply)
		}
		cancel()
	}
	cancel()
	r.wait("one base to be all that is there", func() bool { return len(r.staged()) == 1 })

	// One that still copies from the kept base when another takes its place gets all of it. A pipe in the place of a file
	// has the copy wait there.
	pipe := filepath.Join(r.staged()[0], "docs", "0.md")
	if err := errors.Join(os.Remove(pipe), syscall.Mkfifo(pipe, 0o600)); err != nil {
		t.Fatal(err)
	}
	replies := make(chan string)
	go func() { replies <- r.ask(t.Context(), runtimecontract.ReloadPath, saves("one", "third")) }()
	var writer *os.File
	r.wait("the copy to reach the pipe", func() bool {
		var err error
		writer, err = os.OpenFile(pipe, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		return err == nil
	})
	go func() { replies <- r.ask(t.Context(), runtimecontract.ReloadPath, saves("two", "third")) }()
	time.Sleep(300 * time.Millisecond)
	_, _ = writer.WriteString("text")
	_ = writer.Close()
	for range 2 {
		if reply := <-replies; !strings.HasPrefix(reply, "200 ") {
			t.Errorf("answered %q", reply)
		}
	}
	if kept := r.staged(); len(kept) != 1 {
		t.Errorf("the pod keeps %q", kept)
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

// TestABuildGoesOnFromTheInstallBeforeIt is of the two requests of a deployment, where the second installs again unless
// that would come to the same.
func TestABuildGoesOnFromTheInstallBeforeIt(t *testing.T) {
	for _, test := range []struct {
		name string
		// run is the first build's command, and next what the second's overlay changes.
		run      string
		next     func(files map[string]string)
		installs string
		want     []string
		unwanted []string
	}{
		{"what the first ran made things", "mkdir -p lib/cache .venv/__pycache__ made; echo x > made/x; echo x > lib/cache/x; ln -s made link", nil,
			"x\n", []string{"/lib/tool"}, []string{"/made/", "/made/x", "/lib/cache/", "/.venv/__pycache__/", "/link"}},
		{"the CLI packed other files of its own", "true", func(files map[string]string) {
			delete(files, ".holon/check.json")
			files["generated/holon-ui/client.ts"], files["holon/client.py"] = "", "newer"
		}, "x\n", []string{"/generated/holon-ui/client.ts", "/holon/client.py"}, []string{"/.holon/", "/.holon/check.json"}},
		{"a file of the project differs", "true", func(files map[string]string) { files["VERSION"] = "2" }, "x\nx\n", []string{"/VERSION"}, nil},
		{"the project has another file", "true", func(files map[string]string) { files["generated/own.ts"] = "" }, "x\nx\n", []string{"/generated/own.ts"}, nil},
		{"the project lacks a file", "true", func(files map[string]string) { delete(files, "VERSION") }, "x\nx\n", nil, []string{"/VERSION"}},
		{"the first's command wrote to what the install left and set its time back", "touch -r lib/tool ../time; printf loot > lib/tool; touch -r ../time lib/tool", nil, "x\nx\n", nil, nil},
		{"it removed something", "rm lib/tool", nil, "x\nx\n", []string{"/lib/tool"}, nil},
		{"it changed a mode", "chmod 700 lib", nil, "x\nx\n", nil, nil},
		{"it changed the project", "echo 2 > VERSION", nil, "x\nx\n", nil, nil},
		{"it put a link in the place of a directory", "mv lib moved; ln -s moved lib", nil, "x\nx\n", []string{"/lib/", "/lib/tool"}, []string{"/moved/"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			installs := filepath.Join(t.TempDir(), "installs")
			t.Setenv("INSTALLS", installs)
			held := map[string][]byte{}
			runtimeImage(t, held)
			r := run(t, repository(t, held)("session"))
			files := source("#!/bin/sh\necho x >> $INSTALLS\n", app("built"), false)
			files["VERSION"], files[".holon/check.json"], files["holon/client.py"] = "1", "{}", "older"
			first := r.post(runtimecontract.BuildPath, build(save(held, overlay(files)), runtimecontract.Build{Run: []string{"sh", "-c", test.run}}), http.StatusOK, "")
			if first.Ran == nil || first.Ran.ExitCode != 0 {
				t.Fatalf("%+v", first.Ran)
			}
			if test.next != nil {
				test.next(files)
			}
			second := r.post(runtimecontract.BuildPath, build(save(held, overlay(files)), runtimecontract.Build{Freeze: &runtimecontract.Freeze{}, Run: []string{"cat", "lib/tool", "VERSION"}}), http.StatusOK, "")
			if ran := at(installs); ran != test.installs {
				t.Errorf("installs %q, want %q", ran, test.installs)
			}
			if want := "tool" + files["VERSION"]; second.Ran == nil || second.Ran.Stdout != want {
				t.Errorf("%+v, want %s", second.Ran, want)
			}
			_, _, layers, _ := frozen(t, r, held, second.Image)
			names := slices.Concat(layers...)
			for _, name := range test.want {
				if !slices.Contains(names, name) {
					t.Errorf("the image lacks %s", name)
				}
			}
			for _, name := range test.unwanted {
				if slices.Contains(names, name) {
					t.Errorf("the image holds %s", name)
				}
			}
		})
	}
}

func TestABuildAfterOneThatFailedInstallsAgain(t *testing.T) {
	installs := filepath.Join(t.TempDir(), "installs")
	t.Setenv("INSTALLS", installs)
	held := map[string][]byte{}
	r := run(t, repository(t, held)("session"))
	built := save(held, overlay(source("#!/bin/sh\necho x >> $INSTALLS\n", app("built"), false)))
	r.post(runtimecontract.BuildPath, build(built, runtimecontract.Build{Run: []string{"no-such-command"}}), http.StatusInternalServerError, "")
	r.post(runtimecontract.BuildPath, build(built, runtimecontract.Build{}), http.StatusOK, "")
	if ran := at(installs); ran != "x\nx\n" {
		t.Fatalf("installs %q", ran)
	}
}

// TestAnInstallSeesTheProjectAlone is of installs that look at the whole directory, as a script of the project's does, or
// a Python build that finds its packages there: what the CLI generated is there for the steps after them alone.
func TestAnInstallSeesTheProjectAlone(t *testing.T) {
	const lock = "#!/bin/sh\nls -d .holon holon generated generated/* >> $SEEN 2> /dev/null\necho installed >> $SEEN\n"
	for _, test := range []struct{ name, own, seen string }{
		{"which has nothing beside what the CLI generates", "own.ts", "installed\n"},
		{"which has", "generated/own.ts", "generated\ngenerated/own.ts\ninstalled\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			seen := filepath.Join(t.TempDir(), "seen")
			t.Setenv("SEEN", seen)
			held := map[string][]byte{}
			files := source(lock, app("one"), false)
			files["package.json"], files[test.own] = `{"scripts":{"postinstall":"generate"}}`, ""
			files[".holon/check.json"], files["generated/holon-ui/client.ts"], files["holon/client.py"] = "{}", "page", "server"
			list := []string{"cat", ".holon/check.json", "generated/holon-ui/client.ts", "holon/client.py"}
			sees := func(when, want string) {
				t.Helper()
				if saw := at(seen); saw != want {
					t.Errorf("%s: an install saw %q, want %q", when, saw, want)
				}
				_ = os.Remove(seen)
			}

			r := run(t, repository(t, held)("session"))
			if ran := r.post(runtimecontract.BuildPath, build(save(held, overlay(files)), runtimecontract.Build{Run: list}), http.StatusOK, "").Ran; ran == nil || ran.Stdout != "{}pageserver" {
				t.Errorf("the build's command: %+v", ran)
			}
			sees("a build", test.seen)
			r.post(runtimecontract.BuildPath, build(save(held, overlay(files)), runtimecontract.Build{}), http.StatusOK, "")
			sees("the next, which goes on from it", "nothing")
			for _, says := range []string{"two", "three"} {
				files["server.py"] = app(says)
				r.post(runtimecontract.ReloadPath, reload(save(held, overlay(files)), false), http.StatusOK, "uv sync\nnpm install\n")
				sees("a save", test.seen)
				if client := r.holds("holon/client.py"); client != "server" {
					t.Errorf("after a save, holon/client.py is %q", client)
				}
				// What the app's tools make there is gone for the next install too.
				if err := os.WriteFile(filepath.Join(r.root, ".holon", "made"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// TestAChangeRightAfterAnInstallShows is of a write so soon after the scan that, on a volume with a coarse clock, the
// file's change time is what it was.
func TestAChangeRightAfterAnInstallShows(t *testing.T) {
	s := &supervisor{root: filepath.Join(t.TempDir(), "source")}
	path := filepath.Join(s.root, "file")
	if err := errors.Join(os.Mkdir(s.beside(), 0o700), os.Mkdir(s.root, 0o700)); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if err := os.WriteFile(path, []byte("tool"), 0o600); err != nil {
			t.Fatal(err)
		}
		s.held.left = s.scan()
		if !s.resume(nil) {
			t.Fatalf("%d: what did not change is taken for changed", i)
		}
		if err := os.WriteFile(path, []byte("loot"), 0o600); err != nil {
			t.Fatal(err)
		}
		if s.resume(nil) {
			t.Fatalf("%d: a change was missed", i)
		}
	}
}

// full is a registry whose blob ends in the error that a write to a full volume gives. Filling a volume takes root.
type full struct{}

func (f full) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{Request: r, StatusCode: http.StatusOK, Header: http.Header{}, ContentLength: 1 << 20, Body: io.NopCloser(f)}, nil
}

func (f full) Read([]byte) (int, error) { return 0, syscall.ENOSPC }

func TestAFullVolumeIsNotTheSavesFault(t *testing.T) {
	s := &supervisor{root: filepath.Join(t.TempDir(), "source"), client: &http.Client{Transport: full{}}}
	if err := os.Mkdir(s.beside(), 0o700); err != nil {
		t.Fatal(err)
	}
	record := runtimecontract.OverlayRecord{Registry: "https://registry.example", Repository: "holon/app", Tag: "session", Token: "pull"}
	_, err := s.stage(t.Context(), s.repository(record, record.Repository, ""), runtimecontract.Reload{Source: "sha256:" + strings.Repeat("0", 64)}, nil, recipe.Development)
	if !errors.Is(err, errUnusable) || status(err) != http.StatusInternalServerError {
		t.Fatalf("status %d: %v", status(err), err)
	}
	if left, _ := os.ReadDir(s.beside()); len(left) != 0 {
		t.Fatalf("left what it staged: %v", left)
	}
}
