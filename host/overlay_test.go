package host

import (
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/holon-sh/protocol/recipe"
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
		{"the first's command wrote to what the install left", "printf loot > lib/tool", nil, "x\nx\n", nil, nil},
		{"and set its time back", "touch -r lib/tool ../time; printf loot > lib/tool; touch -r ../time lib/tool", nil, "x\nx\n", nil, nil},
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
			project := source(lock, app("one"), false)
			project["package.json"], project[test.own] = `{"scripts":{"postinstall":"generate"}}`, ""
			whole := maps.Clone(project)
			whole[".holon/check.json"], whole["generated/holon-ui/client.ts"], whole["holon/client.py"] = "{}", "page", "server"
			list := []string{"cat", ".holon/check.json", "generated/holon-ui/client.ts", "holon/client.py"}
			sees := func(when, want string) {
				t.Helper()
				if saw := at(seen); saw != want {
					t.Errorf("%s: an install saw %q, want %q", when, saw, want)
				}
				_ = os.Remove(seen)
			}

			deploy := run(t, repository(t, held)("deploy"))
			deploy.post(runtimecontract.BuildPath, build(save(held, overlay(project)), runtimecontract.Build{}), http.StatusOK, "")
			sees("a deployment's first build", test.seen)
			second := runtimecontract.Build{Run: list}
			if ran := deploy.post(runtimecontract.BuildPath, build(save(held, overlay(whole)), second), http.StatusOK, "").Ran; ran == nil || ran.Stdout != "{}pageserver" {
				t.Errorf("the second build's command: %+v", ran)
			}
			sees("its second, which goes on from the first", "nothing")

			alone := run(t, repository(t, held)("alone"))
			if ran := alone.post(runtimecontract.BuildPath, build(save(held, overlay(whole)), second), http.StatusOK, "").Ran; ran == nil || ran.Stdout != "{}pageserver" {
				t.Errorf("the command of a build alone: %+v", ran)
			}
			sees("a build alone", test.seen)

			r := run(t, repository(t, held)("session"))
			for _, says := range []string{"two", "three"} {
				whole["server.py"] = app(says)
				r.post(runtimecontract.ReloadPath, reload(save(held, overlay(whole)), false), http.StatusOK, "uv sync\nnpm install\n")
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
		if !s.resume(new(staged)) {
			t.Fatalf("%d: what did not change is taken for changed", i)
		}
		if err := os.WriteFile(path, []byte("loot"), 0o600); err != nil {
			t.Fatal(err)
		}
		if s.resume(new(staged)) {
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
	_, err := s.stage(t.Context(), s.repository(record, record.Repository, ""), "sha256:"+strings.Repeat("0", 64), recipe.Development)
	if !errors.Is(err, errUnusable) || status(err) != http.StatusInternalServerError {
		t.Fatalf("status %d: %v", status(err), err)
	}
	if left, _ := os.ReadDir(s.beside()); len(left) != 0 {
		t.Fatalf("left what it staged: %v", left)
	}
}
