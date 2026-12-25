package host

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/holon-sh/protocol"
)

// The phases of a pod's work: the recipe's install, every other command it runs to its end, and the app with the page
// server beside it.
const (
	phaseInstall = "install"
	phaseBuild   = "build"
	phaseRun     = "run"
)

// peakPath is where the platform asks how much memory the app has used.
const peakPath = "/.holon/peak"

var (
	// terminationLog is where Kubernetes reads the message that a container leaves of its end.
	terminationLog = "/dev/termination-log"
	// oomEvents are where the container's control group counts the processes the kernel killed for memory, in the second
	// version of control groups and in the first, and memoryLimits where it holds the most memory they may use.
	oomEvents    = []string{"/sys/fs/cgroup/memory.events", "/sys/fs/cgroup/memory/memory.oom_control"}
	memoryLimits = []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"}
)

// Killed is the error of a pod that ends because something else killed what it ran, and the message it leaves of its
// end. A process that exits by itself is not killed, with whatever status, unless the kernel killed one of its own.
type Killed struct {
	// Phase is what the pod last began.
	Phase string `json:"phase"`
	// Cause is "memory" if the kernel killed a process of the container for memory while the one that failed ran, and
	// "signal" if any other signal ended it. A pod that has only begun an install or a build leaves none.
	Cause string `json:"cause,omitempty"`
	// Status is the exit status an init gives a process that a signal ended, which the pod ends with: as Kubernetes
	// sees it, the app's death is then the one it would be in production.
	Status int `json:"-"`
}

func (k Killed) Error() string {
	if k.Cause == "memory" {
		return "killed for memory"
	}
	return "killed by a signal: " + syscall.Signal(k.Status-128).String()
}

// leave writes the message of the container's end. Of an app that runs it writes one only if the kernel killed it for
// memory, and otherwise empties what an earlier phase left: Kubernetes gives a container that fails without a message
// the last lines it wrote, and those say more of why an app died than its phase does.
func leave(message Killed) {
	var data []byte
	if message.Phase != phaseRun || message.Cause == "memory" {
		data, _ = json.Marshal(message)
	}
	_ = os.WriteFile(terminationLog, data, 0o600)
}

// begin leaves that the pod now does phase, since a kernel that kills every process of the container at once leaves
// nothing to say so afterwards. A pod that leaves nothing runs its app. It returns how many processes the kernel had
// killed for memory by then.
func begin(phase string) int {
	leave(Killed{Phase: phase})
	return oomKills()
}

// oomKills returns how many processes of the container the kernel has killed for memory.
func oomKills() (count int) {
	for _, name := range oomEvents {
		data, _ := os.ReadFile(name)
		if _, after, found := strings.Cut("\n"+string(data), "\noom_kill "); found {
			_, _ = fmt.Sscan(after, &count)
			return count
		}
	}
	return 0
}

// killedIn returns how a process of phase that the pod did not end was killed, if it was. before is what oomKills
// returned when the process started.
func killedIn(phase string, state *os.ProcessState, before int) (Killed, bool) {
	status := state.Sys().(syscall.WaitStatus)
	switch {
	case !state.Success() && oomKills() > before:
		return Killed{phase, "memory", 128 + int(syscall.SIGKILL)}, true
	case status.Signaled():
		return Killed{phase, "signal", 128 + int(status.Signal())}, true
	}
	return Killed{}, false
}

// measure returns the most memory, in KiB, that the processes of any app of this pod have held resident.
func (s *supervisor) measure() int64 {
	var now int64
	if app := s.app.Load(); app != nil {
		now = resident(app.command.Process.Pid)
	}
	for {
		most := s.peak.Load()
		if now <= most || s.peak.CompareAndSwap(most, now) {
			return max(most, now)
		}
	}
}

// stopApp leaves no app running. What the one that runs has used is gone with it, so it is measured first.
func (s *supervisor) stopApp() {
	s.measure()
	s.app.Swap(nil).stop()
}

// resident returns the sum, over the processes of a group, of the most memory each has held resident, in KiB. Pages
// that processes share count once for each. The kernel's count of what a process used that has exited is of no use
// here: it holds what the supervisor had used when it started the process.
func resident(group int) (kib int64) {
	processes, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, name := range processes {
		data, _ := os.ReadFile(name)
		// The process group is the third field after the name, which is in parentheses and may hold anything.
		if fields := bytes.Fields(data[bytes.LastIndexByte(data, ')')+1:]); len(fields) < 3 || string(fields[2]) != strconv.Itoa(group) {
			continue
		}
		status, _ := os.ReadFile(filepath.Join(filepath.Dir(name), "status"))
		_, after, _ := strings.Cut(string(status), "VmHWM:")
		var most int64
		_, _ = fmt.Sscan(after, &most)
		kib += most
	}
	return kib
}

// memoryLimit returns the most memory the container may use, in bytes, or 0 where nothing limits it.
func memoryLimit() int64 {
	for _, name := range memoryLimits {
		if data, err := os.ReadFile(name); err == nil {
			// Without a limit the second version says "max", and the first the most that it can count.
			limit, _ := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
			if limit >= 1<<60 {
				return 0
			}
			return limit
		}
	}
	return 0
}

// servePeak answers how much memory the app has used, and under which limit, in whole MiB: the most that the processes
// of any app of this pod have held resident, apart from its installs, its builds and its page server. An app counts as
// it was when last asked or when the pod stopped it.
func (s *supervisor) servePeak(w http.ResponseWriter) {
	reply := struct {
		MemoryMiB int64 `json:"memoryMiB"`
		LimitMiB  int64 `json:"limitMiB,omitempty"`
	}{(s.measure() + 1023) >> 10, memoryLimit() >> 20}
	data, _ := json.Marshal(reply)
	w.Header().Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	_, _ = w.Write(data)
}
