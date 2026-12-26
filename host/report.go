package host

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"syscall"
)

// The phases of a pod's work: the recipe's install, every other command it runs to its end, and the app with the page
// server beside it.
const (
	phaseInstall = "install"
	phaseBuild   = "build"
	phaseRun     = "run"
)

var (
	// terminationLog is where Kubernetes reads the message that a container leaves of its end.
	terminationLog = "/dev/termination-log"
	// oomEvents are where the container's control group counts the processes the kernel killed for memory, in the second
	// version of control groups and in the first.
	oomEvents = []string{"/sys/fs/cgroup/memory.events", "/sys/fs/cgroup/memory/memory.oom_control"}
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
