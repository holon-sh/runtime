//go:build linux

package reaper

import "testing"

func TestParseProcStat(t *testing.T) {
	cases := []struct {
		name  string
		input string
		pid   int
		ppid  int
		pgid  int
		state byte
		ok    bool
	}{
		{
			name:  "normal",
			input: "1234 (python3) S 1000 1234 1234 0 -1",
			pid:   1234, ppid: 1000, pgid: 1234, state: 'S', ok: true,
		},
		{
			name:  "empty comm PR_SET_NAME",
			input: "5391 () R 42 5391 5391 0 -1",
			pid:   5391, ppid: 42, pgid: 5391, state: 'R', ok: true,
		},
		{
			name:  "comm with spaces parens and newline",
			input: "9876 (a) (b\nc) Z 77 88 88 0 -1",
			pid:   9876, ppid: 77, pgid: 88, state: 'Z', ok: true,
		},
		{
			name:  "malformed missing close paren",
			input: "1234 (broken S 1 1 1",
			ok:    false,
		},
		{
			name:  "malformed empty",
			input: "",
			ok:    false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pid, ppid, pgid, state, ok := parseProcStat([]byte(tc.input))
			if ok != tc.ok {
				t.Fatalf("ok=%v, want %v", ok, tc.ok)
			}
			if !ok {
				return
			}
			if pid != tc.pid || ppid != tc.ppid || pgid != tc.pgid || state != tc.state {
				t.Fatalf("got (%d,%d,%d,%q), want (%d,%d,%d,%q)", pid, ppid, pgid, state, tc.pid, tc.ppid, tc.pgid, tc.state)
			}
		})
	}
}
