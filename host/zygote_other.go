//go:build !linux

package host

import (
	"context"
	"io"
)

type pyZygote struct{}

func (s *Supervisor) keepZygote(string) {}

func (s *Supervisor) forkWorker(context.Context, string, string, []string, []string, io.Writer, io.Writer) *child {
	return nil
}
