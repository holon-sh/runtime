//go:build !linux

package host

import "context"

type pyZygote struct {
	pyEnv string
}

func (s *Supervisor) stopZygote() {}

func (s *Supervisor) spawnApp(ctx context.Context, genDir, _, nodeEnvDir string, argv, appEnv []string, output *outputTail) (*child, string, error) {
	return s.spawnService(ctx, genDir, nodeEnvDir, argv, appEnv, "", output)
}
