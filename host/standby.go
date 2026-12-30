package host

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"sync/atomic"

	"github.com/holon-sh/protocol/runtimecontract"
)

type fault struct {
	error
	status int
}

func (f fault) Unwrap() error { return f.error }

var (
	errClaimConflict  = fault{errors.New("standby pod is already claimed for another session"), http.StatusConflict}
	errConfigConflict = fault{errors.New("claim conflicts with pod configuration"), http.StatusConflict}
)

func claimStatus(ctx context.Context, err error) int {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return http.StatusRequestTimeout
	}
	if ctx.Err() != nil {
		return http.StatusServiceUnavailable
	}
	f, _ := errors.AsType[fault](err)
	return cmp.Or(f.status, http.StatusInternalServerError)
}

type standby struct {
	file     string
	registry *url.URL
	client   *http.Client
	claiming chan struct{}
	latched  atomic.Pointer[runtimecontract.CheckpointClaim]
}

func newStandby(file, rawRegistry string, client *http.Client) (*standby, error) {
	b := &standby{file: file, client: client, claiming: make(chan struct{}, 1)}
	b.latched.Store(&runtimecontract.CheckpointClaim{})
	if rawRegistry == "" {
		return b, nil
	}
	if file != "" {
		return nil, errors.New("cannot set both " + runtimecontract.CheckpointFileEnv + " and " + runtimecontract.CheckpointRegistryEnv)
	}
	if b.registry = runtimecontract.CheckpointRegistryOrigin(rawRegistry); b.registry == nil {
		return nil, errors.New("invalid " + runtimecontract.CheckpointRegistryEnv)
	}
	return b, nil
}

func (b *standby) env() map[string]string { return b.latched.Load().Env }

// accept returns the claim in header, or nil if there is none. It refuses one that conflicts with the pod's configuration.
func (b *standby) accept(header http.Header) (*runtimecontract.CheckpointClaim, error) {
	claims := header.Values(runtimecontract.CheckpointClaimHeader)
	if len(claims) == 0 {
		return nil, nil
	}
	if len(claims) > 1 {
		return nil, fault{errors.New("duplicate " + runtimecontract.CheckpointClaimHeader), http.StatusBadRequest}
	}
	claim, err := runtimecontract.ParseCheckpointClaim(claims[0])
	if err != nil {
		return nil, fault{err, http.StatusBadRequest}
	}
	if b.registry != nil {
		if *runtimecontract.CheckpointRegistryOrigin(claim.Checkpoint.Registry) != *b.registry {
			return nil, fault{errors.New("claim registry does not match " + runtimecontract.CheckpointRegistryEnv), http.StatusForbidden}
		}
		return &claim, nil
	}
	if b.file == "" {
		return nil, errConfigConflict
	}
	rec, err := readCheckpointRecord(b.file)
	if err != nil {
		return nil, err
	}
	if !matchesFileBinding(rec, claim) {
		return nil, errConfigConflict
	}
	return &claim, nil
}

// latch runs stage if the pod may serve claim. The first claim whose stage succeeds binds a standby pod for good.
func (b *standby) latch(ctx context.Context, claim *runtimecontract.CheckpointClaim, stage func() error) error {
	if b.registry == nil {
		return stage()
	}
	select {
	case b.claiming <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	cur := b.latched.Load()
	if cur.Checkpoint.Registry == "" {
		defer func() { <-b.claiming }()
		if claim == nil {
			return fault{errors.New("standby pod requires " + runtimecontract.CheckpointClaimHeader), http.StatusConflict}
		}
	} else {
		<-b.claiming
		if claim == nil {
			return stage()
		}
		if !cur.SameBinding(*claim) {
			return errClaimConflict
		}
	}
	if err := verifyCheckpointClaim(ctx, b.client, claim.Checkpoint); err != nil {
		return err
	}
	if err := stage(); err != nil {
		return err
	}
	b.latched.CompareAndSwap(cur, claim)
	return nil
}

func matchesFileBinding(rec runtimecontract.CheckpointRecord, claim runtimecontract.CheckpointClaim) bool {
	env := make(map[string]string, len(claim.Env))
	for name := range claim.Env {
		env[name] = os.Getenv(name)
	}
	return (runtimecontract.CheckpointClaim{Checkpoint: rec, Env: env}).SameBinding(claim)
}
