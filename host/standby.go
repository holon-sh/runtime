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
	if f, ok := errors.AsType[fault](err); ok {
		return f.status
	}
	return http.StatusInternalServerError
}

type standby struct {
	file     string
	registry *url.URL
	claiming chan struct{}
	latched  atomic.Pointer[runtimecontract.CheckpointClaim]
}

func (b *standby) configure(file, rawRegistry string) error {
	b.latched.Store(&runtimecontract.CheckpointClaim{})
	if file != "" && rawRegistry != "" {
		return errors.New("cannot set both " + runtimecontract.CheckpointFileEnv + " and " + runtimecontract.CheckpointRegistryEnv)
	}
	if b.file = file; rawRegistry == "" {
		return nil
	}
	if b.registry = runtimecontract.CheckpointRegistryOrigin(rawRegistry); b.registry == nil {
		return errors.New("invalid " + runtimecontract.CheckpointRegistryEnv)
	}
	b.claiming = make(chan struct{}, 1)
	return nil
}

func (b *standby) env() map[string]string { return b.latched.Load().Env }

func (b *standby) claim(r *http.Request, verify func(runtimecontract.CheckpointRecord) error) error {
	incoming, err := parseClaimHeader(r.Header)
	if err != nil {
		return err
	}
	if b.registry == nil {
		if incoming != nil {
			if b.file == "" {
				return errConfigConflict
			}
			rec, err := readCheckpointRecord(b.file)
			if err != nil {
				return err
			}
			if !matchesFileBinding(rec, *incoming) {
				return errConfigConflict
			}
		}
		return verify(runtimecontract.CheckpointRecord{})
	}
	select {
	case b.claiming <- struct{}{}:
	case <-r.Context().Done():
		return r.Context().Err()
	}
	cur := b.latched.Load()
	if cur.Checkpoint.Registry == "" {
		defer func() { <-b.claiming }()
		if incoming == nil {
			return fault{errors.New("standby pod requires " + runtimecontract.CheckpointClaimHeader), http.StatusConflict}
		}
		if *runtimecontract.CheckpointRegistryOrigin(incoming.Checkpoint.Registry) != *b.registry {
			return fault{errors.New("claim registry does not match " + runtimecontract.CheckpointRegistryEnv), http.StatusForbidden}
		}
		return b.commit(r.Context(), cur, incoming, verify)
	}
	<-b.claiming
	if incoming == nil {
		return verify(runtimecontract.CheckpointRecord{})
	}
	if !cur.SameBinding(*incoming) {
		return errClaimConflict
	}
	return b.commit(r.Context(), cur, incoming, verify)
}

func (b *standby) commit(ctx context.Context, before, claim *runtimecontract.CheckpointClaim, verify func(runtimecontract.CheckpointRecord) error) error {
	if err := cmp.Or(verify(claim.Checkpoint), ctx.Err()); err != nil {
		return err
	}
	b.latched.CompareAndSwap(before, claim)
	return nil
}

func parseClaimHeader(header http.Header) (*runtimecontract.CheckpointClaim, error) {
	claims := header.Values(runtimecontract.CheckpointClaimHeader)
	if len(claims) > 1 {
		return nil, fault{errors.New("duplicate " + runtimecontract.CheckpointClaimHeader), http.StatusBadRequest}
	}
	if len(claims) == 0 {
		return nil, nil
	}
	parsed, err := runtimecontract.ParseCheckpointClaim(claims[0])
	if err != nil {
		return nil, fault{err, http.StatusBadRequest}
	}
	return &parsed, nil
}

func matchesFileBinding(rec runtimecontract.CheckpointRecord, claim runtimecontract.CheckpointClaim) bool {
	env := make(map[string]string, len(claim.Env))
	for name := range claim.Env {
		env[name] = os.Getenv(name)
	}
	return (runtimecontract.CheckpointClaim{Checkpoint: rec, Env: env}).SameBinding(claim)
}
