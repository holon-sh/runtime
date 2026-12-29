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
	errClaimEnded     = fault{errors.New("request canceled"), http.StatusServiceUnavailable}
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
		return errClaimEnded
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
		return b.commit(r.Context(), incoming, verify)
	}
	<-b.claiming
	if incoming == nil {
		return verify(runtimecontract.CheckpointRecord{})
	}
	if !cur.SameBinding(*incoming) {
		return errClaimConflict
	}
	return b.commit(r.Context(), incoming, verify)
}

func (b *standby) commit(ctx context.Context, claim *runtimecontract.CheckpointClaim, verify func(runtimecontract.CheckpointRecord) error) error {
	if err := cmp.Or(verify(claim.Checkpoint), ctx.Err()); err != nil {
		return err
	}
	for {
		cur := b.latched.Load()
		if cur.Checkpoint.Registry != "" && !cur.SameBinding(*claim) {
			return errClaimConflict
		}
		if b.latched.CompareAndSwap(cur, claim) {
			return nil
		}
	}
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
	for name, value := range claim.Env {
		if os.Getenv(name) != value {
			return false
		}
	}
	return (runtimecontract.CheckpointClaim{Checkpoint: rec, Env: claim.Env}).SameBinding(claim)
}
