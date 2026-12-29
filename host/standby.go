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

type standby struct {
	file     string
	registry *url.URL
	claiming chan struct{}
	latched  atomic.Pointer[runtimecontract.OverlayClaim]
}

func (b *standby) configure() error {
	b.latched.Store(&runtimecontract.OverlayClaim{})
	file, rawRegistry := os.Getenv(runtimecontract.OverlayFileEnv), os.Getenv(runtimecontract.OverlayRegistryEnv)
	if (file == "") == (rawRegistry == "") {
		return errors.New("exactly one of " + runtimecontract.OverlayFileEnv + " or " + runtimecontract.OverlayRegistryEnv + " must be set")
	}
	if b.file = file; rawRegistry == "" {
		return nil
	}
	if b.registry = runtimecontract.OverlayRegistryOrigin(rawRegistry); b.registry == nil {
		return errors.New("invalid " + runtimecontract.OverlayRegistryEnv)
	}
	b.claiming = make(chan struct{}, 1)
	return nil
}

func (b *standby) restorePlace() (runtimecontract.OverlayRecord, error) {
	if b.registry == nil {
		return where(b.file)
	}
	return b.latched.Load().Overlay, nil
}

func (b *standby) childEnv(root string, extra []string) []string {
	env := os.Environ()
	for name, value := range b.latched.Load().Env {
		env = append(env, name+"="+value)
	}
	return append(append(env, "PWD="+root), extra...)
}

func (b *standby) claim(r *http.Request, verify func(runtimecontract.OverlayRecord) error) (place runtimecontract.OverlayRecord, err error) {
	incoming, err := parseClaimHeader(r.Header)
	if err != nil {
		return place, err
	}
	if b.registry == nil {
		if place, err = where(b.file); err != nil {
			return place, err
		}
		if incoming != nil && !matchesFileBinding(place, *incoming) {
			return place, fault{errors.New("claim conflicts with pod configuration"), http.StatusConflict}
		}
		return place, verify(place)
	}
	if r.Header.Get(runtimecontract.RegistryTokenHeader) == "" {
		return place, fault{errors.New("missing " + runtimecontract.RegistryTokenHeader), http.StatusUnauthorized}
	}
	select {
	case b.claiming <- struct{}{}:
	case <-r.Context().Done():
		return place, errEnded
	}
	cur := b.latched.Load()
	if cur.Overlay.Registry == "" {
		defer func() { <-b.claiming }()
		if incoming == nil {
			return place, fault{errors.New("standby pod requires " + runtimecontract.OverlayClaimHeader), http.StatusConflict}
		}
		if *runtimecontract.OverlayRegistryOrigin(incoming.Overlay.Registry) != *b.registry {
			return place, fault{errors.New("claim registry does not match " + runtimecontract.OverlayRegistryEnv), http.StatusForbidden}
		}
		return incoming.Overlay, b.commit(r.Context(), incoming, verify)
	}
	<-b.claiming
	if incoming == nil {
		return cur.Overlay, verify(cur.Overlay)
	}
	if !cur.SameBinding(*incoming) {
		return place, fault{errors.New("standby pod is already claimed for another session"), http.StatusConflict}
	}
	return incoming.Overlay, b.commit(r.Context(), incoming, verify)
}

func (b *standby) commit(ctx context.Context, claim *runtimecontract.OverlayClaim, verify func(runtimecontract.OverlayRecord) error) error {
	if err := cmp.Or(verify(claim.Overlay), ctx.Err()); err != nil {
		return err
	}
	for {
		cur := b.latched.Load()
		if cur.Overlay.Registry != "" && !cur.SameBinding(*claim) {
			return fault{errors.New("standby pod is already claimed for another session"), http.StatusConflict}
		}
		if b.latched.CompareAndSwap(cur, claim) {
			return nil
		}
	}
}

func parseClaimHeader(header http.Header) (*runtimecontract.OverlayClaim, error) {
	claims := header.Values(runtimecontract.OverlayClaimHeader)
	if len(claims) > 1 || len(header.Values(runtimecontract.RegistryTokenHeader)) > 1 {
		return nil, fault{errors.New("duplicate platform header"), http.StatusBadRequest}
	}
	if len(claims) == 0 {
		return nil, nil
	}
	parsed, err := runtimecontract.ParseOverlayClaim(claims[0])
	if err != nil {
		return nil, fault{err, http.StatusBadRequest}
	}
	return &parsed, nil
}

func matchesFileBinding(place runtimecontract.OverlayRecord, claim runtimecontract.OverlayClaim) bool {
	for name, value := range claim.Env {
		if os.Getenv(name) != value {
			return false
		}
	}
	return (runtimecontract.OverlayClaim{Overlay: place, Env: claim.Env}).SameBinding(claim)
}
