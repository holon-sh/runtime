package host

import (
	"errors"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sync"

	"github.com/holon-sh/protocol/runtimecontract"
)

type standby struct {
	file     string
	registry *url.URL

	claiming chan struct{}
	mu       sync.RWMutex
	latched  runtimecontract.OverlayClaim
}

func (b *standby) configure() error {
	file, rawRegistry := os.Getenv(runtimecontract.OverlayFileEnv), os.Getenv(runtimecontract.OverlayRegistryEnv)
	if (file == "") == (rawRegistry == "") {
		return errors.New("exactly one of " + runtimecontract.OverlayFileEnv + " or " + runtimecontract.OverlayRegistryEnv + " must be set")
	}
	if rawRegistry == "" {
		b.file = file
		return nil
	}
	registry := runtimecontract.OverlayRegistryOrigin(rawRegistry)
	if registry == nil {
		return errors.New("invalid " + runtimecontract.OverlayRegistryEnv)
	}
	b.registry, b.claiming = registry, make(chan struct{}, 1)
	return nil
}

func (b *standby) current() (runtimecontract.OverlayClaim, bool) {
	b.mu.RLock()
	latched := b.latched
	b.mu.RUnlock()
	return latched, latched.Overlay.Registry != ""
}

func (b *standby) restorePlace() (runtimecontract.OverlayRecord, bool, error) {
	if b.registry == nil {
		record, err := where(b.file)
		return record, err == nil, err
	}
	latched, ok := b.current()
	return latched.Overlay, ok, nil
}

func (b *standby) childEnv(root string, extra []string) []string {
	base := os.Environ()
	b.mu.RLock()
	latched := b.latched.Env
	b.mu.RUnlock()
	env := make([]string, len(base), len(base)+len(latched)+1+len(extra))
	copy(env, base)
	for _, name := range slices.Sorted(maps.Keys(latched)) {
		env = append(env, name+"="+latched[name])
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
	cur, claimed := b.current()
	if !claimed {
		select {
		case b.claiming <- struct{}{}:
		case <-r.Context().Done():
			return place, errEnded
		}
		if cur, claimed = b.current(); !claimed {
			defer func() { <-b.claiming }()
			if incoming == nil {
				return place, fault{errors.New("standby pod requires " + runtimecontract.OverlayClaimHeader), http.StatusConflict}
			}
			if *runtimecontract.OverlayRegistryOrigin(incoming.Overlay.Registry) != *b.registry {
				return place, fault{errors.New("claim registry does not match " + runtimecontract.OverlayRegistryEnv), http.StatusForbidden}
			}
			return incoming.Overlay, b.commit(*incoming, verify)
		}
		<-b.claiming
	}
	if incoming == nil {
		return cur.Overlay, verify(cur.Overlay)
	}
	if !cur.SameBinding(*incoming) {
		return place, fault{errors.New("standby pod is already claimed for another session"), http.StatusConflict}
	}
	return incoming.Overlay, b.commit(*incoming, verify)
}

func (b *standby) commit(claim runtimecontract.OverlayClaim, verify func(runtimecontract.OverlayRecord) error) error {
	if err := verify(claim.Overlay); err != nil {
		return err
	}
	b.mu.Lock()
	b.latched = claim
	b.mu.Unlock()
	return nil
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
