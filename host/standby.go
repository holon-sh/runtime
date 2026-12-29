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

var noop = func() {}

type standby struct {
	file     string
	registry *url.URL

	claiming chan struct{}
	mu       sync.RWMutex
	claimed  bool
	latched  runtimecontract.OverlayClaim
	env      []string
}

func (b *standby) configure() error {
	file, rawRegistry := os.Getenv(runtimecontract.OverlayFileEnv), os.Getenv(runtimecontract.OverlayRegistryEnv)
	if file != "" && rawRegistry != "" {
		return errors.New(runtimecontract.OverlayFileEnv + " and " + runtimecontract.OverlayRegistryEnv + " cannot both be set")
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

func (b *standby) current() (bool, runtimecontract.OverlayClaim) {
	b.mu.RLock()
	claimed, latched := b.claimed, b.latched
	b.mu.RUnlock()
	return claimed, latched
}

func (b *standby) restorePlace() (runtimecontract.OverlayRecord, bool, error) {
	if b.registry == nil {
		record, err := where(b.file)
		return record, err == nil, err
	}
	claimed, latched := b.current()
	return latched.Overlay, claimed, nil
}

func (b *standby) childEnv(root string, extra []string) []string {
	b.mu.RLock()
	latched := b.env
	b.mu.RUnlock()
	return slices.Concat(os.Environ(), latched, []string{"PWD=" + root}, extra)
}

func (b *standby) prepare(r *http.Request) (place runtimecontract.OverlayRecord, commit, release func(), err error) {
	incoming, err := parseClaimHeader(r.Header)
	if err != nil {
		return place, noop, noop, err
	}
	if b.registry == nil {
		if place, err = where(b.file); err != nil {
			return place, noop, noop, err
		}
		if incoming != nil && !matchesFileBinding(place, *incoming) {
			return place, noop, noop, fault{errors.New("claim conflicts with pod configuration"), http.StatusConflict}
		}
		return place, noop, noop, nil
	}
	if r.Header.Get(runtimecontract.RegistryTokenHeader) == "" {
		return place, noop, noop, fault{errors.New("missing " + runtimecontract.RegistryTokenHeader), http.StatusUnauthorized}
	}
	claimed, cur := b.current()
	if !claimed {
		select {
		case b.claiming <- struct{}{}:
		case <-r.Context().Done():
			return place, noop, noop, errEnded
		}
		var once sync.Once
		unlock := func() { once.Do(func() { <-b.claiming }) }
		if claimed, cur = b.current(); !claimed {
			if incoming == nil {
				unlock()
				return place, noop, noop, fault{errors.New("standby pod requires " + runtimecontract.OverlayClaimHeader), http.StatusConflict}
			}
			if *runtimecontract.OverlayRegistryOrigin(incoming.Overlay.Registry) != *b.registry {
				unlock()
				return place, noop, noop, fault{errors.New("claim registry does not match " + runtimecontract.OverlayRegistryEnv), http.StatusForbidden}
			}
			claim := *incoming
			return claim.Overlay, func() {
				b.mu.Lock()
				b.claimed = true
				b.latched = runtimecontract.OverlayClaim{Overlay: claim.Overlay, Env: maps.Clone(claim.Env)}
				b.env = formatEnv(b.latched.Env)
				b.mu.Unlock()
				unlock()
			}, unlock, nil
		}
		unlock()
	}
	if incoming == nil {
		return cur.Overlay, noop, noop, nil
	}
	if !cur.SameBinding(*incoming) {
		return place, noop, noop, fault{errors.New("standby pod is already claimed for another session"), http.StatusConflict}
	}
	token := incoming.Overlay.Token
	return incoming.Overlay, func() {
		b.mu.Lock()
		b.latched.Overlay.Token = token
		b.mu.Unlock()
	}, noop, nil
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
	env := make(map[string]string, len(claim.Env))
	for name := range claim.Env {
		if value := os.Getenv(name); value != "" {
			env[name] = value
		}
	}
	return (runtimecontract.OverlayClaim{Overlay: place, Env: env}).SameBinding(claim)
}

func formatEnv(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	formatted := make([]string, 0, len(env))
	for _, name := range slices.Sorted(maps.Keys(env)) {
		formatted = append(formatted, name+"="+env[name])
	}
	return formatted
}
