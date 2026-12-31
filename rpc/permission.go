package rpc

import (
	"maps"
	"strings"
	"sync"
	"sync/atomic"
)

// Permission restricts methods on a connection independently of its role.
// A method rule takes precedence over a service rule.
// The zero value denies all methods. A nil *Permission imposes no restrictions.
// Its methods are safe for concurrent use. A Permission must not be copied
// after first use.
type Permission struct {
	mu       sync.Mutex
	fallback bool
	table    atomic.Pointer[rules]
}

// Publish the rules as one immutable snapshot.
type rules map[string]bool

func (r rules) allows(method string, fallback bool) bool {
	if len(r) == 0 {
		return fallback
	}
	if allow, ok := r[method]; ok {
		return allow
	}
	if service, _, ok := strings.Cut(method, "."); ok {
		if allow, ok := r[service]; ok {
			return allow
		}
	}
	return fallback
}

// AllowOnly permits the listed methods or services.
func AllowOnly(names ...string) *Permission {
	p := new(Permission)
	p.Allow(names...)
	return p
}

// DenyOnly permits all methods except the listed methods or services.
func DenyOnly(names ...string) *Permission {
	p := &Permission{fallback: true}
	p.Deny(names...)
	return p
}

// Allows reports whether the permission permits the named method.
func (p *Permission) Allows(method string) bool {
	if p == nil {
		return true
	}
	t := p.table.Load()
	if t == nil {
		return p.fallback
	}
	return (*t).allows(method, p.fallback)
}

// Set atomically replaces the rules with a copy of entries. A true entry
// permits access and a false entry denies it. Nil restores the default policy
// for every method.
func (p *Permission) Set(entries map[string]bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	next := rules(maps.Clone(entries))
	p.table.Store(&next)
}

func (p *Permission) update(allow bool, names []string) {
	if len(names) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	next := make(rules, len(names))
	if prev := p.table.Load(); prev != nil {
		maps.Copy(next, *prev)
	}
	for _, name := range names {
		next[name] = allow
	}
	p.table.Store(&next)
}

// Allow sets allow rules for the named services or methods and keeps other rules.
func (p *Permission) Allow(names ...string) { p.update(true, names) }

// Deny sets deny rules for the named services or methods and keeps other rules.
func (p *Permission) Deny(names ...string) { p.update(false, names) }
