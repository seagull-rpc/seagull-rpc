package rpc

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/roles"
)

// Role is a case-sensitive name defined by the application.
type Role string

const (
	// Guest is the standard role for a session without an application sign-in.
	Guest Role = "guest"

	systemPrefix = "_seagull."
	roleKey      = systemPrefix + "role"
)

// Valid reports whether r is a valid role name. Names consist of 1 to 64
// ASCII letters, digits, underscores, periods, or hyphens and start with a letter.
func (r Role) Valid() bool { return roles.Valid(string(r)) }

// GetRole returns the confirmed role from the same replica used by Get.
func (s *Session) GetRole() Role { return Role(s.Get(roleKey)) }

// SetRole is available only to the server that owns the session. Clients and
// distributed executors can read the confirmed role.
func (s *Session) SetRole(ctx context.Context, role Role) error {
	if s.defaultRole == "" {
		return errors.New("only the server-side session owner can change the role")
	}
	if !role.Valid() {
		return errors.New("invalid role name")
	}
	if err := s.beginIdentityChange(ctx); err != nil {
		return err
	}
	defer s.endIdentityChange()
	s.writes.Lock()
	defer s.writes.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.GetRole() == role {
		return nil
	}
	return s.commitLocked(ctx, roleKey, string(role), false)
}

// ResetRole restores the initial role assigned when the server opened this session.
func (s *Session) ResetRole(ctx context.Context) error { return s.SetRole(ctx, s.defaultRole) }

// ClientRegistry installs the internal replication handler on the client copy only.
func (r *Registry) ClientRegistry(_ drivercontrol.Key) (*Registry, error) {
	reg := r.Clone()
	if reg.functions["Replica.Apply"] != nil {
		return nil, errors.New("Replica.Apply is reserved for session synchronization")
	}
	Bind(reg, "Replica.Apply", applyReplica)
	return reg, nil
}

type rolePolicy map[string][]Role

// RequireRoles restricts a service or method to the listed roles. A method rule
// takes precedence over a service rule. Connection [Permission] rules also apply.
// RequireRoles panics for duplicate rules, an empty name, an empty role list,
// or an invalid role name.
func (r *Registry) RequireRoles(name string, allowed ...Role) {
	if name == "" || len(allowed) == 0 {
		panic("rpc: expected a service or method name and at least one role")
	}
	for _, role := range allowed {
		if !role.Valid() {
			panic("rpc: invalid role name")
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.mergeRoles(rolePolicy{name: slices.Clone(allowed)})
}

// mergeRoles runs during registration with r.mu held. Published lists and their slices
// are immutable.
func (r *Registry) mergeRoles(add rolePolicy) {
	if len(add) == 0 {
		return
	}
	next := make(rolePolicy, len(add))
	if current := r.roles.Load(); current != nil {
		maps.Copy(next, *current)
	}
	for name, set := range add {
		if _, exists := next[name]; exists {
			panic("rpc: duplicate role rule for " + name)
		}
		next[name] = set
	}
	r.roles.Store(&next)
}

func (p *rolePolicy) allows(method string, s *Session) bool {
	if p == nil {
		return true
	}
	allowed, ok := (*p)[method]
	if !ok {
		service, _, _ := strings.Cut(method, ".")
		allowed, ok = (*p)[service]
	}
	return !ok || s != nil && slices.Contains(allowed, s.GetRole())
}

// SetIdentity binds a verified account to the logical session and assigns its
// role. Only the server owner can do this. Only the role is replicated to the
// client. Use an opaque application ID, never a bearer token or an email.
func (s *Session) SetIdentity(ctx context.Context, userID string, role Role) error {
	if userID == "" || len(userID) > 128 || !utf8.ValidString(userID) || strings.IndexFunc(userID, unicode.IsControl) >= 0 {
		return errors.New("invalid user ID")
	}
	if s.defaultRole == "" || s.peer == nil || s.commit != nil {
		return errors.New("only the server-side session owner can change the user")
	}
	if !role.Valid() {
		return errors.New("invalid role name")
	}
	if err := s.beginIdentityChange(ctx); err != nil {
		return err
	}
	defer s.endIdentityChange()
	s.writes.Lock()
	defer s.writes.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.peer.Meta().PrincipalID == userID && s.GetRole() == role {
		return nil
	}
	// Switching between two users of the same role still invalidates actions
	// that were authorized at the previous revision.
	return s.commitStateLocked(ctx, roleKey, string(role), false, &userID)
}
