// Package auth integrates Limen authentication with a Seagull session. The application
// supplies the access policy, storage, and delivery channels.
package auth

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/mail"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thecodearcher/limen"
	password "github.com/thecodearcher/limen/plugins/credential-password"
	"github.com/thecodearcher/limen/plugins/oauth"
	factor "github.com/thecodearcher/limen/plugins/two-factor"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Authentication errors distinguish rejected credentials from an invalid
// session, a delivery failure, and a store that returned an invalid profile.
var (
	ErrDenied       = errors.New("authentication failed")
	ErrRegistration = errors.New("could not register account")
	ErrSession      = errors.New("this operation requires a server-side authentication session")
	ErrDelivery     = errors.New("could not deliver verification code")
	ErrStore        = errors.New("store returned invalid account data")
)

// User contains profile data verified by the server. Use the stable ID for access
// decisions. A client can supply an arbitrary address.
type User struct {
	ID            string
	Email         string
	EmailVerified bool
}

// Access describes the application's sign-in policy. Channel names a registered
// delivery driver. An enrolled TOTP app takes precedence.
type Access struct {
	Role    rpc.Role
	Channel string
}

// Config specifies the account store and sign-in policy for [New].
// Store, a 32-byte Secret, and Authorize are required. Set BaseURL to
// the public callback base URL when configuring OAuth providers.
//
// Authorize chooses a role and an optional second factor for a verified
// [User]. It may be called again when the user completes the challenge.
// Channels maps delivery names to drivers. The name [TOTP] is reserved.
// Issuer defaults to "Seagull".
type Config struct {
	Store     limen.DatabaseAdapter
	Secret    []byte
	BaseURL   string
	Providers []oauth.Provider
	Channels  map[string]Delivery
	Authorize func(context.Context, User) (Access, error)
	Issuer    string
}

// Manager authenticates accounts and binds them to RPC sessions.
// Use [New] to construct a Manager. Share it across connections and call
// [Manager.WithSession] once for each new session.
type Manager struct {
	passwords password.API
	factors   factor.API
	providers oauth.API
	channels  map[string]Delivery
	authorize func(context.Context, User) (Access, error)
}

// New returns a manager configured with c. It copies the secret and the
// channel map. The application owns the store and delivery drivers and
// must keep them available for the lifetime of the manager.
func New(c Config) (*Manager, error) {
	if c.Store == nil || len(c.Secret) != 32 || c.Authorize == nil {
		return nil, errors.New("auth requires a store, a 32-byte secret, and an Authorize function")
	}
	for name, channel := range c.Channels {
		if channel == nil || name == "" || name == TOTP {
			return nil, fmt.Errorf("invalid channel %q", name)
		}
	}
	if c.Issuer == "" {
		c.Issuer = "Seagull"
	}
	plugins := []limen.Plugin{
		password.New(),
		factor.New(factor.WithTOTP(factor.WithTOTPIssuer(c.Issuer)),
			factor.WithOTP(factor.WithOTPEnabled(len(c.Channels) > 0),
				factor.WithOTPCodeExpiration(challengeLifetime), factor.WithOTPSendCode(deliver))),
	}
	if len(c.Providers) > 0 {
		if c.BaseURL == "" {
			return nil, errors.New("OAuth requires a public BaseURL")
		}
		plugins = append(plugins, oauth.New(oauth.WithProviders(c.Providers...)))
	}
	core, err := limen.New(&limen.Config{BaseURL: c.BaseURL, Secret: append([]byte(nil), c.Secret...), Database: c.Store, Plugins: plugins})
	if err != nil {
		return nil, err
	}
	m := &Manager{passwords: password.Use(core), factors: factor.Use(core), channels: maps.Clone(c.Channels), authorize: c.Authorize}
	if len(c.Providers) > 0 {
		// Limen initializes OAuth address checks in RegisterRoutes. Seagull owns the
		// session and keeps Limen HTTP routes private.
		core.Handler()
		m.providers = oauth.Use(core)
	}
	return m, nil
}

// State belongs to one connection context. Only the role reaches the client replica.
type state struct {
	sync.Mutex
	user            atomic.Pointer[account]
	pending         *challenge
	provider, nonce string
	setup           codeWindow
}

type account struct {
	User
	id   any
	totp bool
}

// WithSession initializes a new connection in server.Config.Authorize. The state
// survives transport changes and ends with the session context.
func (m *Manager) WithSession(ctx context.Context) context.Context {
	return context.WithValue(ctx, m, new(state))
}
func (m *Manager) state(ctx context.Context) *state {
	s, _ := ctx.Value(m).(*state)
	return s
}

// Serialize changes within a sign-in attempt. Reject concurrent requests immediately
// while a provider or delivery driver is busy.
func (m *Manager) lock(r rpc.Request) (*state, error) {
	if r.Context == nil || r.Session == nil {
		return nil, ErrSession
	}
	s := m.state(r)
	if s == nil || !s.TryLock() {
		return nil, ErrSession
	}
	if r.Endpoint != nil && !r.SessionUnchanged() {
		s.Unlock()
		return nil, ErrSession
	}
	return s, nil
}

// User returns the identity verified for the caller. An earlier call cannot observe the
// next user's identity. Use r.WithIdentity for writes.
func (m *Manager) User(ctx context.Context) (User, bool) {
	s := m.state(ctx)
	if s == nil {
		return User{}, false
	}
	user := s.user.Load()
	if user == nil {
		return User{}, false
	}
	r := rpc.RequestFromContext(ctx)
	if r.Endpoint != nil && (r.Caller().PrincipalID != user.ID || !r.SessionUnchanged()) {
		return User{}, false
	}
	return user.User, true
}

// Register creates an account. The role changes on a separate sign-in.
func (m *Manager) Register(ctx context.Context, email, pass string) (User, error) {
	email = strings.TrimSpace(email)
	addr, err := mail.ParseAddress(email)
	if err != nil || addr.Address != email {
		return User{}, ErrRegistration
	}
	result, err := m.passwords.SignUpWithCredentialAndPassword(ctx, &limen.User{Email: email, Password: &pass}, map[string]any{})
	if err != nil {
		return User{}, ErrRegistration
	}
	if result.User == nil || result.User.ID == nil {
		return User{}, ErrStore
	}
	return identity(result.User), nil
}

func identity(u *limen.User) User {
	return User{ID: fmt.Sprint(u.ID), Email: u.Email, EmailVerified: u.IsEmailVerified()}
}

// Password returns the next sign-in step. An empty Next indicates success.
func (m *Manager) Password(r rpc.Request, email, pass string) (Step, error) {
	s, err := m.lock(r)
	if err != nil {
		return Step{}, err
	}
	defer s.Unlock()
	if s.user.Load() != nil {
		return Step{}, ErrSession
	}
	s.clear()
	result, err := m.passwords.SignInWithCredentialAndPassword(r, strings.TrimSpace(email), pass)
	if err != nil {
		return Step{}, ErrDenied
	}
	return m.accept(r, s, result.User)
}

func (s *state) clear() {
	s.pending = nil
	s.provider, s.nonce = "", ""
	s.setup = codeWindow{}
}

func (m *Manager) accept(r rpc.Request, s *state, u *limen.User) (Step, error) {
	if u == nil || u.ID == nil {
		return Step{}, ErrStore
	}
	enabled, ok := u.Raw()[string(factor.UserWithTwoFactorSchemaEnabledField)].(bool)
	if !ok {
		return Step{}, ErrStore
	}
	user := &account{id: u.ID, totp: enabled, User: identity(u)}
	grant, err := m.access(r, user)
	if err != nil {
		return Step{}, err
	}
	if grant.Channel == "" {
		return Step{}, s.signIn(r, user, grant.Role)
	}
	if grant.Channel != TOTP {
		if err := m.send(r, user, m.channels[grant.Channel]); err != nil {
			return Step{}, err
		}
	}
	s.pending = &challenge{account: user, channel: grant.Channel, window: newCodeWindow()}
	return Step{Next: grant.Channel}, nil
}

func (m *Manager) access(ctx context.Context, u *account) (Access, error) {
	grant, err := m.authorize(ctx, u.User)
	if err != nil || !grant.Role.Valid() {
		return Access{}, ErrDenied
	}
	if u.totp {
		grant.Channel = TOTP
	} else if grant.Channel != "" && m.channels[grant.Channel] == nil {
		return Access{}, ErrDenied
	}
	return grant, nil
}

func (s *state) signIn(r rpc.Request, user *account, role rpc.Role) error {
	if err := r.Session.SetIdentity(r, user.ID, role); err != nil {
		return err
	}
	s.user.Store(user)
	return nil
}

// Logout also cancels pending sign-in and TOTP enrollment.
func (m *Manager) Logout(r rpc.Request) error {
	s, err := m.lock(r)
	if err != nil {
		return err
	}
	defer s.Unlock()
	if err := r.Session.Reset(r); err != nil {
		return err
	}
	s.clear()
	s.user.Store(nil)
	return nil
}
