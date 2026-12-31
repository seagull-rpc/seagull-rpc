package auth

import (
	"github.com/thecodearcher/limen/plugins/oauth"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// BeginOAuth returns a URL for the system browser. The server keeps the one-time
// binding in this RPC connection's context.
func (m *Manager) BeginOAuth(r rpc.Request, provider string) (string, error) {
	if m.providers == nil {
		return "", ErrSession
	}
	s, err := m.lock(r)
	if err != nil {
		return "", err
	}
	defer s.Unlock()
	if s.user.Load() != nil {
		return "", ErrSession
	}
	s.clear()
	location, nonce, err := m.providers.GetAuthorizationURL(r, provider, &oauth.OAuthAuthorizeURLData{})
	if err != nil || nonce == "" {
		return "", ErrDenied
	}
	s.provider, s.nonce = provider, nonce
	return location, nil
}

// FinishOAuth accepts the callback code and state in the original session. Limen
// validates state, exchanges the code with PKCE, and fetches the provider profile.
func (m *Manager) FinishOAuth(r rpc.Request, code, state string) (Step, error) {
	if m.providers == nil {
		return Step{}, ErrSession
	}
	s, err := m.lock(r)
	if err != nil {
		return Step{}, err
	}
	defer s.Unlock()
	if s.nonce == "" || s.user.Load() != nil {
		return Step{}, ErrDenied
	}
	provider, nonce := s.provider, s.nonce
	s.clear()
	result, _, err := m.providers.AuthenticateWithProvider(r, provider, code, state, nonce, nil)
	if err != nil {
		return Step{}, ErrDenied
	}
	return m.accept(r, s, result.User)
}
